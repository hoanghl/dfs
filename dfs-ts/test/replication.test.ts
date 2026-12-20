import { describe, expect, test } from "bun:test";

import { createClient } from "../src/client.ts";
import { Catalog } from "../src/core/catalog.ts";
import { Cluster } from "../src/core/cluster.ts";
import { CombinedProcessor } from "../src/core/combined.ts";
import { DataProcessor } from "../src/core/data.ts";
import { DnsProcessor } from "../src/core/dns.ts";
import { MasterProcessor } from "../src/core/master.ts";
import type { Processor } from "../src/core/processor.ts";
import { StorageProcessor } from "../src/core/storage.ts";
import { NodeDriver } from "../src/driver/driver.ts";
import type { BlobStore } from "../src/driver/platform.ts";
import type { NodeAddress } from "../src/types.ts";
import {
  createManualClock,
  createMemoryBlobStore,
  createMemoryNetwork,
  createRecordingLogger,
  settle,
} from "./memory-platform.ts";

const DNS: NodeAddress = { ip: "10.0.0.1", port: 53 };
const MASTER: NodeAddress = { ip: "10.0.0.4", port: 7000 };
const DATA_1: NodeAddress = { ip: "10.0.0.5", port: 7001 };
const DATA_2: NodeAddress = { ip: "10.0.0.6", port: 7002 };
const DATA_3: NodeAddress = { ip: "10.0.0.7", port: 7003 };
const DATA = [DATA_1, DATA_2, DATA_3] as const;
const BYTES = new TextEncoder().encode("hello");

/** DNS, Master and one Data node per store (at most three), joined, plus a client. */
async function cluster(stores: readonly BlobStore[]) {
  const network = createMemoryNetwork();
  const catalog = new Catalog();
  const masterLog = createRecordingLogger();
  const dataLogs = stores.map(() => createRecordingLogger());
  const start = async (processor: Processor, address: NodeAddress, logger = createRecordingLogger(), store?: BlobStore) => {
    const node = new NodeDriver(processor, network.createTransport(address.ip), createManualClock(), logger, store);
    await node.start(address.port);
    await settle();
    return node;
  };

  const nodes = [
    await start(new DnsProcessor(new Cluster()), DNS),
    await start(new MasterProcessor(DNS, new Cluster(), { catalog }), MASTER, masterLog),
  ];
  for (const [index, store] of stores.entries()) {
    const address = DATA[index] as NodeAddress;
    const data = new DataProcessor(DNS, { ip: address.ip });
    const storage = new StorageProcessor(() => data.masterAddress);
    nodes.push(await start(new CombinedProcessor([data, storage]), address, dataLogs[index], store));
  }
  const client = createClient({
    dns: DNS,
    transport: network.createTransport("10.0.0.9"),
    clock: createManualClock(),
    logger: createRecordingLogger(),
  });
  return { catalog, client, masterLog, dataLogs, stop: () => Promise.all(nodes.map((node) => node.stop())) };
}

describe("Replication end to end", () => {
  test("E1 two Data nodes: both stores hold the bytes and the catalog names both", async () => {
    const stores = [createMemoryBlobStore(), createMemoryBlobStore()] as const;
    const { catalog, client, stop } = await cluster(stores);

    await client.put("a.txt", BYTES);
    await settle();

    expect(await stores[0].read("a.txt")).toEqual(BYTES);
    expect(await stores[1].read("a.txt")).toEqual(BYTES);
    expect(catalog.holders("a.txt")).toEqual([DATA_1, DATA_2]);
    await stop();
  });

  test("E2 one Data node: the file is stored once and has one holder", async () => {
    const store = createMemoryBlobStore();
    const { catalog, client, masterLog, stop } = await cluster([store]);

    await client.put("a.txt", BYTES);
    await settle();

    expect(await store.read("a.txt")).toEqual(BYTES);
    expect(catalog.holders("a.txt")).toEqual([DATA_1]);
    const messages = masterLog.entries.map((entry) => entry.message);
    expect(messages).toContain("master recorded file");
    expect(messages).not.toContain("master recorded replica");
    await stop();
  });

  test("E3 a holder that cannot read still acks the put, keeps one holder and logs an error", async () => {
    const unreadable: BlobStore = { ...createMemoryBlobStore(), read: () => Promise.reject(new Error("disk gone")) };
    const target = createMemoryBlobStore();
    const { catalog, client, dataLogs, stop } = await cluster([unreadable, target]);

    await client.put("a.txt", BYTES);
    await settle();

    expect(catalog.holders("a.txt")).toEqual([DATA_1]);
    expect(await target.has("a.txt")).toBe(false);
    expect(dataLogs[0]?.entries.filter((entry) => entry.level === "error")).toHaveLength(1);
    await stop();
  });

  test("E4 three Data nodes: the second file goes first to the node the first file skipped", async () => {
    const stores = [createMemoryBlobStore(), createMemoryBlobStore(), createMemoryBlobStore()] as const;
    const { catalog, client, stop } = await cluster(stores);

    await client.put("a.txt", BYTES);
    await settle();
    expect(catalog.holders("a.txt")).toEqual([DATA_1, DATA_2]);
    expect(await stores[2].has("a.txt")).toBe(false);

    await client.put("b.txt", BYTES);
    await settle();
    expect(catalog.holders("b.txt")).toEqual([DATA_3, DATA_1]);
    expect(await stores[2].read("b.txt")).toEqual(BYTES);
    expect(await stores[0].read("b.txt")).toEqual(BYTES);
    expect(await stores[1].has("b.txt")).toBe(false);
    await stop();
  });
});
