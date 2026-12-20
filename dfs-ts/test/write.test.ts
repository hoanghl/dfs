import { describe, expect, test } from "bun:test";

import { createClient } from "../src/client.ts";
import { Catalog } from "../src/core/catalog.ts";
import { DEFAULT_PUT_TIMEOUT_MS } from "../src/core/client.ts";
import { Cluster } from "../src/core/cluster.ts";
import { CombinedProcessor } from "../src/core/combined.ts";
import { DataProcessor } from "../src/core/data.ts";
import { DnsProcessor } from "../src/core/dns.ts";
import { MasterProcessor } from "../src/core/master.ts";
import type { Processor } from "../src/core/processor.ts";
import { StorageProcessor } from "../src/core/storage.ts";
import { NodeDriver } from "../src/driver/driver.ts";
import type { BlobStore, Transport } from "../src/driver/platform.ts";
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
const BYTES = new TextEncoder().encode("hello");

/** DNS, Master and one Data node per store (at most two), joined, plus a client. */
async function cluster(stores: readonly BlobStore[]) {
  const network = createMemoryNetwork();
  const catalog = new Catalog();
  const start = async (processor: Processor, address: NodeAddress, store?: BlobStore) => {
    const transport = network.createTransport(address.ip);
    const node = new NodeDriver(processor, transport, createManualClock(), createRecordingLogger(), store);
    await node.start(address.port);
    await settle();
    return node;
  };
  const dataNode = (address: NodeAddress, store: BlobStore) => {
    const data = new DataProcessor(DNS, { ip: address.ip });
    const storage = new StorageProcessor(() => data.masterAddress);
    return start(new CombinedProcessor([data, storage]), address, store);
  };

  const nodes = [
    await start(new DnsProcessor(new Cluster()), DNS),
    await start(new MasterProcessor(DNS, new Cluster(), { catalog }), MASTER),
  ];
  for (const [index, store] of stores.entries()) {
    nodes.push(await dataNode([DATA_1, DATA_2][index] as NodeAddress, store));
  }
  const clock = createManualClock();
  const inner = network.createTransport("10.0.0.9");
  /** Ports the client is still listening on. */
  const open = new Set<number>();
  const transport: Transport = {
    send: (to, bytes) => inner.send(to, bytes),
    async listen(port, onFrame) {
      const server = await inner.listen(port, onFrame);
      open.add(server.port);
      return { port: server.port, close: async () => (open.delete(server.port), server.close()) };
    },
  };
  const client = createClient({ dns: DNS, transport, clock, logger: createRecordingLogger() });
  return { catalog, clock, client, open, stop: () => Promise.all(nodes.map((node) => node.stop())) };
}

describe("Write end to end", () => {
  test("W1 put stores the bytes on the least-loaded Data node and replicates them", async () => {
    const stores = [createMemoryBlobStore(), createMemoryBlobStore()] as const;
    const { catalog, client, open, stop } = await cluster(stores);

    await client.put("a.txt", BYTES);
    expect(await stores[0].read("a.txt")).toEqual(BYTES);
    await settle();
    expect(await stores[1].read("a.txt")).toEqual(BYTES);
    expect(catalog.holders("a.txt")).toEqual([DATA_1, DATA_2]);

    // Both nodes now hold one replica, so the tie goes to the first candidate.
    await client.put("b.txt", BYTES);
    expect(await stores[0].read("b.txt")).toEqual(BYTES);
    await settle();
    expect(await stores[1].read("b.txt")).toEqual(BYTES);
    expect(catalog.holders("b.txt")).toEqual([DATA_1, DATA_2]);

    // Overlapping puts listen on their own ports, so neither takes the other's replies.
    await Promise.all([client.put("c.txt", BYTES), client.put("d.txt", BYTES)]);
    expect(open.size).toBe(0);
    await stop();
  });

  test("W2 a failed write rejects put at the deadline and records nothing", async () => {
    const failing: BlobStore = { ...createMemoryBlobStore(), write: () => Promise.reject(new Error("disk full")) };
    const { catalog, clock, client, stop } = await cluster([failing, failing]);

    // Caught now, checked later: `expect(put).rejects` would block before the clock moves.
    const failure = client.put("a.txt", BYTES).catch((error: Error) => error.message);
    await settle();
    clock.advance(DEFAULT_PUT_TIMEOUT_MS);

    expect(await failure).toBe('put "a.txt" failed: no reply from 10.0.0.5:7001 within 30000 ms');
    expect(catalog.holders("a.txt")).toEqual([]);
    await stop();
  });

  test("W3 put rejects with no Data node, a bad name or an empty file, and closes its listener", async () => {
    const { client, open, stop } = await cluster([]);

    await expect(client.put("a.txt", BYTES)).rejects.toThrow("master has no data node for the file");
    await expect(client.put("a/b", BYTES)).rejects.toThrow(RangeError);
    await expect(client.put("a.txt", new Uint8Array(0))).rejects.toThrow(RangeError);
    expect(open.size).toBe(0);
    await stop();
  });
});
