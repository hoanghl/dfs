import { describe, expect, test } from "bun:test";

import { createClient } from "../src/client.ts";
import { Catalog } from "../src/core/catalog.ts";
import { GetProcessor, PutProcessor, DEFAULT_GET_TIMEOUT_MS } from "../src/core/client.ts";
import { Cluster } from "../src/core/cluster.ts";
import { CombinedProcessor } from "../src/core/combined.ts";
import { DataProcessor } from "../src/core/data.ts";
import { DnsProcessor } from "../src/core/dns.ts";
import { MasterProcessor } from "../src/core/master.ts";
import type { Processor } from "../src/core/processor.ts";
import { StorageProcessor } from "../src/core/storage.ts";
import { NodeDriver } from "../src/driver/driver.ts";
import type { BlobStore, Transport } from "../src/driver/platform.ts";
import { encode } from "../src/protocol/codec.ts";
import {
  createAskIpAck,
  createDataNodeSendData,
  createRequestFromClient,
  createResponseNodeIp,
} from "../src/protocol/packets.ts";
import type { NodeAddress } from "../src/types.ts";
import {
  createManualClock,
  createMemoryBlobStore,
  createMemoryNetwork,
  createRecordingLogger,
  settle,
  type MemoryNetwork,
  type RecordingLogger,
} from "./memory-platform.ts";

const DNS: NodeAddress = { ip: "10.0.0.1", port: 53 };
const MASTER: NodeAddress = { ip: "10.0.0.4", port: 7000 };
const DATA_1: NodeAddress = { ip: "10.0.0.5", port: 7001 };
const DATA_2: NodeAddress = { ip: "10.0.0.6", port: 7002 };
const BYTES = new TextEncoder().encode("hello");
const OTHER_BYTES = new TextEncoder().encode("world");

/** Client transport that tracks the ports it is still listening on. */
function clientTransport(network: MemoryNetwork) {
  const inner = network.createTransport("10.0.0.9");
  const open = new Set<number>();
  const transport: Transport = {
    send: (to, bytes) => inner.send(to, bytes),
    async listen(port, onFrame) {
      const server = await inner.listen(port, onFrame);
      open.add(server.port);
      return { port: server.port, close: async () => (open.delete(server.port), server.close()) };
    },
  };
  return { transport, open };
}

interface ClusterOptions {
  readonly copies?: number;
  readonly catalog?: Catalog;
}

/** DNS, Master and one Data node per store (at most two), joined, plus a client. */
async function cluster(stores: readonly BlobStore[], options: ClusterOptions = {}) {
  const network = createMemoryNetwork();
  const catalog = options.catalog ?? new Catalog();
  const masterLog = createRecordingLogger();
  const dataLogs = stores.map(() => createRecordingLogger());
  const start = async (processor: Processor, address: NodeAddress, logger = createRecordingLogger(), store?: BlobStore) => {
    const transport = network.createTransport(address.ip);
    const node = new NodeDriver(processor, transport, createManualClock(), logger, store);
    await node.start(address.port);
    await settle();
    return node;
  };
  const dataNode = (address: NodeAddress, store: BlobStore, logger: RecordingLogger) => {
    const data = new DataProcessor(DNS, { ip: address.ip });
    const storage = new StorageProcessor(() => data.masterAddress);
    return start(new CombinedProcessor([data, storage]), address, logger, store);
  };

  const nodes = [
    await start(new DnsProcessor(new Cluster()), DNS),
    await start(
      new MasterProcessor(
        DNS,
        new Cluster(),
        options.copies === undefined ? { catalog } : { catalog, copies: options.copies },
      ),
      MASTER,
      masterLog,
    ),
  ];
  for (const [index, store] of stores.entries()) {
    nodes.push(await dataNode([DATA_1, DATA_2][index] as NodeAddress, store, dataLogs[index] as RecordingLogger));
  }
  const { transport, open } = clientTransport(network);
  const clock = createManualClock();
  const client = createClient({ dns: DNS, transport, clock, logger: createRecordingLogger() });
  return { catalog, clock, client, dataLogs, masterLog, open, stop: () => Promise.all(nodes.map((node) => node.stop())) };
}

/** DNS with no Master, joined, plus a client that tracks open listeners. */
async function dnsOnly() {
  const network = createMemoryNetwork();
  const dns = new NodeDriver(
    new DnsProcessor(new Cluster()),
    network.createTransport(DNS.ip),
    createManualClock(),
    createRecordingLogger(),
  );
  await dns.start(DNS.port);
  await settle();
  const { transport, open } = clientTransport(network);
  const client = createClient({
    dns: DNS,
    transport,
    clock: createManualClock(),
    logger: createRecordingLogger(),
  });
  return { client, open, stop: () => dns.stop() };
}

describe("Read end to end", () => {
  test("G1 get returns bytes stored by put and leaves holders and replication unchanged", async () => {
    const stores = [createMemoryBlobStore(), createMemoryBlobStore()] as const;
    const { catalog, client, masterLog, open, stop } = await cluster(stores);
    await client.put("a.txt", BYTES);
    await settle();
    expect(catalog.holders("a.txt")).toEqual([DATA_1, DATA_2]);
    const before = masterLog.entries.length;

    const data = await client.get("a.txt");
    await settle();

    expect(data).toEqual(BYTES);
    expect(data.buffer.byteLength).toBe(BYTES.length);
    expect(catalog.holders("a.txt")).toEqual([DATA_1, DATA_2]);
    const messages = masterLog.entries.slice(before).map((entry) => entry.message);
    expect(messages).toContain("master logged read ack");
    expect(messages).not.toContain("master recorded file");
    expect(messages).not.toContain("master recorded replica");
    expect(open.size).toBe(0);
    await stop();
  });

  test("G2 get reads from the recorded holder even when another Data node is idle", async () => {
    const stores = [createMemoryBlobStore(), createMemoryBlobStore()] as const;
    const catalog = new Catalog();
    catalog.record("only.txt", DATA_2);
    const { client, open, stop } = await cluster(stores, { copies: 1, catalog });
    await client.put("only.txt", BYTES);
    await settle();

    expect(catalog.holders("only.txt")).toEqual([DATA_2]);
    expect(await stores[0].has("only.txt")).toBe(false);
    expect(await stores[1].read("only.txt")).toEqual(BYTES);

    expect(await client.get("only.txt")).toEqual(BYTES);
    expect(open.size).toBe(0);
    await stop();
  });

  test("G3 unknown files and a cluster with no Data node reject without a holder and close listeners", async () => {
    const withData = await cluster([createMemoryBlobStore(), createMemoryBlobStore()]);
    await expect(withData.client.get("missing.txt")).rejects.toThrow("master has no data node for the file");
    expect(withData.open.size).toBe(0);
    await withData.stop();

    const empty = await cluster([]);
    await expect(empty.client.get("a.txt")).rejects.toThrow("master has no data node for the file");
    expect(empty.open.size).toBe(0);
    await empty.stop();
  });

  test("G4 bad names reject with RangeError and DNS without a Master rejects dns knows no master", async () => {
    const { client, open, stop } = await cluster([]);
    await expect(client.get("a/b")).rejects.toThrow(RangeError);
    await expect(client.get("..")).rejects.toThrow(RangeError);
    expect(() => new GetProcessor(DNS, "a.txt", Infinity)).toThrow(RangeError);
    expect(() => new GetProcessor(DNS, "a.txt", 0)).toThrow(RangeError);
    expect(() => new PutProcessor(DNS, "a.txt", BYTES, Infinity)).toThrow(RangeError);
    expect(open.size).toBe(0);
    await stop();

    const orphan = await dnsOnly();
    await expect(orphan.client.get("a.txt")).rejects.toThrow("dns knows no master");
    expect(orphan.open.size).toBe(0);
    await orphan.stop();
  });

  test("GetProcessor ignores other senders, fails sends, copies bytes and ignores late frames", () => {
    const get = new GetProcessor(DNS, "a.txt");
    const peer = (ip: string): NodeAddress => ({ ip, port: 55_000 });
    const now = 1_000;

    expect(get.handle({ kind: "started", port: 5000, now })).toMatchObject([{ kind: "send", to: DNS }]);
    expect(
      get.handle({ kind: "frame", bytes: encode(createAskIpAck(MASTER)), peer: peer(MASTER.ip), now }),
    ).toEqual([]);
    expect(
      get.handle({ kind: "frame", bytes: encode(createAskIpAck(MASTER)), peer: peer(DNS.ip), now }),
    ).toEqual([{ kind: "send", to: MASTER, bytes: encode(createRequestFromClient("read", 5000, "a.txt")) }]);
    expect(
      get.handle({ kind: "frame", bytes: encode(createResponseNodeIp(DATA_1)), peer: peer(MASTER.ip), now }),
    ).toEqual([{ kind: "send", to: DATA_1, bytes: encode(createRequestFromClient("read", 5000, "a.txt")) }]);

    const data = new Uint8Array([1, 2, 3]);
    const done = get.handle({
      kind: "frame",
      bytes: encode(createDataNodeSendData("a.txt", data)),
      peer: peer(DATA_1.ip),
      now,
    });
    expect(done).toMatchObject([{ kind: "log", level: "info", message: "client read file" }]);
    const outcome = get.outcome;
    if (outcome?.ok !== true) throw new Error("expected ok outcome");
    expect(outcome.data).toEqual(data);
    expect(outcome.data.buffer.byteLength).toBe(data.length);
    expect(
      get.handle({
        kind: "frame",
        bytes: encode(createDataNodeSendData("a.txt", data)),
        peer: peer(DATA_1.ip),
        now,
      }),
    ).toEqual([]);
    expect(get.outcome).toBe(outcome);

    const failing = new GetProcessor(DNS, "a.txt");
    failing.handle({ kind: "started", port: 5000, now });
    expect(failing.handle({ kind: "sendFailed", to: MASTER, now })).toEqual([]);
    expect(failing.handle({ kind: "sendFailed", to: DNS, now })).toMatchObject([
      { kind: "log", level: "warn", message: "client get failed" },
    ]);
    expect(failing.outcome).toEqual({ ok: false, error: "cannot send to 10.0.0.1:53" });
  });

  test("G5 a failed read on the holder logs an error, sends nothing and rejects at the deadline", async () => {
    const failing: BlobStore = { ...createMemoryBlobStore(), read: () => Promise.reject(new Error("disk gone")) };
    const { catalog, clock, client, dataLogs, masterLog, open, stop } = await cluster([failing]);
    const dataLog = dataLogs[0] as RecordingLogger;
    await client.put("a.txt", BYTES);
    await settle();
    expect(catalog.holders("a.txt")).toEqual([DATA_1]);
    const before = masterLog.entries.length;

    const failure = client.get("a.txt").catch((error: Error) => error.message);
    await settle();
    clock.advance(DEFAULT_GET_TIMEOUT_MS);

    expect(await failure).toBe('get "a.txt" failed: no reply from 10.0.0.5:7001 within 30000 ms');
    expect(catalog.holders("a.txt")).toEqual([DATA_1]);
    expect(
      dataLog.entries.filter(
        (entry) => entry.level === "error" && entry.message === "storage failed to read blob for client",
      ),
    ).toHaveLength(1);
    const masterMessages = masterLog.entries.slice(before).map((entry) => entry.message);
    expect(masterMessages).not.toContain("master logged read ack");
    expect(open.size).toBe(0);
    await stop();
  });

  test("G6 overlapping gets for different files each return their own bytes and close their listeners", async () => {
    const stores = [createMemoryBlobStore(), createMemoryBlobStore()] as const;
    const { client, open, stop } = await cluster(stores);
    await client.put("a.txt", BYTES);
    await client.put("b.txt", OTHER_BYTES);
    await settle();

    const [a, b] = await Promise.all([client.get("a.txt"), client.get("b.txt")]);

    expect(a).toEqual(BYTES);
    expect(b).toEqual(OTHER_BYTES);
    expect(open.size).toBe(0);
    await stop();
  });
});
