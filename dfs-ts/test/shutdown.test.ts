import { describe, expect, test } from "bun:test";

import { createClient } from "../src/client.ts";
import { Catalog } from "../src/core/catalog.ts";
import { Cluster } from "../src/core/cluster.ts";
import { CombinedProcessor } from "../src/core/combined.ts";
import { DataProcessor } from "../src/core/data.ts";
import { DnsProcessor } from "../src/core/dns.ts";
import { DEFAULT_HEARTBEAT_MS, MasterProcessor } from "../src/core/master.ts";
import type { Input, Processor } from "../src/core/processor.ts";
import { StorageProcessor } from "../src/core/storage.ts";
import { NodeDriver } from "../src/driver/driver.ts";
import type { BlobStore, Transport } from "../src/driver/platform.ts";
import { encode } from "../src/protocol/codec.ts";
import { createGracefulShutdown, PacketId } from "../src/protocol/packets.ts";
import type { NodeAddress } from "../src/types.ts";
import {
  createManualClock,
  createMemoryBlobStore,
  createMemoryNetwork,
  createRecordingLogger,
  settle,
  type RecordingLogger,
} from "./memory-platform.ts";

const DNS: NodeAddress = { ip: "10.0.0.1", port: 53 };
const MASTER: NodeAddress = { ip: "10.0.0.4", port: 7000 };
const DATA_1: NodeAddress = { ip: "10.0.0.5", port: 7001 };
const DATA_2: NodeAddress = { ip: "10.0.0.6", port: 7002 };
const BYTES = new TextEncoder().encode("hello");

const SHUTDOWN = encode(createGracefulShutdown());
/** A `GracefulShutdown` frame with one payload byte, which the codec rejects. */
const SHUTDOWN_WITH_PAYLOAD = Uint8Array.of(PacketId.GracefulShutdown, 0, 0, 0, 1, 0);

/** A memory blob store whose reads or writes can be held until the test releases them. */
function holdableStore() {
  const inner = createMemoryBlobStore();
  const gates = { read: Promise.resolve(), write: Promise.resolve() };
  const started = { read: 0, write: 0 };
  const store: BlobStore = {
    async write(name, data) {
      started.write += 1;
      await gates.write;
      await inner.write(name, data);
    },
    async read(name) {
      started.read += 1;
      await gates.read;
      return inner.read(name);
    },
    has: (name) => inner.has(name),
  };
  const hold = (kind: keyof typeof gates) => {
    let release!: () => void;
    gates[kind] = new Promise((resolve) => (release = resolve));
    return release;
  };
  return { store, started, hold };
}

/** DNS, Master and one Data node per store (at most two), joined, plus a client and a shutdown sender. */
async function cluster(stores: readonly BlobStore[]) {
  const network = createMemoryNetwork();
  const catalog = new Catalog();
  const masterClock = createManualClock();
  const dnsLog = createRecordingLogger();
  const masterLog = createRecordingLogger();
  const dataLogs = stores.map(() => createRecordingLogger());
  const start = async (
    processor: Processor,
    address: NodeAddress,
    logger: RecordingLogger,
    clock = createManualClock(),
    store?: BlobStore,
  ) => {
    const node = new NodeDriver(processor, network.createTransport(address.ip), clock, logger, store);
    await node.start(address.port);
    await settle();
    return node;
  };

  const dns = await start(new DnsProcessor(new Cluster()), DNS, dnsLog);
  const master = await start(new MasterProcessor(DNS, new Cluster(), { catalog }), MASTER, masterLog, masterClock);
  const data: NodeDriver[] = [];
  for (const [index, store] of stores.entries()) {
    const address = [DATA_1, DATA_2][index] as NodeAddress;
    const role = new DataProcessor(DNS, { ip: address.ip });
    const storage = new StorageProcessor(() => role.masterAddress);
    const processor = new CombinedProcessor([role, storage]);
    data.push(await start(processor, address, dataLogs[index] as RecordingLogger, createManualClock(), store));
  }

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
  const clientLog = createRecordingLogger();
  const client = createClient({ dns: DNS, transport, clock: createManualClock(), logger: clientLog });

  const sender = network.createTransport("10.0.0.10");
  await sender.listen(0, () => {});
  /** Deliver `frame` to whoever listens on `to`, and let it be handled. */
  const send = async (to: NodeAddress, frame: Uint8Array = SHUTDOWN) => {
    await sender.send(to, frame);
    await settle();
  };

  const stop = () => Promise.all([dns, master, ...data].map((node) => node.stop()));
  return { catalog, client, clientLog, dns, dnsLog, master, masterLog, masterClock, data, dataLogs, open, send, stop };
}

/** Whether `promise` has resolved, after queued work has run. */
async function isResolved(promise: Promise<unknown>): Promise<boolean> {
  let resolved = false;
  void promise.then(() => {
    resolved = true;
  });
  await settle();
  return resolved;
}

/** How often `message` was logged. */
function count(log: RecordingLogger | undefined, message: string): number {
  return log?.entries.filter((entry) => entry.message === message).length ?? 0;
}

describe("Graceful shutdown", () => {
  test("D9 each role asks to stop once on packet 17, and storage leaves it to the Data role", () => {
    const frame: Input = { kind: "frame", bytes: SHUTDOWN, peer: MASTER, now: 0 };
    const data = () => new DataProcessor(DNS, { ip: DATA_1.ip });
    const storage = () => new StorageProcessor(() => null);
    const roles: [string, Processor][] = [
      ["dns", new DnsProcessor(new Cluster())],
      ["master", new MasterProcessor(DNS, new Cluster())],
      ["data", data()],
      ["data", new CombinedProcessor([data(), storage()])],
    ];

    for (const [role, processor] of roles) {
      expect(processor.handle(frame)).toMatchObject([
        { kind: "log", level: "info", message: `${role} stopping on request` },
        { kind: "stop" },
      ]);
    }
    expect(storage().handle(frame)).toEqual([]);
  });

  test("D10 a Data node told to stop during an upload finishes it before closing", async () => {
    const held = holdableStore();
    const { catalog, client, data, send, stop } = await cluster([held.store, createMemoryBlobStore()]);
    const node = data[0] as NodeDriver;
    const release = held.hold("write");

    const put = client.put("a.txt", BYTES);
    await settle();
    expect(held.started.write).toBe(1);
    await send(DATA_1);
    expect(await isResolved(node.closed)).toBe(false);

    release();
    await put;
    await node.closed;
    await settle();

    // The only copy: the Master's replica request finds the listener closed.
    expect(await held.store.read("a.txt")).toEqual(BYTES);
    expect(catalog.holders("a.txt")).toEqual([DATA_1]);
    await stop();
  });

  test("D11 a Data node told to stop during a client read still sends the bytes and the read ack", async () => {
    const held = holdableStore();
    const { client, data, masterLog, send, stop } = await cluster([held.store]);
    const node = data[0] as NodeDriver;
    await client.put("a.txt", BYTES);
    await settle();
    const release = held.hold("read");

    const get = client.get("a.txt");
    await settle();
    expect(held.started.read).toBe(1);
    await send(DATA_1);
    expect(await isResolved(node.closed)).toBe(false);

    release();
    expect(await get).toEqual(BYTES);
    await node.closed;
    await settle();

    expect(count(masterLog, "master logged read ack")).toBe(1);
    await stop();
  });

  test("D12 a Data node told to stop while writing a replica still acks it", async () => {
    const held = holdableStore();
    const { catalog, client, data, masterLog, send, stop } = await cluster([createMemoryBlobStore(), held.store]);
    const node = data[1] as NodeDriver;
    const release = held.hold("write");

    await client.put("a.txt", BYTES);
    await settle();
    expect(held.started.write).toBe(1);
    await send(DATA_2);
    expect(await isResolved(node.closed)).toBe(false);
    expect(catalog.holders("a.txt")).toEqual([DATA_1]);

    release();
    await node.closed;
    await settle();

    expect(count(masterLog, "master recorded replica")).toBe(1);
    expect(catalog.holders("a.txt")).toEqual([DATA_1, DATA_2]);
    await stop();
  });

  test("D13 packet 17 stops an idle Master and DNS, and the heartbeats end", async () => {
    const { dns, master, masterClock, masterLog, dataLogs, send, stop } = await cluster([createMemoryBlobStore()]);
    masterClock.advance(DEFAULT_HEARTBEAT_MS);
    await settle();
    expect(count(dataLogs[0], "data answered heartbeat")).toBe(1);

    await send(MASTER);
    expect(await isResolved(master.closed)).toBe(true);
    await send(DNS);
    expect(await isResolved(dns.closed)).toBe(true);

    masterClock.advance(DEFAULT_HEARTBEAT_MS * 3);
    await settle();
    expect(masterClock.armed()).toBe(0);
    expect(count(masterLog, "master sent heartbeats")).toBe(1);
    expect(count(dataLogs[0], "data answered heartbeat")).toBe(1);
    await stop();
  });

  test("D14 a packet 17 with a payload is dropped, and a running put ignores packet 17", async () => {
    const held = holdableStore();
    const { client, clientLog, dns, dnsLog, master, masterLog, data, dataLogs, open, send, stop } = await cluster([
      held.store,
    ]);
    const nodes = [dns, master, data[0] as NodeDriver];

    for (const address of [DNS, MASTER, DATA_1]) await send(address, SHUTDOWN_WITH_PAYLOAD);
    for (const log of [dnsLog, masterLog, dataLogs[0]]) expect(count(log, "dropped undecodable frame")).toBe(1);
    for (const node of nodes) expect(await isResolved(node.closed)).toBe(false);

    const release = held.hold("write");
    const put = client.put("a.txt", BYTES);
    await settle();
    const [port] = open;
    await send({ ip: "10.0.0.9", port: port as number });
    expect(open.size).toBe(1);

    release();
    // Every node still serves: the upload goes through DNS, Master and Data.
    await put;
    expect(clientLog.entries.map((entry) => entry.message)).toEqual(["client stored file"]);
    await stop();
  });

  test("D15 a Data node told to stop while reading a blob for replication still sends the replica", async () => {
    const held = holdableStore();
    const { catalog, client, data, send, stop } = await cluster([held.store, createMemoryBlobStore()]);
    const node = data[0] as NodeDriver;
    const release = held.hold("read");

    await client.put("a.txt", BYTES);
    await settle();
    expect(held.started.read).toBe(1);
    await send(DATA_1);
    expect(await isResolved(node.closed)).toBe(false);
    expect(catalog.holders("a.txt")).toEqual([DATA_1]);

    release();
    await node.closed;
    await settle();

    expect(catalog.holders("a.txt")).toEqual([DATA_1, DATA_2]);
    await stop();
  });
});
