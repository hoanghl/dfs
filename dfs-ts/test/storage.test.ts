import { describe, expect, test } from "bun:test";

import { CombinedProcessor } from "../src/core/combined.ts";
import { DataProcessor } from "../src/core/data.ts";
import type { Output } from "../src/core/processor.ts";
import { StorageProcessor } from "../src/core/storage.ts";
import { NodeDriver } from "../src/driver/driver.ts";
import { decode, encode } from "../src/protocol/codec.ts";
import {
  createAskIp,
  createAskIpAck,
  createClientRequestAck,
  createClientUpload,
  createClientUploadAck,
  createDataNodeSendData,
  createHeartbeat,
  createNotify,
  createRequestFromClient,
  createRequestSendReplica,
  createSendReplica,
  createSendReplicaAck,
  type Packet,
} from "../src/protocol/packets.ts";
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
const DATA: NodeAddress = { ip: "10.0.0.5", port: 7001 };
const TARGET: NodeAddress = { ip: "10.0.0.6", port: 7002 };
const NOW = 1_000;
const BYTES = new Uint8Array([9, 8, 7]);
const REPLICA_BYTES = new Uint8Array([4, 5, 6]);

function setup(master: NodeAddress | null = MASTER) {
  const storage = new StorageProcessor(() => master);
  storage.handle({ kind: "started", port: DATA.port, now: NOW });
  /** A frame from a client whose TCP peer port is not its listening port. */
  const frame = (packet: Packet, ip = "10.0.0.9") =>
    storage.handle({ kind: "frame", bytes: encode(packet), peer: { ip, port: 55_000 }, now: NOW });
  const upload = (name: string, clientPort = 9000, ip?: string) =>
    frame(createClientUpload(clientPort, name, BYTES), ip);
  const readRequest = (name: string, clientPort = 9000, ip?: string) =>
    frame(createRequestFromClient("read", clientPort, name), ip);
  const request = (name: string, target = TARGET) => frame(createRequestSendReplica(target, name));
  const replica = (name: string, data = REPLICA_BYTES) => frame(createSendReplica(name, data));
  const result = (writeId: number, ok = true) =>
    storage.handle({ kind: "writeBlobResult", writeId, ok, ...(ok ? {} : { error: "disk full" }), now: NOW });
  const readOk = (readId: number, data: Uint8Array = BYTES) =>
    storage.handle({ kind: "readBlobResult", readId, ok: true, data, now: NOW });
  const readFail = (readId: number, error = "no blob named notes.txt") =>
    storage.handle({ kind: "readBlobResult", readId, ok: false, error, now: NOW });
  return { storage, frame, upload, readRequest, request, replica, result, readOk, readFail };
}

/** The `writeId` of the only output, which must be a `writeBlob`. */
function writeIdOf(outputs: Output[]): number {
  const [output] = outputs;
  if (outputs.length !== 1 || output?.kind !== "writeBlob") throw new Error("expected one writeBlob output");
  return output.writeId;
}

/** The `readId` of the only output, which must be a `readBlob`. */
function readIdOf(outputs: Output[]): number {
  const [output] = outputs;
  if (outputs.length !== 1 || output?.kind !== "readBlob") throw new Error("expected one readBlob output");
  return output.readId;
}

/** Every `send` output, decoded. */
function sends(outputs: Output[]): { to: NodeAddress; packet: Packet }[] {
  return outputs.flatMap((output) => {
    if (output.kind !== "send") return [];
    const result = decode(output.bytes);
    if (!result.ok) throw new Error("send output does not decode");
    return [{ to: output.to, packet: result.value }];
  });
}

/** Levels of the `log` outputs. */
const logLevels = (outputs: Output[]) => outputs.flatMap((output) => (output.kind === "log" ? [output.level] : []));

describe("StorageProcessor", () => {
  test("S1 an upload asks for one write with its name and bytes, and answers nobody yet", () => {
    const { upload } = setup();

    const outputs = upload("notes.txt");

    expect(outputs).toEqual([{ kind: "writeBlob", writeId: expect.any(Number), name: "notes.txt", data: BYTES }]);
  });

  test("S2 a stored upload acks the client on its payload port, and the master with the node's port", () => {
    const { upload, result } = setup();

    const outputs = result(writeIdOf(upload("notes.txt")));

    expect(sends(outputs)).toEqual([
      { to: { ip: "10.0.0.9", port: 9000 }, packet: createClientUploadAck() },
      { to: MASTER, packet: createClientRequestAck("write", DATA.port, "notes.txt") },
    ]);
  });

  test("S3 a failed write logs an error and acks nobody", () => {
    const { upload, result } = setup();

    const outputs = result(writeIdOf(upload("notes.txt")), false);

    expect(sends(outputs)).toEqual([]);
    expect(logLevels(outputs)).toEqual(["error"]);
  });

  test("S4 a result for an unknown or already answered writeId does nothing", () => {
    const { upload, result } = setup();
    const writeId = writeIdOf(upload("notes.txt"));

    expect(result(writeId + 1)).toEqual([]);
    result(writeId);
    expect(result(writeId)).toEqual([]);
  });

  test("S5 uploads finishing out of order are each answered to their own client", () => {
    const { upload, result } = setup();
    const first = writeIdOf(upload("first.txt", 9000, "10.0.0.8"));
    const second = writeIdOf(upload("second.txt", 9001, "10.0.0.9"));

    expect(second).not.toBe(first);
    expect(sends(result(second))).toMatchObject([
      { to: { ip: "10.0.0.9", port: 9001 } },
      { to: MASTER, packet: { name: "second.txt" } },
    ]);
    expect(sends(result(first))).toMatchObject([
      { to: { ip: "10.0.0.8", port: 9000 } },
      { to: MASTER, packet: { name: "first.txt" } },
    ]);
  });

  test("S6 with no master known, the client is still acked and a warning logged", () => {
    const { upload, result } = setup(null);

    const outputs = result(writeIdOf(upload("notes.txt")));

    expect(sends(outputs)).toEqual([{ to: { ip: "10.0.0.9", port: 9000 }, packet: createClientUploadAck() }]);
    expect(logLevels(outputs)).toEqual(["warn"]);
  });

  test("S7 other packets and undecodable frames produce no output", () => {
    const { storage, frame } = setup();

    expect(frame(createHeartbeat(MASTER.port))).toEqual([]);
    expect(storage.handle({ kind: "frame", bytes: new Uint8Array([255]), peer: MASTER, now: NOW })).toEqual([]);
  });

  test("S8 a client read request asks for one read and answers nobody yet", () => {
    const { readRequest } = setup();

    const outputs = readRequest("notes.txt");

    expect(outputs).toEqual([{ kind: "readBlob", readId: expect.any(Number), name: "notes.txt" }]);
  });

  test("S9 a client read result sends DataNodeSendData, then acks the Master with the node's port", () => {
    const { readRequest, readOk } = setup();
    const outputs = readOk(readIdOf(readRequest("notes.txt", 9000, "10.0.0.9")), BYTES);

    expect(sends(outputs)).toEqual([
      { to: { ip: "10.0.0.9", port: 9000 }, packet: createDataNodeSendData("notes.txt", BYTES) },
      { to: MASTER, packet: createClientRequestAck("read", DATA.port, "notes.txt") },
    ]);
    expect(logLevels(outputs)).toEqual(["info"]);
  });

  test("S10 a failed client read logs an error, and unknown or answered readIds do nothing", () => {
    const { readRequest, readOk, readFail } = setup();
    const readId = readIdOf(readRequest("missing.txt"));

    const failed = readFail(readId, "no blob named missing.txt");
    expect(sends(failed)).toEqual([]);
    expect(logLevels(failed)).toEqual(["error"]);
    expect(readOk(readId)).toEqual([]);
    expect(readOk(readId + 1)).toEqual([]);
  });

  test("S11 with no master known, a client read still sends the data and logs a warning", () => {
    const { readRequest, readOk } = setup(null);

    const outputs = readOk(readIdOf(readRequest("notes.txt")));

    expect(sends(outputs)).toEqual([
      { to: { ip: "10.0.0.9", port: 9000 }, packet: createDataNodeSendData("notes.txt", BYTES) },
    ]);
    expect(logLevels(outputs)).toEqual(["warn"]);
  });

  test("S12 write requests and other frames are ignored", () => {
    const { storage, frame } = setup();

    expect(frame(createRequestFromClient("write", 9000, "notes.txt"))).toEqual([]);
    expect(frame(createHeartbeat(MASTER.port))).toEqual([]);
    expect(storage.handle({ kind: "frame", bytes: new Uint8Array([255]), peer: MASTER, now: NOW })).toEqual([]);
  });

  test("S13 replica read and client read in flight, settling in reverse order, each get their own output", () => {
    const { request, readRequest, readOk } = setup();
    const replicaId = readIdOf(request("copy.txt"));
    const clientId = readIdOf(readRequest("notes.txt"));

    expect(clientId).not.toBe(replicaId);
    expect(sends(readOk(clientId, BYTES))).toEqual([
      { to: { ip: "10.0.0.9", port: 9000 }, packet: createDataNodeSendData("notes.txt", BYTES) },
      { to: MASTER, packet: createClientRequestAck("read", DATA.port, "notes.txt") },
    ]);
    expect(sends(readOk(replicaId, REPLICA_BYTES))).toEqual([
      { to: TARGET, packet: createSendReplica("copy.txt", REPLICA_BYTES) },
    ]);
  });

  test("S16 an empty blob read logs an error instead of throwing for client and replica reads", () => {
    const { readRequest, request, readOk } = setup();
    const clientOutputs = readOk(readIdOf(readRequest("empty.txt")), new Uint8Array());
    expect(sends(clientOutputs)).toEqual([]);
    expect(logLevels(clientOutputs)).toEqual(["error"]);
    expect(clientOutputs).toMatchObject([
      { kind: "log", message: "storage failed to read blob for client", meta: { name: "empty.txt", error: "empty blob" } },
    ]);

    const replicaOutputs = readOk(readIdOf(request("empty-copy.txt")), new Uint8Array());
    expect(sends(replicaOutputs)).toEqual([]);
    expect(logLevels(replicaOutputs)).toEqual(["error"]);
  });

  test("S17 a known master with no started port still sends the data, warns about the port and does not ack", () => {
    const storage = new StorageProcessor(() => MASTER);
    const requestOutputs = storage.handle({
      kind: "frame",
      bytes: encode(createRequestFromClient("read", 9000, "notes.txt")),
      peer: { ip: "10.0.0.9", port: 55_000 },
      now: NOW,
    });
    const outputs = storage.handle({
      kind: "readBlobResult",
      readId: readIdOf(requestOutputs),
      ok: true,
      data: BYTES,
      now: NOW,
    });

    expect(sends(outputs)).toEqual([
      { to: { ip: "10.0.0.9", port: 9000 }, packet: createDataNodeSendData("notes.txt", BYTES) },
    ]);
    expect(logLevels(outputs)).toEqual(["warn"]);
    expect(outputs).toContainEqual({
      kind: "log",
      level: "warn",
      message: "storage served read but has no listening port",
      meta: { name: "notes.txt", client: { ip: "10.0.0.9", port: 9000 } },
    });
  });

  test("R2–R3 RequestSendReplica asks for one read, and its result is sent to the target", () => {
    const { request, readOk } = setup();

    const outputs = request("notes.txt");
    expect(outputs).toEqual([{ kind: "readBlob", readId: expect.any(Number), name: "notes.txt" }]);
    expect(sends(readOk(readIdOf(outputs), REPLICA_BYTES))).toEqual([
      { to: TARGET, packet: createSendReplica("notes.txt", REPLICA_BYTES) },
    ]);
  });

  test("R4 a missing file logs an error and sends nothing", () => {
    const { request, readFail } = setup();
    const outputs = readFail(readIdOf(request("missing.txt")), "no blob named missing.txt");

    expect(sends(outputs)).toEqual([]);
    expect(logLevels(outputs)).toEqual(["error"]);
  });

  test("R5–R6 SendReplica writes exactly the received bytes, and its stored replica acks only the Master", () => {
    const { replica, result } = setup();

    const outputs = replica("notes.txt");
    expect(outputs).toEqual([
      { kind: "writeBlob", writeId: expect.any(Number), name: "notes.txt", data: REPLICA_BYTES },
    ]);
    expect(sends(result(writeIdOf(outputs)))).toEqual([
      { to: MASTER, packet: createSendReplicaAck("notes.txt") },
    ]);
  });

  test("R7 a failed replica write logs an error, a missing Master logs a warning, neither acks", () => {
    const failed = setup();
    const failedOutputs = failed.result(writeIdOf(failed.replica("notes.txt")), false);
    expect(sends(failedOutputs)).toEqual([]);
    expect(logLevels(failedOutputs)).toEqual(["error"]);

    const orphan = setup(null);
    const orphanOutputs = orphan.result(writeIdOf(orphan.replica("notes.txt")));
    expect(sends(orphanOutputs)).toEqual([]);
    expect(logLevels(orphanOutputs)).toEqual(["warn"]);
  });
});

describe("Data node with storage", () => {
  test("S14 a combined Data node serves a client read and acks the read to the Master", async () => {
    const network = createMemoryNetwork();
    const clock = createManualClock();
    const blobStore = createMemoryBlobStore();
    await blobStore.write("notes.txt", BYTES);
    const data = new DataProcessor(DNS, { ip: DATA.ip });
    const processor = new CombinedProcessor([data, new StorageProcessor(() => data.masterAddress)]);
    const node = new NodeDriver(processor, network.createTransport(DATA.ip), clock, createRecordingLogger(), blobStore);

    /** A bare peer that records every packet it receives. */
    const listen = async (address: NodeAddress) => {
      const transport = network.createTransport(address.ip);
      const received: Packet[] = [];
      await transport.listen(address.port, (bytes) => {
        const result = decode(bytes);
        if (result.ok) received.push(result.value);
      });
      return { received, send: (packet: Packet) => transport.send(DATA, encode(packet)) };
    };
    const client: NodeAddress = { ip: "10.0.0.9", port: 9000 };
    const dns = await listen(DNS);
    const master = await listen(MASTER);
    const user = await listen(client);

    await node.start(DATA.port);
    await settle();
    expect(dns.received).toEqual([createAskIp(DATA.port)]);
    await dns.send(createAskIpAck(MASTER));
    await settle();

    await user.send(createRequestFromClient("read", client.port, "notes.txt"));
    await settle();

    expect(user.received).toEqual([createDataNodeSendData("notes.txt", BYTES)]);
    expect(master.received).toEqual([
      createNotify("data", DATA.port),
      createClientRequestAck("read", DATA.port, "notes.txt"),
    ]);
    await node.stop();
  });

  test("S15 the combined node joins, stores an upload, then acks the client and the master", async () => {
    const network = createMemoryNetwork();
    const clock = createManualClock();
    const blobStore = createMemoryBlobStore();
    const data = new DataProcessor(DNS, { ip: DATA.ip });
    const processor = new CombinedProcessor([data, new StorageProcessor(() => data.masterAddress)]);
    const node = new NodeDriver(processor, network.createTransport(DATA.ip), clock, createRecordingLogger(), blobStore);

    /** A bare peer that records every packet it receives. */
    const listen = async (address: NodeAddress) => {
      const transport = network.createTransport(address.ip);
      const received: Packet[] = [];
      await transport.listen(address.port, (bytes) => {
        const result = decode(bytes);
        if (result.ok) received.push(result.value);
      });
      return { received, send: (packet: Packet) => transport.send(DATA, encode(packet)) };
    };
    const client: NodeAddress = { ip: "10.0.0.9", port: 9000 };
    const dns = await listen(DNS);
    const master = await listen(MASTER);
    const user = await listen(client);

    await node.start(DATA.port);
    await settle();
    expect(dns.received).toEqual([createAskIp(DATA.port)]);
    await dns.send(createAskIpAck(MASTER));
    await settle();

    await user.send(createClientUpload(client.port, "notes.txt", BYTES));
    await settle();

    expect(await blobStore.read("notes.txt")).toEqual(BYTES);
    expect(user.received).toEqual([createClientUploadAck()]);
    expect(master.received).toEqual([
      createNotify("data", DATA.port),
      createClientRequestAck("write", DATA.port, "notes.txt"),
    ]);
    await node.stop();
  });

  test("R8 an upload and a replica in flight, settling in reverse order, each get their own acks", () => {
    const { upload, replica, result } = setup();
    const uploadId = writeIdOf(upload("upload.txt"));
    const replicaId = writeIdOf(replica("replica.txt"));

    expect(replicaId).not.toBe(uploadId);
    expect(sends(result(replicaId))).toEqual([{ to: MASTER, packet: createSendReplicaAck("replica.txt") }]);
    expect(sends(result(uploadId))).toEqual([
      { to: { ip: "10.0.0.9", port: 9000 }, packet: createClientUploadAck() },
      { to: MASTER, packet: createClientRequestAck("write", DATA.port, "upload.txt") },
    ]);
  });

  test("R9 two combined Data nodes: B stores A's bytes and the Master gets SendReplicaAck", async () => {
    const network = createMemoryNetwork();
    const clock = createManualClock();
    const aStore = createMemoryBlobStore();
    const bStore = createMemoryBlobStore();
    await aStore.write("notes.txt", BYTES);

    const aData = new DataProcessor(DNS, { ip: DATA.ip });
    const bData = new DataProcessor(DNS, { ip: TARGET.ip });
    const a = new NodeDriver(
      new CombinedProcessor([aData, new StorageProcessor(() => MASTER)]),
      network.createTransport(DATA.ip),
      clock,
      createRecordingLogger(),
      aStore,
    );
    const b = new NodeDriver(
      new CombinedProcessor([bData, new StorageProcessor(() => MASTER)]),
      network.createTransport(TARGET.ip),
      clock,
      createRecordingLogger(),
      bStore,
    );

    const masterTransport = network.createTransport(MASTER.ip);
    const masterReceived: Packet[] = [];
    await masterTransport.listen(MASTER.port, (bytes) => {
      const decoded = decode(bytes);
      if (decoded.ok) masterReceived.push(decoded.value);
    });

    await a.start(DATA.port);
    await b.start(TARGET.port);
    await masterTransport.send(DATA, encode(createRequestSendReplica(TARGET, "notes.txt")));
    await settle();

    expect(await bStore.read("notes.txt")).toEqual(BYTES);
    expect(masterReceived).toEqual([createSendReplicaAck("notes.txt")]);
    await a.stop();
    await b.stop();
  });
});
