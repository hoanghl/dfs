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
  createHeartbeat,
  createNotify,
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
const NOW = 1_000;
const BYTES = new Uint8Array([9, 8, 7]);

function setup(master: NodeAddress | null = MASTER) {
  const storage = new StorageProcessor(() => master);
  storage.handle({ kind: "started", port: DATA.port, now: NOW });
  /** A frame from a client whose TCP peer port is not its listening port. */
  const frame = (packet: Packet, ip = "10.0.0.9") =>
    storage.handle({ kind: "frame", bytes: encode(packet), peer: { ip, port: 55_000 }, now: NOW });
  const upload = (name: string, clientPort = 9000, ip?: string) =>
    frame(createClientUpload(clientPort, name, BYTES), ip);
  const result = (writeId: number, ok = true) =>
    storage.handle({ kind: "writeBlobResult", writeId, ok, ...(ok ? {} : { error: "disk full" }), now: NOW });
  return { storage, frame, upload, result };
}

/** The `writeId` of the only output, which must be a `writeBlob`. */
function writeIdOf(outputs: Output[]): number {
  const [output] = outputs;
  if (outputs.length !== 1 || output?.kind !== "writeBlob") throw new Error("expected one writeBlob output");
  return output.writeId;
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
});

describe("Data node with storage", () => {
  test("S8 the combined node joins, stores an upload, then acks the client and the master", async () => {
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
});
