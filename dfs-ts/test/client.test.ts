import { describe, expect, test } from "bun:test";

import { createClient } from "../src/client.ts";
import { DEFAULT_PUT_TIMEOUT_MS, PutProcessor } from "../src/core/client.ts";
import type { Input, Output } from "../src/core/processor.ts";
import type { Transport } from "../src/driver/platform.ts";
import { encode } from "../src/protocol/codec.ts";
import {
  createAskIp,
  createAskIpAck,
  createClientUpload,
  createClientUploadAck,
  createRequestFromClient,
  createResponseNodeIp,
  type Packet,
} from "../src/protocol/packets.ts";
import type { NodeAddress } from "../src/types.ts";
import { createManualClock, createMemoryNetwork, createRecordingLogger, settle } from "./memory-platform.ts";

const DNS: NodeAddress = { ip: "10.0.0.1", port: 53 };
const MASTER: NodeAddress = { ip: "10.0.0.4", port: 7000 };
const DATA: NodeAddress = { ip: "10.0.0.5", port: 7001 };
const BYTES = new Uint8Array([1, 2, 3]);
const PORT = 9000;
const NOW = 1_000;

const frame = (packet: Packet, now = NOW): Input => ({ kind: "frame", bytes: encode(packet), peer: DNS, now });
const sends = (outputs: Output[]) => outputs.filter((output) => output.kind === "send");
const send = (to: NodeAddress, packet: Packet) => ({ kind: "send" as const, to, bytes: encode(packet) });

/** A processor that has sent `AskIp` and then been given `replies`. */
function putAfter(...replies: Packet[]): PutProcessor {
  const put = new PutProcessor(DNS, "a.txt", BYTES);
  put.handle({ kind: "started", port: PORT, now: NOW });
  for (const reply of replies) put.handle(frame(reply));
  return put;
}

describe("PutProcessor", () => {
  test("P1 walks DNS, Master and Data node, then succeeds on the ack", () => {
    const put = new PutProcessor(DNS, "a.txt", BYTES);
    expect(put.handle({ kind: "started", port: PORT, now: NOW })).toEqual([send(DNS, createAskIp(PORT))]);
    expect(sends(put.handle(frame(createAskIpAck(MASTER))))).toEqual([
      send(MASTER, createRequestFromClient("write", PORT, "a.txt")),
    ]);
    expect(sends(put.handle(frame(createResponseNodeIp(DATA))))).toEqual([
      send(DATA, createClientUpload(PORT, "a.txt", BYTES)),
    ]);
    expect(put.outcome).toBeNull();
    put.handle(frame(createClientUploadAck()));
    expect(put.outcome).toEqual({ ok: true });
    expect(put.nextDeadline()).toBeNull();
  });

  test("P2 fails when there is no master or no data node", () => {
    expect(putAfter(createAskIpAck(null)).outcome).toEqual({ ok: false, error: "dns knows no master" });
    expect(putAfter(createAskIpAck(MASTER), createResponseNodeIp(null)).outcome).toEqual({
      ok: false,
      error: "master has no data node for the file",
    });
  });

  test("P3 ignores a packet it is not waiting for", () => {
    const put = putAfter();
    expect(put.handle(frame(createClientUploadAck()))).toEqual([]);
    expect(put.outcome).toBeNull();
  });

  test("P4 only a failed send to the awaited node fails the put", () => {
    const put = putAfter(createAskIpAck(MASTER));
    expect(put.handle({ kind: "sendFailed", to: DNS, now: NOW })).toEqual([]);
    put.handle({ kind: "sendFailed", to: MASTER, now: NOW });
    expect(put.outcome).toEqual({ ok: false, error: "cannot send to 10.0.0.4:7000" });
  });

  test("P5 each reply gets its own deadline", () => {
    const put = putAfter();
    expect(put.nextDeadline()).toBe(NOW + DEFAULT_PUT_TIMEOUT_MS);
    put.handle(frame(createAskIpAck(MASTER), NOW + 500));
    const until = NOW + 500 + DEFAULT_PUT_TIMEOUT_MS;
    expect(put.nextDeadline()).toBe(until);
    expect(put.handle({ kind: "timeout", now: until - 1 })).toEqual([]);
    put.handle({ kind: "timeout", now: until });
    expect(put.outcome).toEqual({ ok: false, error: "no reply from 10.0.0.4:7000 within 30000 ms" });
  });

  test("P6 rejects a bad name and empty data before sending anything", () => {
    expect(() => new PutProcessor(DNS, "a/b", BYTES)).toThrow(RangeError);
    expect(() => new PutProcessor(DNS, "a.txt", new Uint8Array(0))).toThrow(RangeError);
  });
});

/** A client on the memory network that counts its open listeners. */
function setup() {
  const network = createMemoryNetwork();
  const transport = network.createTransport("10.0.0.9");
  const open = new Set<number>();
  const counted: Transport = {
    send: (to, bytes) => transport.send(to, bytes),
    async listen(port, onFrame) {
      const server = await transport.listen(port, onFrame);
      open.add(server.port);
      return { port: server.port, close: async () => (open.delete(server.port), server.close()) };
    },
  };
  const clock = createManualClock();
  const client = createClient({ dns: DNS, transport: counted, clock, logger: createRecordingLogger() });
  return { network, clock, client, open };
}

describe("createClient", () => {
  test("P7 overlapping puts listen on their own ports and close them on failure", async () => {
    const { clock, client, open } = setup();
    const results = Promise.allSettled([client.put("a.txt", BYTES), client.put("b.txt", BYTES)]);
    await settle();
    expect(open.size).toBe(2);

    clock.advance(DEFAULT_PUT_TIMEOUT_MS);
    expect((await results).map((result) => result.status)).toEqual(["rejected", "rejected"]);
    expect(open.size).toBe(0);
  });

  test("P8 rejects with the reason and closes the listener", async () => {
    const { network, client, open } = setup();
    const dns = network.createTransport(DNS.ip);
    await dns.listen(DNS.port, () => {
      const [port] = open;
      void dns.send({ ip: "10.0.0.9", port: port as number }, encode(createAskIpAck(null)));
    });

    await expect(client.put("a.txt", BYTES)).rejects.toThrow('put "a.txt" failed: dns knows no master');
    expect(open.size).toBe(0);
  });

  test("P9 an invalid name rejects without opening a listener", async () => {
    const { client, open } = setup();
    await expect(client.put("..", BYTES)).rejects.toThrow(RangeError);
    expect(open.size).toBe(0);
  });
});
