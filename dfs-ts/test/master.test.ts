import { describe, expect, test } from "bun:test";

import { Catalog } from "../src/core/catalog.ts";
import { Cluster } from "../src/core/cluster.ts";
import { DnsProcessor } from "../src/core/dns.ts";
import { DEFAULT_HEARTBEAT_MS, MasterProcessor } from "../src/core/master.ts";
import { NodeDriver } from "../src/driver/driver.ts";
import { decode, encode } from "../src/protocol/codec.ts";
import {
  createAskIp,
  createAskIpAck,
  createClientRequestAck,
  createHeartbeat,
  createHeartbeatAck,
  createNotify,
  createRequestFromClient,
  createRequestSendReplica,
  createResponseNodeIp,
  createSendReplicaAck,
  type Packet,
} from "../src/protocol/packets.ts";
import type { NodeAddress } from "../src/types.ts";
import { createManualClock, createMemoryNetwork, createRecordingLogger, settle } from "./memory-platform.ts";

const DNS: NodeAddress = { ip: "10.0.0.1", port: 53 };
const MASTER: NodeAddress = { ip: "10.0.0.4", port: 7000 };
const DATA: NodeAddress = { ip: "10.0.0.5", port: 7001 };
const DATA2: NodeAddress = { ip: "10.0.0.8", port: 7004 };
const PEER_MASTER: NodeAddress = { ip: "10.0.0.6", port: 7002 };
const STRANGER: NodeAddress = { ip: "10.0.0.7", port: 7003 };
const NOW = 1_000;

function setup(heartbeatMs?: number) {
  const cluster = new Cluster();
  const master = new MasterProcessor(DNS, cluster, heartbeatMs === undefined ? {} : { heartbeatMs });
  const frame = (packet: Packet, peer: NodeAddress, now = NOW) =>
    master.handle({ kind: "frame", bytes: encode(packet), peer, now });
  return { cluster, master, frame };
}

describe("MasterProcessor", () => {
  test("master registers with dns on start", () => {
    const { master } = setup();

    const outputs = master.handle({ kind: "started", port: MASTER.port, now: NOW });

    expect(outputs).toHaveLength(2);
    expect(outputs[0]).toEqual({
      kind: "send",
      to: DNS,
      bytes: encode(createNotify("master", MASTER.port)),
    });
    expect(outputs[1]).toMatchObject({
      kind: "log",
      level: "info",
      message: "master notified dns",
    });
  });

  test("the started notify registers the master on a DnsProcessor", () => {
    const { master } = setup();
    const dnsCluster = new Cluster();
    const dns = new DnsProcessor(dnsCluster);

    const [notify] = master.handle({ kind: "started", port: MASTER.port, now: NOW });
    if (notify?.kind !== "send") throw new Error("expected a send output");
    const socketPeer: NodeAddress = { ip: MASTER.ip, port: 51_234 };
    dns.handle({ kind: "frame", bytes: notify.bytes, peer: socketPeer, now: NOW });

    // The ephemeral socket port never reaches membership; the payload port does.
    expect(dnsCluster.list()).toEqual([{ address: MASTER, role: "master", lastSeen: NOW }]);
    const [reply] = dns.handle({
      kind: "frame",
      bytes: encode(createAskIp(9999)),
      peer: DATA,
      now: NOW,
    });
    if (reply?.kind !== "send") throw new Error("expected a send output");
    expect(decode(reply.bytes)).toEqual({ ok: true, value: createAskIpAck(MASTER) });
  });

  test("master records data member", () => {
    const { cluster, frame } = setup();

    const outputs = frame(createNotify("data", DATA.port), DATA);

    expect(cluster.get(DATA)).toEqual({ address: DATA, role: "data", lastSeen: NOW });
    expect(cluster.list()).toHaveLength(1);
    expect(outputs).toMatchObject([
      { kind: "log", level: "info", message: "master recorded member" },
    ]);
  });

  test("master records peer master and ignores other roles", () => {
    const { cluster, frame } = setup();

    frame(createNotify("master", PEER_MASTER.port), PEER_MASTER);
    const dnsNotify = frame(createNotify("dns", STRANGER.port), STRANGER);
    const clientNotify = frame(createNotify("client", STRANGER.port), STRANGER);

    // Rust would file the peer master as Data; the role byte wins here.
    expect(cluster.list()).toHaveLength(1);
    expect(cluster.get(PEER_MASTER)?.role).toBe("master");
    for (const outputs of [dnsNotify, clientNotify]) {
      expect(outputs).toMatchObject([
        { kind: "log", level: "warn", message: "master ignored notify" },
      ]);
    }
  });

  test("records the payload port, not the socket port", () => {
    const { cluster, frame } = setup();

    frame(createNotify("data", DATA.port), { ip: DATA.ip, port: 61_000 });

    expect(cluster.list().map((member) => member.address)).toEqual([DATA]);
  });

  test("re-notify refreshes lastSeen on the same key", () => {
    const { cluster, frame } = setup();

    frame(createNotify("data", DATA.port), DATA, NOW);
    frame(createNotify("data", DATA.port), DATA, NOW + 5000);

    expect(cluster.get(DATA)?.lastSeen).toBe(NOW + 5000);
    expect(cluster.list()).toHaveLength(1);
  });

  test("drops an undecodable frame and has no deadline", () => {
    const { master } = setup();

    const outputs = master.handle({
      kind: "frame",
      bytes: Uint8Array.of(15, 0),
      peer: DATA,
      now: NOW,
    });

    expect(outputs).toMatchObject([
      { kind: "log", level: "warn", message: "dropped undecodable frame" },
    ]);
    expect(master.nextDeadline()).toBeNull();
  });
});

describe("MasterProcessor heartbeat", () => {
  const INTERVAL = DEFAULT_HEARTBEAT_MS;
  const sends = (outputs: ReturnType<MasterProcessor["handle"]>) =>
    outputs.flatMap((output) => (output.kind === "send" ? [output] : []));

  /** Started master with two Data members and one peer Master. */
  function started(heartbeatMs?: number) {
    const ctx = setup(heartbeatMs);
    ctx.master.handle({ kind: "started", port: MASTER.port, now: NOW });
    ctx.frame(createNotify("data", DATA.port), DATA);
    ctx.frame(createNotify("data", DATA2.port), DATA2);
    ctx.frame(createNotify("master", PEER_MASTER.port), PEER_MASTER);
    return ctx;
  }

  test("H1 started schedules the first heartbeat one interval later and keeps the dns notify", () => {
    const { master } = setup();

    const outputs = master.handle({ kind: "started", port: MASTER.port, now: NOW });

    expect(master.nextDeadline()).toBe(NOW + INTERVAL);
    expect(outputs[0]).toEqual({
      kind: "send",
      to: DNS,
      bytes: encode(createNotify("master", MASTER.port)),
    });
  });

  test("H2 a due timeout heartbeats Data members only and re-arms", () => {
    const { master } = started();
    const due = NOW + INTERVAL;

    const outputs = master.handle({ kind: "timeout", now: due });

    const heartbeat = encode(createHeartbeat(MASTER.port));
    expect(sends(outputs)).toEqual([
      { kind: "send", to: DATA, bytes: heartbeat },
      { kind: "send", to: DATA2, bytes: heartbeat },
    ]);
    expect(master.nextDeadline()).toBe(due + INTERVAL);
  });

  test("a late timeout re-arms from now, with no catch-up burst", () => {
    const { master } = started();
    const late = NOW + 3 * INTERVAL + 5;

    expect(sends(master.handle({ kind: "timeout", now: late }))).toHaveLength(2);

    expect(master.nextDeadline()).toBe(late + INTERVAL);
  });

  test("H3 an early timeout sends nothing and keeps the deadline", () => {
    const { master } = started();

    const outputs = master.handle({ kind: "timeout", now: NOW + INTERVAL - 1 });

    expect(outputs).toEqual([]);
    expect(master.nextDeadline()).toBe(NOW + INTERVAL);
  });

  test("H4 a due tick with no Data members sends nothing and still re-arms", () => {
    const { master, frame } = setup();
    master.handle({ kind: "started", port: MASTER.port, now: NOW });
    frame(createNotify("master", PEER_MASTER.port), PEER_MASTER);
    const due = NOW + INTERVAL;

    const outputs = master.handle({ kind: "timeout", now: due });

    expect(sends(outputs)).toEqual([]);
    expect(master.nextDeadline()).toBe(due + INTERVAL);
  });

  test("a timeout before started does nothing", () => {
    const { master } = setup();

    expect(master.handle({ kind: "timeout", now: NOW + INTERVAL })).toEqual([]);
    expect(master.nextDeadline()).toBeNull();
  });

  test("heartbeatMs is configurable", () => {
    const { master } = setup(500);

    master.handle({ kind: "started", port: MASTER.port, now: NOW });

    expect(master.nextDeadline()).toBe(NOW + 500);
    master.handle({ kind: "timeout", now: NOW + 500 });
    expect(master.nextDeadline()).toBe(NOW + 1000);
  });

  test("H5 an ack refreshes lastSeen and keeps the role; the payload ip is ignored", () => {
    const { cluster, frame } = started();
    const later = NOW + 7_000;

    // The socket IP identifies the member; the ip inside the ack is not trusted.
    const outputs = frame(
      createHeartbeatAck({ ip: "192.168.9.9", port: DATA.port }),
      { ip: DATA.ip, port: 61_000 },
      later,
    );

    expect(cluster.get(DATA)).toEqual({ address: DATA, role: "data", lastSeen: later });
    expect(cluster.get(DATA2)?.lastSeen).toBe(NOW);
    expect(cluster.list()).toHaveLength(3);
    expect(outputs).toMatchObject([{ kind: "log", level: "debug" }]);
  });

  test("an ack from a peer Master keeps it a master", () => {
    const { cluster, frame } = started();

    frame(createHeartbeatAck(PEER_MASTER), PEER_MASTER, NOW + 1);

    expect(cluster.get(PEER_MASTER)).toEqual({ address: PEER_MASTER, role: "master", lastSeen: NOW + 1 });
  });

  test("H6 an ack from an unknown node logs a warning and leaves the cluster unchanged", () => {
    const { cluster, frame } = started();
    const before = cluster.list();

    const outputs = frame(createHeartbeatAck(STRANGER), STRANGER, NOW + 1);

    expect(outputs).toMatchObject([
      { kind: "log", level: "warn", message: "master ignored heartbeat ack" },
    ]);
    expect(cluster.list()).toEqual(before);
  });
});

describe("MasterProcessor uploads", () => {
  const CLIENT: NodeAddress = { ip: "10.0.0.9", port: 7005 };
  /** The socket peer of a client: same ip, ephemeral port. */
  const CLIENT_SOCKET: NodeAddress = { ip: CLIENT.ip, port: 61_000 };
  /** The socket peer of a Data node delivering an ack: its IP and an ephemeral port. */
  const socketOf = (address: NodeAddress): NodeAddress => ({ ip: address.ip, port: 61_000 });
  const DATA3: NodeAddress = { ip: "10.0.0.10", port: 7007 };

  type Outputs = ReturnType<MasterProcessor["handle"]>;
  const decodedSends = (outputs: Outputs) =>
    outputs.flatMap((output) => {
      if (output.kind !== "send") return [];
      const decoded = decode(output.bytes);
      if (!decoded.ok) throw new Error("send output does not decode");
      return [{ to: output.to, packet: decoded.value }];
    });
  const logs = (outputs: Outputs) =>
    outputs.flatMap((output) => (output.kind === "log" ? [output] : []));

  /** Master with a peer Master and, unless told otherwise, two Data members. */
  function joined(dataNodes: readonly NodeAddress[] = [DATA, DATA2], copies?: number) {
    const cluster = new Cluster();
    const catalog = new Catalog();
    const master = new MasterProcessor(
      DNS,
      cluster,
      copies === undefined ? { catalog } : { catalog, copies },
    );
    cluster.upsert(PEER_MASTER, "master", NOW);
    for (const address of dataNodes) cluster.upsert(address, "data", NOW);
    const frame = (packet: Packet, peer: NodeAddress) =>
      master.handle({ kind: "frame", bytes: encode(packet), peer, now: NOW });
    const write = (name: string) =>
      frame(createRequestFromClient("write", CLIENT.port, name), CLIENT_SOCKET);
    const read = (name: string) =>
      frame(createRequestFromClient("read", CLIENT.port, name), CLIENT_SOCKET);
    const reply = (node: NodeAddress | null) => ({
      kind: "send",
      to: CLIENT,
      bytes: encode(createResponseNodeIp(node)),
    });
    const ack = (holder: NodeAddress, name: string) =>
      frame(createClientRequestAck("write", holder.port, name), socketOf(holder));
    const readAck = (holder: NodeAddress, name: string) =>
      frame(createClientRequestAck("read", holder.port, name), socketOf(holder));
    const replicaAck = (name: string, from: NodeAddress = DATA2) =>
      frame(createSendReplicaAck(name), socketOf(from));
    return { catalog, frame, write, read, reply, ack, readAck, replicaAck };
  }

  test("U1 a write request is answered on the client's payload port with a Data member", () => {
    const { write, reply } = joined();

    const outputs = write("a.txt");

    // The peer Master joined first and holds no file, yet it is never picked.
    expect(outputs).toHaveLength(2);
    expect(outputs[0]).toEqual(reply(DATA));
    expect(outputs[1]).toMatchObject({ kind: "log", level: "info", message: "master placed upload" });
  });

  test("U2 with no Data member the reply carries null", () => {
    const { write, reply } = joined([]);

    const outputs = write("a.txt");

    expect(outputs[0]).toEqual(reply(null));
    expect(outputs[1]).toMatchObject({ kind: "log", level: "warn" });
  });

  test("U3 an ack from a Data member records the file and shifts the next placement", () => {
    const { catalog, write, reply, ack } = joined();

    ack(DATA, "a.txt");

    expect(catalog.holders("a.txt")).toEqual([DATA]);
    expect(write("b.txt")[0]).toEqual(reply(DATA2));
    expect(write("a.txt")[0]).toEqual(reply(DATA));
  });

  test("U4 an ack from a non-Data sender is ignored; a Data read ack is not ignored", () => {
    const { catalog, frame } = joined();

    const ignored = [
      frame(createClientRequestAck("write", STRANGER.port, "a.txt"), STRANGER),
      frame(createClientRequestAck("write", PEER_MASTER.port, "a.txt"), PEER_MASTER),
      frame(createClientRequestAck("read", STRANGER.port, "a.txt"), STRANGER),
    ];

    expect(catalog.holders("a.txt")).toEqual([]);
    for (const outputs of ignored) {
      expect(outputs).toMatchObject([
        { kind: "log", level: "warn", message: "master ignored client request ack" },
      ]);
    }

    const readAck = frame(createClientRequestAck("read", DATA.port, "a.txt"), DATA);
    expect(readAck).toMatchObject([
      { kind: "log", level: "info", message: "master logged read ack" },
    ]);
  });

  test("U5 a read request returns the recorded holder or null with its log", () => {
    const { ack, read, reply } = joined();
    ack(DATA, "a.txt");

    const found = read("a.txt");
    expect(found[0]).toEqual(reply(DATA));
    expect(found[1]).toMatchObject({
      kind: "log",
      level: "info",
      message: "master placed read",
      meta: { name: "a.txt", client: CLIENT, node: DATA },
    });

    const missing = read("b.txt");
    expect(missing[0]).toEqual(reply(null));
    expect(missing[1]).toMatchObject({
      kind: "log",
      level: "warn",
      message: "master has no data node for read",
      meta: { name: "b.txt", client: CLIENT },
    });
  });

  test("U6 a Master built without a catalog still records and places", () => {
    const { master, frame } = setup();
    frame(createNotify("data", DATA.port), DATA);
    frame(createNotify("data", DATA2.port), DATA2);
    frame(createClientRequestAck("write", DATA.port, "a.txt"), DATA);

    const [sent] = master.handle({
      kind: "frame",
      bytes: encode(createRequestFromClient("write", CLIENT.port, "b.txt")),
      peer: CLIENT_SOCKET,
      now: NOW,
    });

    expect(sent).toEqual({ kind: "send", to: CLIENT, bytes: encode(createResponseNodeIp(DATA2)) });
  });

  test("R12 ack from A records A and asks A to send a replica to B at A's advertised port", () => {
    const { catalog, ack } = joined();

    const outputs = ack(DATA, "a.txt");

    expect(catalog.holders("a.txt")).toEqual([DATA]);
    expect(decodedSends(outputs)).toEqual([
      { to: DATA, packet: createRequestSendReplica(DATA2, "a.txt") },
    ]);
    expect(logs(outputs)).toContainEqual(
      expect.objectContaining({ level: "info", message: "master recorded file" }),
    );
  });

  test("R13 with only one Data member the file is recorded and nothing is sent", () => {
    const { catalog, ack } = joined([DATA]);

    const outputs = ack(DATA, "a.txt");

    expect(catalog.holders("a.txt")).toEqual([DATA]);
    expect(decodedSends(outputs)).toEqual([]);
    expect(logs(outputs)).toContainEqual(
      expect.objectContaining({ level: "info", message: "master recorded file" }),
    );
  });

  test("R14 SendReplicaAck from B's IP records the pending target and clears pending", () => {
    const { catalog, ack, replicaAck } = joined();
    ack(DATA, "a.txt");

    const outputs = replicaAck("a.txt");

    expect(catalog.holders("a.txt")).toEqual([DATA, DATA2]);
    expect(logs(outputs)).toContainEqual(
      expect.objectContaining({ level: "info", message: "master recorded replica" }),
    );
    // Pending is cleared: another ack from B has nothing to match.
    expect(replicaAck("a.txt")).toMatchObject([
      { kind: "log", level: "warn", message: "master ignored send replica ack" },
    ]);
    expect(catalog.holders("a.txt")).toEqual([DATA, DATA2]);
  });

  test("R15 SendReplicaAck with no pending, or from another IP, warns and leaves catalog unchanged", () => {
    const { catalog, frame, ack, replicaAck } = joined();

    expect(replicaAck("a.txt")).toMatchObject([
      { kind: "log", level: "warn", message: "master ignored send replica ack" },
    ]);
    expect(catalog.holders("a.txt")).toEqual([]);

    ack(DATA, "b.txt");
    const wrongIp = frame(createSendReplicaAck("b.txt"), socketOf(STRANGER));
    expect(wrongIp).toMatchObject([
      { kind: "log", level: "warn", message: "master ignored send replica ack" },
    ]);
    expect(catalog.holders("b.txt")).toEqual([DATA]);

    // The wrong-IP ack kept the pending target, so B's real ack still records it.
    replicaAck("b.txt");
    expect(catalog.holders("b.txt")).toEqual([DATA, DATA2]);
  });

  test("R16 an ack when N holders are already recorded sends nothing", () => {
    const { catalog, ack, replicaAck } = joined();
    ack(DATA, "a.txt");
    replicaAck("a.txt");

    const outputs = ack(DATA, "a.txt");

    expect(decodedSends(outputs)).toEqual([]);
    expect(catalog.holders("a.txt")).toEqual([DATA, DATA2]);
    expect(logs(outputs)).toContainEqual(
      expect.objectContaining({ level: "info", message: "master recorded file" }),
    );
  });

  test("R17 after a replicated write on A and B the next upload goes to C", () => {
    const { write, reply, ack, replicaAck } = joined([DATA, DATA2, DATA3]);
    ack(DATA, "a.txt");
    replicaAck("a.txt");

    expect(write("b.txt")[0]).toEqual(reply(DATA3));
  });

  test("R18 a peer Master is never a replica target", () => {
    const { catalog, ack } = joined([DATA]);

    const outputs = ack(DATA, "a.txt");

    expect(decodedSends(outputs)).toEqual([]);
    expect(catalog.holders("a.txt")).toEqual([DATA]);
  });

  test("R19 duplicate ClientRequestAck while pending warns and changes nothing", () => {
    const { catalog, ack, replicaAck } = joined();
    ack(DATA, "a.txt");

    const duplicate = ack(DATA, "a.txt");

    expect(decodedSends(duplicate)).toEqual([]);
    expect(duplicate).toMatchObject([
      { kind: "log", level: "warn", message: "master ignored duplicate client request ack" },
    ]);
    expect(catalog.holders("a.txt")).toEqual([DATA]);

    // The pending entry was not overwritten or cleared.
    replicaAck("a.txt");
    expect(catalog.holders("a.txt")).toEqual([DATA, DATA2]);
  });

  test("copies is configurable: 1 records the file without a replica request", () => {
    const { catalog, ack } = joined([DATA, DATA2], 1);

    const outputs = ack(DATA, "a.txt");

    expect(catalog.holders("a.txt")).toEqual([DATA]);
    expect(decodedSends(outputs)).toEqual([]);
  });

  test.each([0, 3, 1.5])("copies %p is rejected", (copies) => {
    expect(() => new MasterProcessor(DNS, new Cluster(), { copies })).toThrow(RangeError);
  });

  test("U7 a read with no Data node or only a non-Data holder replies null and records nothing", () => {
    const { read, reply } = joined([]);

    const noData = read("a.txt");
    expect(noData[0]).toEqual(reply(null));
    expect(noData[1]).toMatchObject({ kind: "log", level: "warn", message: "master has no data node for read" });

    const cluster = new Cluster();
    const catalog = new Catalog();
    const master = new MasterProcessor(DNS, cluster, { catalog });
    cluster.upsert(PEER_MASTER, "master", NOW);
    catalog.record("a.txt", PEER_MASTER);
    const outputs = master.handle({
      kind: "frame",
      bytes: encode(createRequestFromClient("read", CLIENT.port, "a.txt")),
      peer: CLIENT_SOCKET,
      now: NOW,
    });

    expect(outputs[0]).toEqual(reply(null));
    expect(catalog.holders("a.txt")).toEqual([PEER_MASTER]);
  });

  test("U8 read acks from Data log only and leave catalog and pending untouched", () => {
    const { catalog, ack, readAck, replicaAck, read } = joined();
    ack(DATA, "a.txt");

    const first = readAck(DATA2, "a.txt");
    const duplicate = readAck(DATA2, "a.txt");
    const fresh = readAck(DATA, "b.txt");

    for (const outputs of [first, duplicate, fresh]) {
      expect(outputs).toMatchObject([
        { kind: "log", level: "info", message: "master logged read ack" },
      ]);
      expect(decodedSends(outputs)).toEqual([]);
    }
    expect(catalog.holders("a.txt")).toEqual([DATA]);
    expect(catalog.holders("b.txt")).toEqual([]);

    // The pending target survived the read acks and still records its replica.
    replicaAck("a.txt");
    expect(catalog.holders("a.txt")).toEqual([DATA, DATA2]);
    expect(read("a.txt")[0]).toEqual({ kind: "send", to: CLIENT, bytes: encode(createResponseNodeIp(DATA)) });
  });

  test("U9 read requests do not record or replace holders and pick the first recorded one", () => {
    const { catalog, read, reply, ack, replicaAck } = joined();
    // Record DATA2 first, then DATA as its replica; DATA is the first Data candidate.
    ack(DATA2, "a.txt");
    replicaAck("a.txt", DATA);

    expect(catalog.holders("a.txt")).toEqual([DATA2, DATA]);
    expect(read("a.txt")[0]).toEqual(reply(DATA2));

    const missing = read("b.txt");
    expect(missing[0]).toEqual(reply(null));
    expect(catalog.holders("b.txt")).toEqual([]);
    expect(catalog.holders("a.txt")).toEqual([DATA2, DATA]);
  });

  test("U10 read acks from a non-member sender warn and change nothing", () => {
    const { catalog, frame, ack, replicaAck } = joined();
    ack(DATA, "a.txt");

    const fromMaster = frame(createClientRequestAck("read", PEER_MASTER.port, "a.txt"), PEER_MASTER);
    const fromStranger = frame(createClientRequestAck("read", STRANGER.port, "a.txt"), STRANGER);

    for (const outputs of [fromMaster, fromStranger]) {
      expect(outputs).toMatchObject([
        { kind: "log", level: "warn", message: "master ignored client request ack" },
      ]);
      expect(decodedSends(outputs)).toEqual([]);
    }
    expect(catalog.holders("a.txt")).toEqual([DATA]);

    replicaAck("a.txt");
    expect(catalog.holders("a.txt")).toEqual([DATA, DATA2]);
  });
});

describe("Master heartbeat on the driver", () => {
  test("H7 advancing the injected clock one interval sends the heartbeats", async () => {
    const network = createMemoryNetwork();
    const received: Packet[] = [];
    await network.createTransport(DATA.ip).listen(DATA.port, (frame) => {
      const decoded = decode(frame);
      if (decoded.ok) received.push(decoded.value);
    });
    const cluster = new Cluster();
    cluster.upsert(DATA, "data", NOW);
    const clock = createManualClock();
    const master = new NodeDriver(
      new MasterProcessor(DNS, cluster, { heartbeatMs: 500 }),
      network.createTransport(MASTER.ip),
      clock,
      createRecordingLogger(),
    );
    await master.start(MASTER.port);

    clock.advance(499);
    await settle();
    expect(received).toEqual([]);

    clock.advance(1);
    await settle();
    expect(received).toEqual([createHeartbeat(MASTER.port)]);

    clock.advance(500);
    await settle();
    expect(received).toHaveLength(2);
    await master.stop();
  });
});

describe("DNS and Master on the driver", () => {
  test("master is registered on DNS after start (master half of F3)", async () => {
    const network = createMemoryNetwork();
    const dnsCluster = new Cluster();
    const dns = new NodeDriver(
      new DnsProcessor(dnsCluster),
      network.createTransport(DNS.ip),
      createManualClock(),
      createRecordingLogger(),
    );
    const master = new NodeDriver(
      new MasterProcessor(DNS, new Cluster()),
      network.createTransport(MASTER.ip),
      createManualClock(),
      createRecordingLogger(),
    );

    await dns.start(DNS.port);
    await master.start(MASTER.port);
    await settle();

    expect(dnsCluster.list()).toEqual([
      { address: MASTER, role: "master", lastSeen: expect.any(Number) },
    ]);
    await Promise.all([dns.stop(), master.stop()]);
  });
});
