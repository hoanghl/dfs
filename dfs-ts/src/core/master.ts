/**
 * Master processor: announces itself to DNS, records every node that notifies
 * it, heartbeats its Data members, places client uploads and routes client
 * reads to recorded holders.
 *
 * The heartbeat timer is `nextDeadline()` plus a `timeout` input, so the
 * driver's injected clock runs it. A `HeartbeatAck` only refreshes a known
 * member; nodes join through `Notify` alone. Marking nodes down waits for M2.2.
 *
 * Unlike the Rust Master, the role byte of a `Notify` is trusted: a peer Master
 * is recorded as a master instead of being filed as Data. The IP always comes
 * from the socket peer and the port from the payload, so the ephemeral TCP port
 * never reaches membership.
 *
 * Only Data members receive uploads, although Rust lets the Master pick itself.
 * A file enters the catalog on `ClientRequestAck`, not when it is placed; the
 * same handler fills the replica set up to `copies` by asking the upload's
 * holder to send a replica. `pending` remembers that target until a
 * `SendReplicaAck` from its IP records it. Read requests are answered with a
 * recorded holder only, and a Data node's read ack is logged without recording
 * a holder or starting replication.
 *
 * `GracefulShutdown` asks the driver to stop. The packet carries no sender
 * check, and no node is told that another one stopped (M2.2).
 */

import { encode } from "../protocol/codec.js";
import {
  createHeartbeat,
  createNotify,
  createRequestSendReplica,
  createResponseNodeIp,
  PacketId,
  type ClientRequestAckPacket,
  type HeartbeatAckPacket,
  type NotifyPacket,
  type Packet,
  type RequestFromClientPacket,
  type SendReplicaAckPacket,
} from "../protocol/packets.js";
import type { NodeAddress } from "../types.js";
import { Catalog } from "./catalog.js";
import type { Cluster } from "./cluster.js";
import { onFrame, type FrameInput } from "./frame.js";
import type { Input, Output, Processor } from "./processor.js";

/** Rust's `interval_heartbeat`: 20 s between heartbeats. */
export const DEFAULT_HEARTBEAT_MS = 20_000;

/** Copies per file this stage; N > 2 is deferred. */
export const DEFAULT_COPIES = 2;

/** Tunables of {@link MasterProcessor}. */
export interface MasterOptions {
  /** Milliseconds between heartbeats; defaults to {@link DEFAULT_HEARTBEAT_MS}. */
  readonly heartbeatMs?: number;
  /** Where acknowledged uploads are recorded; defaults to an empty {@link Catalog}. */
  readonly catalog?: Catalog;
  /** Copies per file including the original holder; defaults to {@link DEFAULT_COPIES}. */
  readonly copies?: number;
}

/** The Master role: joins through DNS on start, tracks and heartbeats members, places uploads and routes reads. */
export class MasterProcessor implements Processor {
  private port: number | null = null;
  private nextHeartbeatAt: number | null = null;
  private readonly heartbeatMs: number;
  private readonly catalog: Catalog;
  private readonly copies: number;
  /** Replica target chosen for each name, until its SendReplicaAck arrives. */
  private readonly pending = new Map<string, NodeAddress>();

  /**
   * @param dns Where the startup `Notify` goes.
   * @param cluster Membership store the notifying nodes are recorded in.
   * @param options Heartbeat interval, file catalog and copies per file.
   * @throws RangeError when `copies` is not 1 or 2: N > 2 is deferred.
   */
  constructor(
    private readonly dns: NodeAddress,
    private readonly cluster: Cluster,
    options: MasterOptions = {},
  ) {
    this.heartbeatMs = options.heartbeatMs ?? DEFAULT_HEARTBEAT_MS;
    this.catalog = options.catalog ?? new Catalog();
    const copies = options.copies ?? DEFAULT_COPIES;
    if (copies !== 1 && copies !== 2) {
      throw new RangeError(`copies must be 1 or 2, got ${copies}`);
    }
    this.copies = copies;
  }

  /** React to one input: notify DNS on `started`, heartbeat on `timeout`, serve members and clients on frames. */
  handle(input: Input): Output[] {
    switch (input.kind) {
      case "started":
        return this.onStarted(input.port, input.now);
      case "timeout":
        return this.onTimeout(input.now);
      case "frame":
        return onFrame(input, (packet) => this.onPacket(packet, input));
      default:
        return [];
    }
  }

  /** When the next heartbeat is due; `null` until `started`. */
  nextDeadline(): number | null {
    return this.nextHeartbeatAt;
  }

  /** Advertise the bound port so a config of `0` still announces the real one, and arm the first heartbeat. */
  private onStarted(port: number, now: number): Output[] {
    this.port = port;
    this.nextHeartbeatAt = now + this.heartbeatMs;
    return [
      { kind: "send", to: this.dns, bytes: encode(createNotify("master", port)) },
      {
        kind: "log",
        level: "info",
        message: "master notified dns",
        meta: { dns: this.dns, port },
      },
    ];
  }

  /**
   * Send `Heartbeat(port)` to every Data member when the tick is due.
   *
   * The next tick counts from `now`, so a late timer causes no catch-up burst,
   * and it moves even with no members: a past deadline would spin the driver.
   * An early `timeout` does nothing. Peer Masters get no heartbeat (M2.4).
   */
  private onTimeout(now: number): Output[] {
    if (this.port === null || this.nextHeartbeatAt === null || now < this.nextHeartbeatAt) return [];
    this.nextHeartbeatAt = now + this.heartbeatMs;

    const bytes = encode(createHeartbeat(this.port));
    const targets = this.dataNodes();
    return [
      ...targets.map((to) => ({ kind: "send", to, bytes }) as const),
      {
        kind: "log",
        level: "debug",
        message: "master sent heartbeats",
        meta: { count: targets.length },
      },
    ];
  }

  /** Route one decoded packet; packets the Master does not own are ignored. */
  private onPacket(packet: Packet, input: FrameInput): Output[] {
    switch (packet.id) {
      case PacketId.Notify:
        return this.onNotify(packet, input);
      case PacketId.HeartbeatAck:
        return this.onHeartbeatAck(packet, input);
      case PacketId.RequestFromClient:
        return this.onRequestFromClient(packet, input);
      case PacketId.ClientRequestAck:
        return this.onClientRequestAck(packet, input);
      case PacketId.SendReplicaAck:
        return this.onSendReplicaAck(packet, input);
      case PacketId.GracefulShutdown:
        return [
          { kind: "log", level: "info", message: "master stopping on request", meta: { peer: input.peer } },
          { kind: "stop" },
        ];
      default:
        return [];
    }
  }

  /** Record a master or data sender; dns and client roles are logged and ignored. */
  private onNotify(packet: NotifyPacket, input: FrameInput): Output[] {
    if (packet.role !== "master" && packet.role !== "data") {
      return [
        {
          kind: "log",
          level: "warn",
          message: "master ignored notify",
          meta: { role: packet.role, peer: input.peer },
        },
      ];
    }

    // IP from the socket, port from the payload; the key is that pair.
    const address: NodeAddress = { ip: input.peer.ip, port: packet.port };
    const member = this.cluster.upsert(address, packet.role, input.now);
    return [
      {
        kind: "log",
        level: "info",
        message: "master recorded member",
        meta: { address: member.address, role: member.role },
      },
    ];
  }

  /**
   * Refresh `lastSeen` of the acking member; an unknown sender is logged, not added.
   *
   * The key is the socket IP plus the ack's port, as for `Notify`: the IP inside
   * the ack is not trusted.
   */
  private onHeartbeatAck(packet: HeartbeatAckPacket, input: FrameInput): Output[] {
    const address: NodeAddress = { ip: input.peer.ip, port: packet.node.port };
    const member = this.cluster.touch(address, input.now);
    if (member === undefined) {
      return [
        {
          kind: "log",
          level: "warn",
          message: "master ignored heartbeat ack",
          meta: { address, peer: input.peer },
        },
      ];
    }
    return [
      {
        kind: "log",
        level: "debug",
        message: "master refreshed member",
        meta: { address: member.address },
      },
    ];
  }

  /**
   * Answer a client request with the Data node that should take an upload or
   * that already holds a read file, or with `null` when there is no such Data
   * member. Reads only pick recorded holders and never fall back to placement.
   */
  private onRequestFromClient(packet: RequestFromClientPacket, input: FrameInput): Output[] {
    const client: NodeAddress = { ip: input.peer.ip, port: packet.port };
    if (packet.action === "read") {
      const node = this.catalog.holder(packet.name, this.dataNodes());
      return [
        { kind: "send", to: client, bytes: encode(createResponseNodeIp(node)) },
        {
          kind: "log",
          level: node === null ? "warn" : "info",
          message: node === null ? "master has no data node for read" : "master placed read",
          meta: node === null ? { name: packet.name, client } : { name: packet.name, client, node },
        },
      ];
    }

    const node = this.catalog.place(packet.name, this.dataNodes());
    return [
      { kind: "send", to: client, bytes: encode(createResponseNodeIp(node)) },
      {
        kind: "log",
        level: node === null ? "warn" : "info",
        message: node === null ? "master has no data node for upload" : "master placed upload",
        meta: { name: packet.name, client, node },
      },
    ];
  }

  /**
   * Record the file a Data member says it stored and fill its replica set.
   *
   * A sender that is not a Data member is logged and ignored. A Data member's
   * read ack is logged only: it never records a holder, touches `pending` or
   * starts replication. A duplicate write ack for a name with a replica pending
   * is ignored. Otherwise the first holder is asked to send a replica until the
   * file has `copies` holders, or until no non-holding Data member remains.
   */
  private onClientRequestAck(packet: ClientRequestAckPacket, input: FrameInput): Output[] {
    const address: NodeAddress = { ip: input.peer.ip, port: packet.port };
    if (this.cluster.get(address)?.role !== "data") {
      return [
        {
          kind: "log",
          level: "warn",
          message: "master ignored client request ack",
          meta: { action: packet.action, name: packet.name, address },
        },
      ];
    }
    if (packet.action === "read") {
      return [
        {
          kind: "log",
          level: "info",
          message: "master logged read ack",
          meta: { name: packet.name, address },
        },
      ];
    }
    if (this.pending.has(packet.name)) {
      return [
        {
          kind: "log",
          level: "warn",
          message: "master ignored duplicate client request ack",
          meta: { name: packet.name, address },
        },
      ];
    }

    this.catalog.record(packet.name, address);
    const recorded: Output = {
      kind: "log",
      level: "info",
      message: "master recorded file",
      meta: { name: packet.name, address },
    };
    if (this.catalog.holders(packet.name).length >= this.copies) return [recorded];

    const target = this.catalog.replicaTarget(packet.name, this.dataNodes());
    if (target === null) return [recorded];

    this.pending.set(packet.name, target);
    return [
      { kind: "send", to: address, bytes: encode(createRequestSendReplica(target, packet.name)) },
      recorded,
    ];
  }

  /**
   * Record the pending target a SendReplicaAck matches.
   *
   * The ack carries only the name and no listening port, so it matches when
   * `pending[name]` exists and the frame peer has the pending target's IP.
   * Anything else is logged and leaves the catalog and pending map unchanged.
   */
  private onSendReplicaAck(packet: SendReplicaAckPacket, input: FrameInput): Output[] {
    const target = this.pending.get(packet.name);
    if (target === undefined || target.ip !== input.peer.ip) {
      return [
        {
          kind: "log",
          level: "warn",
          message: "master ignored send replica ack",
          meta: { name: packet.name, peer: input.peer },
        },
      ];
    }

    this.catalog.record(packet.name, target);
    this.pending.delete(packet.name);
    return [
      {
        kind: "log",
        level: "info",
        message: "master recorded replica",
        meta: { name: packet.name, address: target },
      },
    ];
  }

  /** Addresses of the Data members, in the order they joined. */
  private dataNodes(): NodeAddress[] {
    return this.cluster
      .list()
      .filter((member) => member.role === "data")
      .map((member) => member.address);
  }
}
