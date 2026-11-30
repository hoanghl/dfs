/**
 * Master processor: announces itself to DNS, records every node that notifies
 * it, and heartbeats its Data members.
 *
 * The heartbeat timer is `nextDeadline()` plus a `timeout` input, so the
 * driver's injected clock runs it. A `HeartbeatAck` only refreshes a known
 * member; nodes join through `Notify` alone. Marking nodes down waits for M2.2.
 *
 * Unlike the Rust Master, the role byte of a `Notify` is trusted: a peer Master
 * is recorded as a master instead of being filed as Data. The IP always comes
 * from the socket peer and the port from the payload, so the ephemeral TCP port
 * never reaches membership.
 */

import { encode } from "../protocol/codec.js";
import {
  createHeartbeat,
  createNotify,
  PacketId,
  type HeartbeatAckPacket,
  type NotifyPacket,
  type Packet,
} from "../protocol/packets.js";
import type { NodeAddress } from "../types.js";
import type { Cluster } from "./cluster.js";
import { onFrame, type FrameInput } from "./frame.js";
import type { Input, Output, Processor } from "./processor.js";

/** Rust's `interval_heartbeat`: 20 s between heartbeats. */
export const DEFAULT_HEARTBEAT_MS = 20_000;

/** Tunables of {@link MasterProcessor}. */
export interface MasterOptions {
  /** Milliseconds between heartbeats; defaults to {@link DEFAULT_HEARTBEAT_MS}. */
  readonly heartbeatMs?: number;
}

/** The Master role: joins through DNS on start, records every `Notify` sender and heartbeats Data members. */
export class MasterProcessor implements Processor {
  private port: number | null = null;
  private nextHeartbeatAt: number | null = null;
  private readonly heartbeatMs: number;

  /**
   * @param dns Where the startup `Notify` goes.
   * @param cluster Membership store the notifying nodes are recorded in.
   * @param options Heartbeat interval.
   */
  constructor(
    private readonly dns: NodeAddress,
    private readonly cluster: Cluster,
    options: MasterOptions = {},
  ) {
    this.heartbeatMs = options.heartbeatMs ?? DEFAULT_HEARTBEAT_MS;
  }

  /** React to one input: notify DNS on `started`, heartbeat on `timeout`, record members and acks from frames. */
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
    const targets = this.cluster.list().filter((member) => member.role === "data");
    return [
      ...targets.map((member) => ({ kind: "send", to: member.address, bytes }) as const),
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
}
