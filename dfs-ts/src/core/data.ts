/**
 * Data processor: finds the Master through DNS, notifies it, then answers its
 * heartbeats.
 *
 * Unlike the Rust Data node, which gives up for good when DNS has no Master,
 * an empty `AskIpAck` here schedules another `AskIp`, so a Data node started
 * before the Master keeps asking until one exists. A `Heartbeat` is answered
 * to the Master learned from `AskIpAck`, never to the frame's peer, whose port
 * is ephemeral. Pure and synchronous: the retry is a deadline the driver turns
 * into a `timeout` input.
 *
 * `GracefulShutdown` asks the driver to stop, which finishes the reads, writes
 * and sends already started. On a combined node only this role asks: the
 * storage processor leaves the packet alone. The packet carries no sender check.
 */

import { ipv4ToBytes } from "../protocol/bytes.js";
import { encode } from "../protocol/codec.js";
import {
  createAskIp,
  createHeartbeatAck,
  createNotify,
  PacketId,
  type AskIpAckPacket,
  type Packet,
} from "../protocol/packets.js";
import type { NodeAddress } from "../types.js";
import { onFrame, type FrameInput } from "./frame.js";
import type { Input, Output, Processor } from "./processor.js";

/** Pause between two `AskIp` attempts while DNS has no Master, in milliseconds. */
export const DEFAULT_RETRY_MS = 1_000;

/** Tunables of {@link DataProcessor}. */
export interface DataOptions {
  /**
   * IPv4 this node is reachable at, as the Master sees it on the socket; it
   * goes into `HeartbeatAck`. A Rust Master keys members by this IP, so
   * `0.0.0.0` would create a ghost member.
   */
  readonly ip: string;
  /** Pause before asking again after an empty `AskIpAck`; defaults to {@link DEFAULT_RETRY_MS}. */
  readonly retryMs?: number;
}

/** The Data role: asks DNS for the Master on start, retries until there is one, notifies it and answers heartbeats. */
export class DataProcessor implements Processor {
  private port: number | null = null;
  private master: NodeAddress | null = null;
  private retryAt: number | null = null;
  private readonly ip: string;
  private readonly retryMs: number;

  /**
   * @param dns Where `AskIp` goes.
   * @param options Advertised IP and retry pause.
   * @throws RangeError when `options.ip` is not a dotted-quad IPv4: a caller bug, caught before any heartbeat needs it.
   */
  constructor(
    private readonly dns: NodeAddress,
    options: DataOptions,
  ) {
    ipv4ToBytes(options.ip);
    this.ip = options.ip;
    this.retryMs = options.retryMs ?? DEFAULT_RETRY_MS;
  }

  /** The Master learned from `AskIpAck`, or `null` before joining. */
  get masterAddress(): NodeAddress | null {
    return this.master;
  }

  /** React to one input: ask DNS on `started` and on a due `timeout`, join on an `AskIpAck`, answer on a `Heartbeat`. */
  handle(input: Input): Output[] {
    switch (input.kind) {
      case "started":
        this.port = input.port;
        return this.askIp();
      case "timeout":
        return this.onTimeout(input.now);
      case "frame":
        return onFrame(input, (packet) => this.onPacket(packet, input));
      default:
        return [];
    }
  }

  /** The time of the next `AskIp` retry, or `null` when none is pending. */
  nextDeadline(): number | null {
    return this.retryAt;
  }

  /** Ask DNS for the Master, advertising the bound port so DNS replies to the right socket. */
  private askIp(): Output[] {
    if (this.port === null) return [];
    return [
      { kind: "send", to: this.dns, bytes: encode(createAskIp(this.port)) },
      { kind: "log", level: "debug", message: "data asked dns for the master", meta: { dns: this.dns } },
    ];
  }

  /** Retry once the deadline has passed; an early or unexpected `timeout` does nothing. */
  private onTimeout(now: number): Output[] {
    if (this.retryAt === null || now < this.retryAt) return [];
    this.retryAt = null;
    return this.askIp();
  }

  /** Route one decoded packet; packets the Data node does not own are ignored. */
  private onPacket(packet: Packet, input: FrameInput): Output[] {
    switch (packet.id) {
      case PacketId.AskIpAck:
        return this.onAskIpAck(packet, input.now);
      case PacketId.Heartbeat:
        return this.onHeartbeat(input);
      case PacketId.GracefulShutdown:
        return [
          { kind: "log", level: "info", message: "data stopping on request", meta: { peer: input.peer } },
          { kind: "stop" },
        ];
      default:
        return [];
    }
  }

  /** Notify the master from the ack, or schedule a retry when the ack is empty. */
  private onAskIpAck(packet: AskIpAckPacket, now: number): Output[] {
    // Already joined: a late or duplicate ack must not reset the join or the retry.
    if (this.master !== null || this.port === null) return [];

    if (packet.master === null) {
      this.retryAt = now + this.retryMs;
      return [
        {
          kind: "log",
          level: "debug",
          message: "data found no master, will retry",
          meta: { retryAt: this.retryAt },
        },
      ];
    }

    this.retryAt = null;
    this.master = packet.master;
    return [
      { kind: "send", to: this.master, bytes: encode(createNotify("data", this.port)) },
      { kind: "log", level: "info", message: "data notified master", meta: { master: this.master } },
    ];
  }

  /**
   * Answer `Heartbeat` to the Master learned from `AskIpAck`, never to the frame peer.
   *
   * The peer port is ephemeral, so a reply there reaches nothing; the known
   * Master already listens on the port in `AskIpAck`. Before joining there is
   * no address to answer: log and drop, where Rust panics.
   */
  private onHeartbeat(input: FrameInput): Output[] {
    if (this.master === null || this.port === null) {
      return [
        {
          kind: "log",
          level: "warn",
          message: "data ignored heartbeat before joining",
          meta: { peer: input.peer },
        },
      ];
    }
    return [
      {
        kind: "send",
        to: this.master,
        bytes: encode(createHeartbeatAck({ ip: this.ip, port: this.port })),
      },
      {
        kind: "log",
        level: "debug",
        message: "data answered heartbeat",
        meta: { master: this.master },
      },
    ];
  }
}
