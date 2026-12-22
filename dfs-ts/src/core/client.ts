/**
 * Client processors: the client's side of one write or one read.
 *
 * A put asks DNS for the Master, asks the Master for a Data node, uploads to
 * that node and waits for its ack. A get asks DNS for the Master, asks the
 * Master for the holder of the file and asks that node for its bytes. No reply
 * names the request it answers, so one processor handles one file and needs a
 * listener of its own.
 *
 * Nothing is retried. The protocol has no packet that says an operation
 * failed, so every reply has a deadline.
 */

import { encode } from "../protocol/codec.js";
import { isValidFileName } from "../protocol/filename.js";
import {
  createAskIp,
  createClientUpload,
  createRequestFromClient,
  PacketId,
  type Packet,
} from "../protocol/packets.js";
import type { NodeAddress } from "../types.js";
import { memberKey } from "./cluster.js";
import { onFrame } from "./frame.js";
import type { Input, Output, Processor } from "./processor.js";

/** Longest wait for each reply, in milliseconds; the last one includes the transfer of the file. */
export const DEFAULT_PUT_TIMEOUT_MS = 30_000;

/** Longest wait for each reply of a get, in milliseconds; the last one includes the transfer of the file. */
export const DEFAULT_GET_TIMEOUT_MS = 30_000;

/** Largest timeout a platform timer accepts without overflowing to a short delay. */
const MAX_TIMEOUT_MS = 2_147_483_647;

function checkTimeoutMs(timeoutMs: number): void {
  if (!Number.isFinite(timeoutMs) || timeoutMs < 1 || timeoutMs > MAX_TIMEOUT_MS) {
    throw new RangeError(`timeoutMs must be between 1 and ${MAX_TIMEOUT_MS}`);
  }
}

/** How a put ended. */
export type PutOutcome = { readonly ok: true } | { readonly ok: false; readonly error: string };

/** How a get ended. */
export type GetOutcome =
  | { readonly ok: true; readonly data: Uint8Array }
  | { readonly ok: false; readonly error: string };

/** The reply the put waits for, who was asked for it and by when it is due. */
interface Waiting {
  readonly reply: Packet["id"];
  readonly from: NodeAddress;
  readonly until: number;
}

/** Stores one file in the cluster; {@link outcome} turns non-null when it is over. */
export class PutProcessor implements Processor {
  private port = 0;
  private waiting: Waiting | null = null;
  private result: PutOutcome | null = null;

  /**
   * @param dns Where `AskIp` goes.
   * @param name Name the file is stored under.
   * @param data File bytes, held by reference until the upload is sent.
   * @param timeoutMs Longest wait for each reply.
   * @throws RangeError when the name breaks the filename rule, `data` is empty or `timeoutMs` is out of range.
   */
  constructor(
    private readonly dns: NodeAddress,
    private readonly name: string,
    private readonly data: Uint8Array,
    private readonly timeoutMs: number = DEFAULT_PUT_TIMEOUT_MS,
  ) {
    if (!isValidFileName(name)) throw new RangeError(`Invalid file name: ${JSON.stringify(name)}`);
    if (data.length === 0) throw new RangeError("Cannot put an empty file");
    checkTimeoutMs(timeoutMs);
  }

  /** `null` while the put is still running. */
  get outcome(): PutOutcome | null {
    return this.result;
  }

  /** Move one step along the write; after the outcome is set, every input is ignored. */
  handle(input: Input): Output[] {
    if (this.result !== null) return [];
    switch (input.kind) {
      case "started":
        this.port = input.port;
        return this.ask(PacketId.AskIpAck, this.dns, encode(createAskIp(this.port)), input.now);
      case "frame":
        return onFrame(input, (packet) => this.onPacket(packet, input.now, input.peer));
      case "timeout":
        if (this.waiting === null || input.now < this.waiting.until) return [];
        return this.fail(`no reply from ${memberKey(this.waiting.from)} within ${this.timeoutMs} ms`);
      case "sendFailed":
        // A late failure of an earlier, already answered send is not this step's problem.
        if (this.waiting === null || memberKey(input.to) !== memberKey(this.waiting.from)) return [];
        return this.fail(`cannot send to ${memberKey(input.to)}`);
      default:
        return [];
    }
  }

  /** The deadline of the awaited reply, or `null` when none is awaited. */
  nextDeadline(): number | null {
    return this.waiting?.until ?? null;
  }

  /** Act on the awaited packet from the awaited node; any other one is ignored. */
  private onPacket(packet: Packet, now: number, peer: NodeAddress): Output[] {
    if (this.waiting === null || packet.id !== this.waiting.reply || peer.ip !== this.waiting.from.ip) return [];
    switch (packet.id) {
      case PacketId.AskIpAck: {
        if (packet.master === null) return this.fail("dns knows no master");
        const request = createRequestFromClient("write", this.port, this.name);
        return this.ask(PacketId.ResponseNodeIp, packet.master, encode(request), now);
      }
      case PacketId.ResponseNodeIp: {
        if (packet.node === null) return this.fail("master has no data node for the file");
        const upload = createClientUpload(this.port, this.name, this.data);
        return this.ask(PacketId.ClientUploadAck, packet.node, encode(upload), now);
      }
      case PacketId.ClientUploadAck:
        this.waiting = null;
        this.result = { ok: true };
        return [{ kind: "log", level: "info", message: "client stored file", meta: { name: this.name } }];
      default:
        return [];
    }
  }

  /** Send one request and start the clock on its reply. */
  private ask(reply: Packet["id"], to: NodeAddress, bytes: Uint8Array, now: number): Output[] {
    this.waiting = { reply, from: to, until: now + this.timeoutMs };
    return [{ kind: "send", to, bytes }];
  }

  private fail(error: string): Output[] {
    this.waiting = null;
    this.result = { ok: false, error };
    return [{ kind: "log", level: "warn", message: "client put failed", meta: { name: this.name, error } }];
  }
}

/** Fetches one file from the cluster; {@link outcome} turns non-null when it is over. */
export class GetProcessor implements Processor {
  private port = 0;
  private waiting: Waiting | null = null;
  private result: GetOutcome | null = null;

  /**
   * @param dns Where `AskIp` goes.
   * @param name Name of the file to read.
   * @param timeoutMs Longest wait for each reply.
   * @throws RangeError when the name breaks the filename rule or `timeoutMs` is out of range.
   */
  constructor(
    private readonly dns: NodeAddress,
    private readonly name: string,
    private readonly timeoutMs: number = DEFAULT_GET_TIMEOUT_MS,
  ) {
    if (!isValidFileName(name)) throw new RangeError(`Invalid file name: ${JSON.stringify(name)}`);
    checkTimeoutMs(timeoutMs);
  }

  /** `null` while the get is still running. */
  get outcome(): GetOutcome | null {
    return this.result;
  }

  /** Move one step along the read; after the outcome is set, every input is ignored. */
  handle(input: Input): Output[] {
    if (this.result !== null) return [];
    switch (input.kind) {
      case "started":
        this.port = input.port;
        return this.ask(PacketId.AskIpAck, this.dns, encode(createAskIp(this.port)), input.now);
      case "frame":
        return onFrame(input, (packet) => this.onPacket(packet, input.now, input.peer));
      case "timeout":
        if (this.waiting === null || input.now < this.waiting.until) return [];
        return this.fail(`no reply from ${memberKey(this.waiting.from)} within ${this.timeoutMs} ms`);
      case "sendFailed":
        // A late failure of an earlier, already answered send is not this step's problem.
        if (this.waiting === null || memberKey(input.to) !== memberKey(this.waiting.from)) return [];
        return this.fail(`cannot send to ${memberKey(input.to)}`);
      default:
        return [];
    }
  }

  /** The deadline of the awaited reply, or `null` when none is awaited. */
  nextDeadline(): number | null {
    return this.waiting?.until ?? null;
  }

  /** Act on the awaited packet from the awaited node; any other one is ignored. */
  private onPacket(packet: Packet, now: number, peer: NodeAddress): Output[] {
    if (this.waiting === null || packet.id !== this.waiting.reply || peer.ip !== this.waiting.from.ip) return [];
    switch (packet.id) {
      case PacketId.AskIpAck: {
        if (packet.master === null) return this.fail("dns knows no master");
        const request = createRequestFromClient("read", this.port, this.name);
        return this.ask(PacketId.ResponseNodeIp, packet.master, encode(request), now);
      }
      case PacketId.ResponseNodeIp: {
        if (packet.node === null) return this.fail("master has no data node for the file");
        const request = createRequestFromClient("read", this.port, this.name);
        return this.ask(PacketId.DataNodeSendData, packet.node, encode(request), now);
      }
      case PacketId.DataNodeSendData:
        if (packet.name !== this.name) {
          return this.fail(`unexpected file name ${JSON.stringify(packet.name)}`);
        }
        this.waiting = null;
        this.result = { ok: true, data: packet.data.slice() };
        return [{ kind: "log", level: "info", message: "client read file", meta: { name: this.name } }];
      default:
        return [];
    }
  }

  /** Send one request and start the clock on its reply. */
  private ask(reply: Packet["id"], to: NodeAddress, bytes: Uint8Array, now: number): Output[] {
    this.waiting = { reply, from: to, until: now + this.timeoutMs };
    return [{ kind: "send", to, bytes }];
  }

  private fail(error: string): Output[] {
    this.waiting = null;
    this.result = { ok: false, error };
    return [{ kind: "log", level: "warn", message: "client get failed", meta: { name: this.name, error } }];
  }
}
