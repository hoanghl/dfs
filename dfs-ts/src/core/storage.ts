/**
 * Storage processor: writes a client's upload, then acks the client and the Master.
 *
 * A node runs it next to its role through `CombinedProcessor`. The write is a
 * `writeBlob` output and its outcome a later `writeBlobResult` input, so nothing
 * is acked before the bytes are stored. A failed write is only logged: the
 * protocol has no packet that says an upload failed.
 *
 * Frames it does not own, including undecodable ones, produce no output; the
 * role processor sees the same frame and logs it once.
 */

import { decode, encode } from "../protocol/codec.js";
import {
  createClientRequestAck,
  createClientUploadAck,
  PacketId,
  type ClientUploadPacket,
} from "../protocol/packets.js";
import type { NodeAddress } from "../types.js";
import type { FrameInput } from "./frame.js";
import type { Input, Output, Processor } from "./processor.js";

/** Who to answer once a write settles. */
interface PendingUpload {
  readonly client: NodeAddress;
  readonly name: string;
}

type WriteResultInput = Extract<Input, { readonly kind: "writeBlobResult" }>;

/** Stores uploads and acknowledges each one after its write succeeds. */
export class StorageProcessor implements Processor {
  private port: number | null = null;
  private nextWriteId = 1;
  private readonly pending = new Map<number, PendingUpload>();

  /**
   * @param master Returns the Master to report stored files to, or `null` while unknown.
   *   It is read when a write settles, so the role processor can learn it at any time before.
   */
  constructor(private readonly master: () => NodeAddress | null) {}

  /** Start a write on `ClientUpload`, and answer for it on its `writeBlobResult`. */
  handle(input: Input): Output[] {
    switch (input.kind) {
      case "started":
        this.port = input.port;
        return [];
      case "frame":
        return this.onFrame(input);
      case "writeBlobResult":
        return this.onWriteResult(input);
      default:
        return [];
    }
  }

  /** Storage has no timer. */
  nextDeadline(): number | null {
    return null;
  }

  private onFrame(input: FrameInput): Output[] {
    const result = decode(input.bytes);
    if (!result.ok || result.value.id !== PacketId.ClientUpload) return [];
    return this.onClientUpload(result.value, input.peer);
  }

  /** Remember who sent the upload, at its listening port, and ask for the write. */
  private onClientUpload(packet: ClientUploadPacket, peer: NodeAddress): Output[] {
    const writeId = this.nextWriteId++;
    this.pending.set(writeId, { client: { ip: peer.ip, port: packet.port }, name: packet.name });
    return [{ kind: "writeBlob", writeId, name: packet.name, data: packet.data }];
  }

  /** Ack a stored upload to the client and the Master; a `writeId` it did not issue is ignored. */
  private onWriteResult(input: WriteResultInput): Output[] {
    const upload = this.pending.get(input.writeId);
    if (upload === undefined || this.port === null) return [];
    this.pending.delete(input.writeId);

    const { client, name } = upload;
    if (!input.ok) {
      return [
        {
          kind: "log",
          level: "error",
          message: "storage failed to write upload",
          meta: { name, client, error: input.error },
        },
      ];
    }

    const clientAck: Output = { kind: "send", to: client, bytes: encode(createClientUploadAck()) };
    const master = this.master();
    if (master === null) {
      return [
        clientAck,
        {
          kind: "log",
          level: "warn",
          message: "storage stored upload but knows no master",
          meta: { name, client },
        },
      ];
    }
    return [
      clientAck,
      { kind: "send", to: master, bytes: encode(createClientRequestAck("write", this.port, name)) },
      { kind: "log", level: "info", message: "storage stored upload", meta: { name, client } },
    ];
  }
}
