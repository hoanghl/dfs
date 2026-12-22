/**
 * Storage processor: stores uploads and replicas, sends replicas, serves
 * client reads and answers.
 *
 * A node runs it next to its role through `CombinedProcessor`. Reads and
 * writes are `readBlob` and `writeBlob` outputs and their outcomes later
 * `readBlobResult` and `writeBlobResult` inputs, so nothing is acked before
 * the bytes are stored. A failed read or write is only logged: the protocol
 * has no packet that says one failed.
 *
 * On the holder side a `RequestSendReplica` asks for a read, and a successful
 * read is sent to the target as `SendReplica`, not back to the Master. On the
 * target side a `SendReplica` asks for a write of exactly the received bytes,
 * and a successful write is acknowledged to the Master with `SendReplicaAck`.
 * A client's read `RequestFromClient` asks for the local copy; a successful
 * read sends `DataNodeSendData` to the client and then `ClientRequestAck(read)`
 * to the Master.
 *
 * Frames it does not own, including undecodable ones, produce no output; the
 * role processor sees the same frame and logs it once.
 */

import { decode, encode } from "../protocol/codec.js";
import {
  createClientRequestAck,
  createClientUploadAck,
  createDataNodeSendData,
  createSendReplica,
  createSendReplicaAck,
  PacketId,
  type ClientUploadPacket,
  type RequestFromClientPacket,
  type RequestSendReplicaPacket,
  type SendReplicaPacket,
} from "../protocol/packets.js";
import type { NodeAddress } from "../types.js";
import type { FrameInput } from "./frame.js";
import type { Input, Output, Processor } from "./processor.js";

/** Who to answer once an upload's write settles. */
interface PendingUpload {
  readonly kind: "upload";
  readonly client: NodeAddress;
  readonly name: string;
}

/** Who to answer once a replica's write settles; the Master comes from `master()`. */
interface PendingReplica {
  readonly kind: "replica";
  readonly name: string;
}

type PendingWrite = PendingUpload | PendingReplica;

/** Where to send the bytes once a replica read settles. */
interface PendingReplicaRead {
  readonly kind: "replica";
  readonly target: NodeAddress;
  readonly name: string;
}

/** Where to send the bytes once a client read settles. */
interface PendingClientRead {
  readonly kind: "client";
  readonly client: NodeAddress;
  readonly name: string;
}

type PendingRead = PendingReplicaRead | PendingClientRead;

type WriteResultInput = Extract<Input, { readonly kind: "writeBlobResult" }>;
type ReadResultInput = Extract<Input, { readonly kind: "readBlobResult" }>;

/** Stores uploads and replicas and acknowledges each one after its write succeeds. */
export class StorageProcessor implements Processor {
  private port: number | null = null;
  private nextWriteId = 1;
  private nextReadId = 1;
  private readonly pending = new Map<number, PendingWrite>();
  private readonly reads = new Map<number, PendingRead>();

  /**
   * @param master Returns the Master to report stored files to, or `null` while unknown.
   *   It is read when a write settles, so the role processor can learn it at any time before.
   */
  constructor(private readonly master: () => NodeAddress | null) {}

  /** Start reads and writes on frames, and answer for each on its result input. */
  handle(input: Input): Output[] {
    switch (input.kind) {
      case "started":
        this.port = input.port;
        return [];
      case "frame":
        return this.onFrame(input);
      case "writeBlobResult":
        return this.onWriteResult(input);
      case "readBlobResult":
        return this.onReadResult(input);
      default:
        return [];
    }
  }

  /** Storage has no timer. */
  nextDeadline(): number | null {
    return null;
  }

  /** Route the frames storage owns: client uploads, client reads and the two replica transfers. */
  private onFrame(input: FrameInput): Output[] {
    const result = decode(input.bytes);
    if (!result.ok) return [];
    switch (result.value.id) {
      case PacketId.ClientUpload:
        return this.onClientUpload(result.value, input.peer);
      case PacketId.RequestFromClient:
        return this.onRequestFromClient(result.value, input.peer);
      case PacketId.RequestSendReplica:
        return this.onRequestSendReplica(result.value);
      case PacketId.SendReplica:
        return this.onSendReplica(result.value);
      default:
        return [];
    }
  }

  /** Remember who sent the upload, at its listening port, and ask for the write. */
  private onClientUpload(packet: ClientUploadPacket, peer: NodeAddress): Output[] {
    const writeId = this.nextWriteId++;
    this.pending.set(writeId, {
      kind: "upload",
      client: { ip: peer.ip, port: packet.port },
      name: packet.name,
    });
    return [{ kind: "writeBlob", writeId, name: packet.name, data: packet.data }];
  }

  /** Remember where a client's read reply goes and ask for the local copy; the Master owns writes. */
  private onRequestFromClient(packet: RequestFromClientPacket, peer: NodeAddress): Output[] {
    if (packet.action !== "read") return [];
    const readId = this.nextReadId++;
    this.reads.set(readId, {
      kind: "client",
      client: { ip: peer.ip, port: packet.port },
      name: packet.name,
    });
    return [{ kind: "readBlob", readId, name: packet.name }];
  }

  /** Ask for the local copy, remembering where its bytes go once read. */
  private onRequestSendReplica(packet: RequestSendReplicaPacket): Output[] {
    const readId = this.nextReadId++;
    this.reads.set(readId, { kind: "replica", target: packet.target, name: packet.name });
    return [{ kind: "readBlob", readId, name: packet.name }];
  }

  /** Send the bytes to the read's target; a failed read is only logged. */
  private onReadResult(input: ReadResultInput): Output[] {
    const read = this.reads.get(input.readId);
    if (read === undefined) return [];
    this.reads.delete(input.readId);
    return read.kind === "replica"
      ? this.onReplicaReadResult(read, input)
      : this.onClientReadResult(read, input);
  }

  /** Send a holder's bytes to the replica target as `SendReplica`. */
  private onReplicaReadResult(read: PendingReplicaRead, input: ReadResultInput): Output[] {
    const { target, name } = read;
    if (!input.ok || input.data === undefined) {
      return [
        {
          kind: "log",
          level: "error",
          message: "storage failed to read blob for replica",
          meta: { name, target, error: input.error },
        },
      ];
    }
    if (input.data.length === 0) {
      return [
        {
          kind: "log",
          level: "error",
          message: "storage failed to read blob for replica",
          meta: { name, target, error: "empty blob" },
        },
      ];
    }
    return [
      { kind: "send", to: target, bytes: encode(createSendReplica(name, input.data)) },
      { kind: "log", level: "debug", message: "storage sent replica", meta: { name, target } },
    ];
  }

  /** Send a client's bytes, then ack the read to the Master if known. */
  private onClientReadResult(read: PendingClientRead, input: ReadResultInput): Output[] {
    const { client, name } = read;
    if (!input.ok || input.data === undefined) {
      return [
        {
          kind: "log",
          level: "error",
          message: "storage failed to read blob for client",
          meta: { name, client, error: input.error },
        },
      ];
    }
    if (input.data.length === 0) {
      return [
        {
          kind: "log",
          level: "error",
          message: "storage failed to read blob for client",
          meta: { name, client, error: "empty blob" },
        },
      ];
    }
    const data: Output = {
      kind: "send",
      to: client,
      bytes: encode(createDataNodeSendData(name, input.data)),
    };
    const master = this.master();
    if (master === null) {
      return [
        data,
        {
          kind: "log",
          level: "warn",
          message: "storage served read but knows no master",
          meta: { name, client },
        },
      ];
    }
    if (this.port === null) {
      return [
        data,
        {
          kind: "log",
          level: "warn",
          message: "storage served read but has no listening port",
          meta: { name, client },
        },
      ];
    }
    return [
      data,
      { kind: "send", to: master, bytes: encode(createClientRequestAck("read", this.port, name)) },
      { kind: "log", level: "info", message: "storage served read", meta: { name, client } },
    ];
  }

  /** Write exactly the bytes a holder sent, and remember the write as a replica. */
  private onSendReplica(packet: SendReplicaPacket): Output[] {
    const writeId = this.nextWriteId++;
    this.pending.set(writeId, { kind: "replica", name: packet.name });
    return [{ kind: "writeBlob", writeId, name: packet.name, data: packet.data }];
  }

  /** Answer a settled write: uploads ack the client and Master, replicas only the Master. */
  private onWriteResult(input: WriteResultInput): Output[] {
    const write = this.pending.get(input.writeId);
    if (write === undefined) return [];
    this.pending.delete(input.writeId);
    return write.kind === "upload"
      ? this.onUploadResult(write, input)
      : this.onReplicaResult(write, input);
  }

  /** Ack a stored upload to the client and the Master; a failed write logs an error. */
  private onUploadResult(upload: PendingUpload, input: WriteResultInput): Output[] {
    if (this.port === null) return [];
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

  /** Ack a stored replica to the Master only; a failed write or missing Master logs instead. */
  private onReplicaResult(replica: PendingReplica, input: WriteResultInput): Output[] {
    const { name } = replica;
    if (!input.ok) {
      return [
        {
          kind: "log",
          level: "error",
          message: "storage failed to write replica",
          meta: { name, error: input.error },
        },
      ];
    }
    const master = this.master();
    if (master === null) {
      return [
        {
          kind: "log",
          level: "warn",
          message: "storage stored replica but knows no master",
          meta: { name },
        },
      ];
    }
    return [
      { kind: "send", to: master, bytes: encode(createSendReplicaAck(name)) },
      { kind: "log", level: "info", message: "storage stored replica", meta: { name } },
    ];
  }
}
