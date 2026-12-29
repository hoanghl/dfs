/**
 * Packets exchanged by the nodes (initialization, heartbeat, client reads and
 * writes, replication, and graceful shutdown), plus the wire codes they share.
 *
 * A packet is a plain value: no bytes, no I/O. Only `codec.ts` knows the frame
 * layout, and only the platform adapters see sockets.
 */

import type { NodeAddress, Role } from "../types.js";

/**
 * Packet ids from the Rust `PacketId`. Only the M1.1 to M1.6 packets are
 * listed; the remaining ids arrive with the milestone that needs them.
 */
export const PacketId = {
  Heartbeat: 1,
  HeartbeatAck: 2,
  RequestSendReplica: 3,
  SendReplica: 4,
  SendReplicaAck: 5,
  AskIp: 6,
  AskIpAck: 7,
  RequestFromClient: 8,
  ResponseNodeIp: 9,
  ClientUpload: 10,
  DataNodeSendData: 11,
  ClientRequestAck: 12,
  Notify: 15,
  ClientUploadAck: 16,
  GracefulShutdown: 17,
} as const;

export type PacketId = (typeof PacketId)[keyof typeof PacketId];

/**
 * Wire code for every role, from the Rust `Role` enum.
 *
 * `default` (0) is not a node role: it is rejected wherever a role is read.
 */
export const RoleCode = {
  Default: 0,
  Master: 1,
  Data: 2,
  Dns: 3,
  Client: 4,
} as const;

/** Wire code for the action a client asks of the Master. */
export const ActionCode = {
  Read: 0,
  Write: 1,
} as const;

/** What a client wants the cluster to do with a file. */
export type Action = "read" | "write";

/** Data or Client → DNS: "which node is the current master?". */
export interface AskIpPacket {
  readonly id: typeof PacketId.AskIp;
  /** Port the sender listens on for replies; the IP comes from the socket. */
  readonly port: number;
}

/**
 * DNS → requester: the current master, or `null` while there is none.
 *
 * The Rust decoder turns an empty payload into an error, so the Data node never
 * sees it and never recovers; here the empty payload is a valid value.
 */
export interface AskIpAckPacket {
  readonly id: typeof PacketId.AskIpAck;
  readonly master: NodeAddress | null;
}

/** Master → DNS, Master → Master, Data → Master: "I am here, at this port". */
export interface NotifyPacket {
  readonly id: typeof PacketId.Notify;
  readonly role: Role;
  /** Port the sender listens on; the IP always comes from the socket peer. */
  readonly port: number;
}

/** Master → Data: "are you alive?". */
export interface HeartbeatPacket {
  readonly id: typeof PacketId.Heartbeat;
  /** Port the Master listens on; the Data node answers there, not to the TCP peer. */
  readonly port: number;
}

/** Data → Master: "alive". */
export interface HeartbeatAckPacket {
  readonly id: typeof PacketId.HeartbeatAck;
  /** The Data node's own advertised address, sent on the wire as ASCII `ip:port`. */
  readonly node: NodeAddress;
}

/** Client → Master: "I want to read or write this file". */
export interface RequestFromClientPacket {
  readonly id: typeof PacketId.RequestFromClient;
  readonly action: Action;
  /** Port the client listens on; the IP always comes from the socket peer. */
  readonly port: number;
  readonly name: string;
}

/**
 * Master → Client: the Data node that will take or hold the file.
 *
 * `null` means no Data node can take it, which Rust reports as a parse error.
 */
export interface ResponseNodeIpPacket {
  readonly id: typeof PacketId.ResponseNodeIp;
  readonly node: NodeAddress | null;
}

/** Client → Data: the file bytes, after the client split on `||`. */
export interface ClientUploadPacket {
  readonly id: typeof PacketId.ClientUpload;
  /** Port the client listens on; the IP always comes from the socket peer. */
  readonly port: number;
  readonly name: string;
  /** A `subarray` view of the decoded frame, not a copy. */
  readonly data: Uint8Array;
}

/** Data → Client: the file bytes, after the data node split on `||`. */
export interface DataNodeSendDataPacket {
  readonly id: typeof PacketId.DataNodeSendData;
  readonly name: string;
  /** A `subarray` view of the decoded frame, not a copy. */
  readonly data: Uint8Array;
}

/** Data → Master: "I finished this client's read or write". */
export interface ClientRequestAckPacket {
  readonly id: typeof PacketId.ClientRequestAck;
  readonly action: Action;
  /** Port the Data node listens on; the IP always comes from the socket peer. */
  readonly port: number;
  readonly name: string;
}

/** Data → Client: "your upload is stored". */
export interface ClientUploadAckPacket {
  readonly id: typeof PacketId.ClientUploadAck;
}

/** Master → holder A: "send this file to the target node". */
export interface RequestSendReplicaPacket {
  readonly id: typeof PacketId.RequestSendReplica;
  /** Data node that will receive the copy. */
  readonly target: NodeAddress;
  readonly name: string;
}

/** Holder A → target B: the file bytes, after splitting on `||`. */
export interface SendReplicaPacket {
  readonly id: typeof PacketId.SendReplica;
  readonly name: string;
  /** A `subarray` view of the decoded frame, not a copy. */
  readonly data: Uint8Array;
}

/**
 * Target B → Master: "I stored the replica".
 *
 * The payload is only the name; the Master gets the IP from the socket and
 * matches the pending request by name and peer IP.
 */
export interface SendReplicaAckPacket {
  readonly id: typeof PacketId.SendReplicaAck;
  readonly name: string;
}

/**
 * Any sender → node: "stop once the work you have started is done".
 *
 * The payload is empty, so the packet carries nothing but its id.
 */
export interface GracefulShutdownPacket {
  readonly id: typeof PacketId.GracefulShutdown;
}

/** Every packet this milestone can encode and decode. */
export type Packet =
  | HeartbeatPacket
  | HeartbeatAckPacket
  | AskIpPacket
  | AskIpAckPacket
  | RequestFromClientPacket
  | ResponseNodeIpPacket
  | ClientUploadPacket
  | DataNodeSendDataPacket
  | ClientRequestAckPacket
  | NotifyPacket
  | ClientUploadAckPacket
  | RequestSendReplicaPacket
  | SendReplicaPacket
  | SendReplicaAckPacket
  | GracefulShutdownPacket;

/** Build a `Heartbeat` packet. */
export function createHeartbeat(port: number): HeartbeatPacket {
  return { id: PacketId.Heartbeat, port };
}

/** Build a `HeartbeatAck` packet. */
export function createHeartbeatAck(node: NodeAddress): HeartbeatAckPacket {
  return { id: PacketId.HeartbeatAck, node };
}

/** Build an `AskIp` packet. */
export function createAskIp(port: number): AskIpPacket {
  return { id: PacketId.AskIp, port };
}

/** Build an `AskIpAck` packet; `null` means the DNS has no master yet. */
export function createAskIpAck(master: NodeAddress | null): AskIpAckPacket {
  return { id: PacketId.AskIpAck, master };
}

/** Build a `RequestFromClient` packet. */
export function createRequestFromClient(
  action: Action,
  port: number,
  name: string,
): RequestFromClientPacket {
  return { id: PacketId.RequestFromClient, action, port, name };
}

/** Build a `ResponseNodeIp` packet; `null` means no node can take the file. */
export function createResponseNodeIp(node: NodeAddress | null): ResponseNodeIpPacket {
  return { id: PacketId.ResponseNodeIp, node };
}

/** Build a `ClientUpload` packet. */
export function createClientUpload(
  port: number,
  name: string,
  data: Uint8Array,
): ClientUploadPacket {
  return { id: PacketId.ClientUpload, port, name, data };
}

/** Build a `DataNodeSendData` packet. */
export function createDataNodeSendData(
  name: string,
  data: Uint8Array,
): DataNodeSendDataPacket {
  return { id: PacketId.DataNodeSendData, name, data };
}

/** Build a `ClientRequestAck` packet. */
export function createClientRequestAck(
  action: Action,
  port: number,
  name: string,
): ClientRequestAckPacket {
  return { id: PacketId.ClientRequestAck, action, port, name };
}

/** Build a `ClientUploadAck` packet: an empty payload. */
export function createClientUploadAck(): ClientUploadAckPacket {
  return { id: PacketId.ClientUploadAck };
}

/** Build a `Notify` packet. */
export function createNotify(role: Role, port: number): NotifyPacket {
  return { id: PacketId.Notify, role, port };
}

/** Build a `RequestSendReplica` packet. */
export function createRequestSendReplica(
  target: NodeAddress,
  name: string,
): RequestSendReplicaPacket {
  return { id: PacketId.RequestSendReplica, target, name };
}

/** Build a `SendReplica` packet. */
export function createSendReplica(
  name: string,
  data: Uint8Array,
): SendReplicaPacket {
  return { id: PacketId.SendReplica, name, data };
}

/** Build a `SendReplicaAck` packet. */
export function createSendReplicaAck(name: string): SendReplicaAckPacket {
  return { id: PacketId.SendReplicaAck, name };
}

/** Build a `GracefulShutdown` packet: an empty payload. */
export function createGracefulShutdown(): GracefulShutdownPacket {
  return { id: PacketId.GracefulShutdown };
}

/** Encode a role for the wire. Throws only on a role that has no code. */
export function roleToCode(role: Role): number {
  switch (role) {
    case "master":
      return RoleCode.Master;
    case "data":
      return RoleCode.Data;
    case "dns":
      return RoleCode.Dns;
    case "client":
      return RoleCode.Client;
  }
}

/** Encode an action for the wire. */
export function actionToCode(action: Action): number {
  return action === "read" ? ActionCode.Read : ActionCode.Write;
}

/** Decode an action byte; `null` for anything outside the table. */
export function actionFromCode(code: number): Action | null {
  switch (code) {
    case ActionCode.Read:
      return "read";
    case ActionCode.Write:
      return "write";
    default:
      return null;
  }
}

/** Decode a role byte; `null` for anything that is not a node role. */
export function roleFromCode(code: number): Role | null {
  switch (code) {
    case RoleCode.Master:
      return "master";
    case RoleCode.Data:
      return "data";
    case RoleCode.Dns:
      return "dns";
    case RoleCode.Client:
      return "client";
    default:
      return null;
  }
}
