/**
 * Frame encoding and decoding.
 *
 * Frame = `packetId (u8) + payloadSize (u32 BE) + payload`, header 5 bytes,
 * `payloadSize` counted in bytes only. Decoding is total: every malformed input
 * comes back as a `ProtocolError` value, never as a throw, so the node loop can
 * log it and keep listening.
 */

import {
  asciiToBytes,
  bytesToAscii,
  bytesToUtf8,
  ipv4ToBytes,
  readIpv4,
  readU8,
  readU16BE,
  readU32BE,
  utf8ToBytes,
  writeIpv4,
  writeU16BE,
  writeU32BE,
  writeU8,
} from "./bytes.js";
import { isValidFileName } from "./filename.js";
import type { NodeAddress } from "../types.js";
import {
  actionFromCode,
  actionToCode,
  createAskIp,
  createAskIpAck,
  createClientRequestAck,
  createClientUpload,
  createClientUploadAck,
  createDataNodeSendData,
  createHeartbeat,
  createHeartbeatAck,
  createNotify,
  createRequestFromClient,
  createRequestSendReplica,
  createResponseNodeIp,
  createSendReplica,
  createSendReplicaAck,
  PacketId,
  roleFromCode,
  roleToCode,
  type Action,
  type Packet,
} from "./packets.js";

/** Bytes before the payload: `packetId` + `payloadSize`. */
export const FRAME_HEADER_SIZE = 5;

/** `|`, the byte the name-and-data packets separate the filename from the data with. */
const SEPARATOR_CODE = 0x7c;

/** Minimal result type, so protocol failures stay values instead of throws. */
export type Result<T, E> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly error: E };

export type ProtocolErrorCode =
  /** Fewer than 5 bytes: not even a full header. */
  | "truncated_header"
  /** Declared payload size does not match the bytes actually received. */
  | "size_mismatch"
  /** Known packet id, but its payload length is one the packet forbids. */
  | "invalid_payload_size"
  /** `Notify` carried a role byte outside the role-code table. */
  | "unknown_role"
  /** `HeartbeatAck` payload is not an ASCII `a.b.c.d:port` node id. */
  | "invalid_node_id"
  /** `RequestFromClient` or `ClientRequestAck` action byte is not 0 or 1. */
  | "invalid_action"
  /** A file name the shared rule rejects: length, separator, control or UTF-8. */
  | "invalid_filename"
  /** A name-and-data packet has no `||` between its filename and its data. */
  | "missing_separator"
  /** Packet id this milestone does not handle (including `Default`, 0). */
  | "unknown_packet";

export interface ProtocolError {
  readonly code: ProtocolErrorCode;
  readonly message: string;
  /** Id read from the frame, when the header was intact. */
  readonly packetId?: number;
  /** Payload sizes the packet accepts, when the failure is about length. */
  readonly expectedPayloadSize?: number | readonly number[];
  readonly actualPayloadSize?: number;
  /** Offending byte, for `unknown_role` and `unknown_packet`. */
  readonly value?: number;
}

function ok<T>(value: T): Result<T, ProtocolError> {
  return { ok: true, value };
}

function fail(error: ProtocolError): Result<never, ProtocolError> {
  return { ok: false, error };
}

/**
 * Encode one packet into a complete frame.
 *
 * Throws `RangeError` only when a value cannot be put on the wire (port out of
 * `u16` range, malformed IPv4, a filename the rule rejects, an upload with no
 * data): that is a caller bug, not a decode failure.
 */
export function encode(packet: Packet): Uint8Array {
  const payload = encodePayload(packet);
  const frame = new Uint8Array(FRAME_HEADER_SIZE + payload.length);
  writeU8(frame, 0, packet.id);
  writeU32BE(frame, 1, payload.length);
  frame.set(payload, FRAME_HEADER_SIZE);
  return frame;
}

function encodePayload(packet: Packet): Uint8Array {
  switch (packet.id) {
    case PacketId.Heartbeat: {
      const payload = new Uint8Array(2);
      writeU16BE(payload, 0, packet.port);
      return payload;
    }
    case PacketId.HeartbeatAck: {
      // Both checks throw `RangeError` on a bad value: a caller bug.
      ipv4ToBytes(packet.node.ip);
      writeU16BE(new Uint8Array(2), 0, packet.node.port);
      return asciiToBytes(`${packet.node.ip}:${packet.node.port}`);
    }
    case PacketId.AskIp: {
      const payload = new Uint8Array(2);
      writeU16BE(payload, 0, packet.port);
      return payload;
    }
    case PacketId.AskIpAck: {
      if (packet.master === null) {
        return new Uint8Array(0);
      }
      const payload = new Uint8Array(6);
      writeIpv4(payload, 0, packet.master.ip);
      writeU16BE(payload, 4, packet.master.port);
      return payload;
    }
    case PacketId.RequestFromClient: {
      return encodeActionPortName(packet.action, packet.port, packet.name);
    }
    case PacketId.ResponseNodeIp: {
      if (packet.node === null) {
        return new Uint8Array(0);
      }
      const payload = new Uint8Array(6);
      writeIpv4(payload, 0, packet.node.ip);
      writeU16BE(payload, 4, packet.node.port);
      return payload;
    }
    case PacketId.ClientUpload: {
      if (packet.data.length === 0) {
        throw new RangeError("ClientUpload needs at least one byte of data");
      }
      const name = encodeName(packet.name);
      const payload = new Uint8Array(4 + name.length + packet.data.length);
      writeU16BE(payload, 0, packet.port);
      payload.set(name, 2);
      payload[2 + name.length] = SEPARATOR_CODE;
      payload[3 + name.length] = SEPARATOR_CODE;
      payload.set(packet.data, 4 + name.length);
      return payload;
    }
    case PacketId.DataNodeSendData: {
      if (packet.data.length === 0) {
        throw new RangeError("DataNodeSendData needs at least one byte of data");
      }
      const name = encodeName(packet.name);
      const payload = new Uint8Array(2 + name.length + packet.data.length);
      payload.set(name, 0);
      payload[name.length] = SEPARATOR_CODE;
      payload[name.length + 1] = SEPARATOR_CODE;
      payload.set(packet.data, 2 + name.length);
      return payload;
    }
    case PacketId.ClientRequestAck: {
      return encodeActionPortName(packet.action, packet.port, packet.name);
    }
    case PacketId.Notify: {
      const payload = new Uint8Array(3);
      writeU8(payload, 0, roleToCode(packet.role));
      writeU16BE(payload, 1, packet.port);
      return payload;
    }
    case PacketId.ClientUploadAck: {
      return new Uint8Array(0);
    }
    case PacketId.RequestSendReplica: {
      const name = encodeName(packet.name);
      const payload = new Uint8Array(6 + name.length);
      writeIpv4(payload, 0, packet.target.ip);
      writeU16BE(payload, 4, packet.target.port);
      payload.set(name, 6);
      return payload;
    }
    case PacketId.SendReplica: {
      if (packet.data.length === 0) {
        throw new RangeError("SendReplica needs at least one byte of data");
      }
      const name = encodeName(packet.name);
      const payload = new Uint8Array(2 + name.length + packet.data.length);
      payload.set(name, 0);
      payload[name.length] = SEPARATOR_CODE;
      payload[name.length + 1] = SEPARATOR_CODE;
      payload.set(packet.data, 2 + name.length);
      return payload;
    }
    case PacketId.SendReplicaAck: {
      return encodeName(packet.name);
    }
  }
}

/** Validate a name and encode it; throws only on a caller bug. */
function encodeName(name: string): Uint8Array {
  if (!isValidFileName(name)) {
    throw new RangeError(`Invalid file name: ${JSON.stringify(name)}`);
  }
  return utf8ToBytes(name);
}

/** `action` + `port` + `name`, the payload `RequestFromClient` and `ClientRequestAck` share. */
function encodeActionPortName(
  action: Action,
  port: number,
  name: string,
): Uint8Array {
  const nameBytes = encodeName(name);
  const payload = new Uint8Array(3 + nameBytes.length);
  writeU8(payload, 0, actionToCode(action));
  writeU16BE(payload, 1, port);
  payload.set(nameBytes, 3);
  return payload;
}

/**
 * Decode one complete frame.
 *
 * The frame must hold exactly the declared payload: the Rust parser rejects
 * both short and trailing bytes, and so does this one.
 */
export function decode(frame: Uint8Array): Result<Packet, ProtocolError> {
  if (frame.length < FRAME_HEADER_SIZE) {
    return fail({
      code: "truncated_header",
      message: `Frame needs a ${FRAME_HEADER_SIZE}-byte header, got ${frame.length}`,
      actualPayloadSize: Math.max(frame.length - FRAME_HEADER_SIZE, 0),
    });
  }

  const packetId = frame[0] as number;
  const payloadSize = readU32BE(frame, 1);
  const actualPayloadSize = frame.length - FRAME_HEADER_SIZE;
  if (payloadSize !== actualPayloadSize) {
    return fail({
      code: "size_mismatch",
      message: `Frame declares ${payloadSize} payload bytes but carries ${actualPayloadSize}`,
      packetId,
      expectedPayloadSize: payloadSize,
      actualPayloadSize,
    });
  }

  switch (packetId) {
    case PacketId.Heartbeat: {
      if (payloadSize !== 2) {
        return wrongSize(packetId, "Heartbeat", [2], payloadSize);
      }
      return ok(createHeartbeat(readU16BE(frame, FRAME_HEADER_SIZE)));
    }

    case PacketId.HeartbeatAck: {
      const text = bytesToAscii(frame, FRAME_HEADER_SIZE, payloadSize);
      const node = text === null ? null : parseNodeId(text);
      if (node === null) {
        return fail({
          code: "invalid_node_id",
          message: "HeartbeatAck payload is not an ASCII a.b.c.d:port node id",
          packetId,
          actualPayloadSize: payloadSize,
        });
      }
      return ok(createHeartbeatAck(node));
    }

    case PacketId.AskIp: {
      if (payloadSize !== 2) {
        return wrongSize(packetId, "AskIp", [2], payloadSize);
      }
      return ok(createAskIp(readU16BE(frame, FRAME_HEADER_SIZE)));
    }

    case PacketId.AskIpAck: {
      if (payloadSize === 0) {
        return ok(createAskIpAck(null));
      }
      if (payloadSize !== 6) {
        return wrongSize(packetId, "AskIpAck", [0, 6], payloadSize);
      }
      return ok(
        createAskIpAck({
          ip: readIpv4(frame, FRAME_HEADER_SIZE),
          port: readU16BE(frame, FRAME_HEADER_SIZE + 4),
        }),
      );
    }

    case PacketId.RequestFromClient: {
      const fields = decodeActionPortName(packetId, "RequestFromClient", frame, payloadSize);
      if (!fields.ok) {
        return fields;
      }
      return ok(
        createRequestFromClient(fields.value.action, fields.value.port, fields.value.name),
      );
    }

    case PacketId.ResponseNodeIp: {
      if (payloadSize === 0) {
        return ok(createResponseNodeIp(null));
      }
      if (payloadSize !== 6) {
        return wrongSize(packetId, "ResponseNodeIp", [0, 6], payloadSize);
      }
      return ok(
        createResponseNodeIp({
          ip: readIpv4(frame, FRAME_HEADER_SIZE),
          port: readU16BE(frame, FRAME_HEADER_SIZE + 4),
        }),
      );
    }

    case PacketId.ClientUpload: {
      return decodeClientUpload(packetId, frame, payloadSize);
    }

    case PacketId.DataNodeSendData: {
      return decodeDataNodeSendData(packetId, frame, payloadSize);
    }

    case PacketId.RequestSendReplica: {
      if (payloadSize < 7) {
        return tooShort("RequestSendReplica", packetId, 7, payloadSize);
      }
      const name = decodeName(frame, FRAME_HEADER_SIZE + 6, payloadSize - 6);
      if (name === null) {
        return invalidFilename("RequestSendReplica", packetId, payloadSize);
      }
      return ok(
        createRequestSendReplica(
          {
            ip: readIpv4(frame, FRAME_HEADER_SIZE),
            port: readU16BE(frame, FRAME_HEADER_SIZE + 4),
          },
          name,
        ),
      );
    }

    case PacketId.SendReplica: {
      return decodeSendReplica(packetId, frame, payloadSize);
    }

    case PacketId.SendReplicaAck: {
      if (payloadSize === 0) {
        return tooShort("SendReplicaAck", packetId, 1, payloadSize);
      }
      const name = decodeName(frame, FRAME_HEADER_SIZE, payloadSize);
      if (name === null) {
        return invalidFilename("SendReplicaAck", packetId, payloadSize);
      }
      return ok(createSendReplicaAck(name));
    }

    case PacketId.ClientRequestAck: {
      const fields = decodeActionPortName(packetId, "ClientRequestAck", frame, payloadSize);
      if (!fields.ok) {
        return fields;
      }
      return ok(
        createClientRequestAck(fields.value.action, fields.value.port, fields.value.name),
      );
    }

    case PacketId.ClientUploadAck: {
      if (payloadSize !== 0) {
        return wrongSize(packetId, "ClientUploadAck", [0], payloadSize);
      }
      return ok(createClientUploadAck());
    }

    case PacketId.Notify: {
      if (payloadSize !== 3) {
        return wrongSize(packetId, "Notify", [3], payloadSize);
      }
      const roleByte = frame[FRAME_HEADER_SIZE] as number;
      const role = roleFromCode(roleByte);
      if (role === null) {
        return fail({
          code: "unknown_role",
          message: `Notify carries unknown role byte ${roleByte}`,
          packetId,
          actualPayloadSize: payloadSize,
          value: roleByte,
        });
      }
      return ok(createNotify(role, readU16BE(frame, FRAME_HEADER_SIZE + 1)));
    }

    default:
      return fail({
        code: "unknown_packet",
        message: `Unknown packet id ${packetId}`,
        packetId,
        actualPayloadSize: payloadSize,
        value: packetId,
      });
  }
}

interface ActionPortName {
  readonly action: Action;
  readonly port: number;
  readonly name: string;
}

/**
 * Decode `action (u8) + port (u16 BE) + name (rest of payload)`.
 *
 * Rust sliced `RequestFromClient`'s name as `payload[3..payload_size - 1]` and
 * dropped its last byte; here both packets read the name to the end.
 */
function decodeActionPortName(
  packetId: number,
  packetName: string,
  frame: Uint8Array,
  payloadSize: number,
): Result<ActionPortName, ProtocolError> {
  if (payloadSize < 4) {
    return tooShort(packetName, packetId, 4, payloadSize);
  }
  const actionByte = readU8(frame, FRAME_HEADER_SIZE);
  const action = actionFromCode(actionByte);
  if (action === null) {
    return fail({
      code: "invalid_action",
      message: `${packetName} carries unknown action byte ${actionByte}`,
      packetId,
      actualPayloadSize: payloadSize,
      value: actionByte,
    });
  }
  const name = decodeName(frame, FRAME_HEADER_SIZE + 3, payloadSize - 3);
  if (name === null) {
    return invalidFilename(packetName, packetId, payloadSize);
  }
  return ok({
    action,
    port: readU16BE(frame, FRAME_HEADER_SIZE + 1),
    name,
  });
}

/**
 * Decode `port (u16 BE) + name + '||' + data`.
 *
 * The separator scan starts after the port. Rust scans from byte 0, so a
 * client listening on port `0x7C7C` (31868) makes its receiver panic.
 */
function decodeClientUpload(
  packetId: number,
  frame: Uint8Array,
  payloadSize: number,
): Result<Packet, ProtocolError> {
  if (payloadSize < 2) {
    return tooShort("ClientUpload", packetId, 2, payloadSize);
  }
  const fields = decodeSeparatedPayload(
    "ClientUpload",
    packetId,
    frame,
    payloadSize,
    2,
  );
  if (!fields.ok) {
    return fields;
  }
  return ok(
    createClientUpload(
      readU16BE(frame, FRAME_HEADER_SIZE),
      fields.value.name,
      fields.value.data,
    ),
  );
}

/** Decode `name + '||' + data`, with the same rules as `ClientUpload`. */
function decodeDataNodeSendData(
  packetId: number,
  frame: Uint8Array,
  payloadSize: number,
): Result<Packet, ProtocolError> {
  const fields = decodeSeparatedPayload(
    "DataNodeSendData",
    packetId,
    frame,
    payloadSize,
    0,
  );
  if (!fields.ok) {
    return fields;
  }
  return ok(createDataNodeSendData(fields.value.name, fields.value.data));
}

/** Decode `name + '||' + data`, with the same rules as `ClientUpload`. */
function decodeSendReplica(
  packetId: number,
  frame: Uint8Array,
  payloadSize: number,
): Result<Packet, ProtocolError> {
  const fields = decodeSeparatedPayload(
    "SendReplica",
    packetId,
    frame,
    payloadSize,
    0,
  );
  if (!fields.ok) {
    return fields;
  }
  return ok(createSendReplica(fields.value.name, fields.value.data));
}

interface SeparatedPayload {
  readonly name: string;
  readonly data: Uint8Array;
}

/**
 * Decode `prefix + name + '||' + data`, scanning for the first `||` at or
 * after `nameStart`. Data is a view into the frame, not a copy.
 */
function decodeSeparatedPayload(
  packetName: string,
  packetId: number,
  frame: Uint8Array,
  payloadSize: number,
  nameStart: number,
): Result<SeparatedPayload, ProtocolError> {
  let separator = -1;
  for (let index = nameStart; index + 1 < payloadSize; index += 1) {
    if (
      readU8(frame, FRAME_HEADER_SIZE + index) === SEPARATOR_CODE &&
      readU8(frame, FRAME_HEADER_SIZE + index + 1) === SEPARATOR_CODE
    ) {
      separator = index;
      break;
    }
  }
  if (separator < 0) {
    return fail({
      code: "missing_separator",
      message: `${packetName} has no '||' between its filename and its data`,
      packetId,
      actualPayloadSize: payloadSize,
    });
  }

  const data = frame.subarray(FRAME_HEADER_SIZE + separator + 2);
  if (data.length === 0) {
    return fail({
      code: "invalid_payload_size",
      message: `${packetName} carries no bytes after its name separator`,
      packetId,
      actualPayloadSize: payloadSize,
    });
  }

  const name = decodeName(
    frame,
    FRAME_HEADER_SIZE + nameStart,
    separator - nameStart,
  );
  if (name === null) {
    return invalidFilename(packetName, packetId, payloadSize);
  }
  return ok({ name, data });
}

/** Strict UTF-8 plus the shared rule; `null` on a name that may not travel. */
function decodeName(
  frame: Uint8Array,
  offset: number,
  length: number,
): string | null {
  const name = bytesToUtf8(frame, offset, length);
  return name !== null && isValidFileName(name) ? name : null;
}

function tooShort(
  packetName: string,
  packetId: number,
  minimum: number,
  actualPayloadSize: number,
): Result<never, ProtocolError> {
  return fail({
    code: "invalid_payload_size",
    message: `${packetName} payload needs at least ${minimum} bytes, got ${actualPayloadSize}`,
    packetId,
    actualPayloadSize,
  });
}

function invalidFilename(
  packetName: string,
  packetId: number,
  actualPayloadSize: number,
): Result<never, ProtocolError> {
  return fail({
    code: "invalid_filename",
    message: `${packetName} carries a file name the rule rejects`,
    packetId,
    actualPayloadSize,
  });
}

/**
 * Parse `a.b.c.d:port`: four octets of 1 to 3 digits (each at most 255), a
 * colon, then a decimal port of 1 to 5 digits (at most 65535). `null` on
 * anything else; never throws, unlike `ipv4ToBytes`.
 */
function parseNodeId(text: string): NodeAddress | null {
  const match = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3}):(\d{1,5})$/.exec(text);
  if (match === null) {
    return null;
  }
  for (const octet of match.slice(1, 5)) {
    if (Number(octet) > 255) {
      return null;
    }
  }
  const port = Number(match[5]);
  if (port > 65535) {
    return null;
  }
  return { ip: match.slice(1, 5).join("."), port };
}

function wrongSize(
  packetId: number,
  name: string,
  expectedPayloadSize: readonly number[],
  actualPayloadSize: number,
): Result<never, ProtocolError> {
  const expected =
    expectedPayloadSize.length === 1
      ? `${expectedPayloadSize[0]}`
      : expectedPayloadSize.join(" or ");
  return fail({
    code: "invalid_payload_size",
    message: `${name} payload must be ${expected} bytes, got ${actualPayloadSize}`,
    packetId,
    expectedPayloadSize,
    actualPayloadSize,
  });
}
