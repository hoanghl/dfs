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
  ipv4ToBytes,
  readIpv4,
  readU16BE,
  readU32BE,
  writeIpv4,
  writeU16BE,
  writeU32BE,
  writeU8,
} from "./bytes.js";
import type { NodeAddress } from "../types.js";
import {
  createAskIp,
  createAskIpAck,
  createHeartbeat,
  createHeartbeatAck,
  createNotify,
  PacketId,
  roleFromCode,
  roleToCode,
  type Packet,
} from "./packets.js";

/** Bytes before the payload: `packetId` + `payloadSize`. */
export const FRAME_HEADER_SIZE = 5;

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
 * `u16` range, malformed IPv4): that is a caller bug, not a decode failure.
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
    case PacketId.Notify: {
      const payload = new Uint8Array(3);
      writeU8(payload, 0, roleToCode(packet.role));
      writeU16BE(payload, 1, packet.port);
      return payload;
    }
  }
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
