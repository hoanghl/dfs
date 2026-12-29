import { describe, expect, test } from "bun:test";

import {
  decode,
  encode,
  FRAME_HEADER_SIZE,
  type ProtocolError,
  type ProtocolErrorCode,
  type Result,
} from "../src/protocol/codec.ts";
import {
  createAskIp,
  createAskIpAck,
  createClientRequestAck,
  createClientUpload,
  createClientUploadAck,
  createDataNodeSendData,
  createGracefulShutdown,
  createHeartbeat,
  createHeartbeatAck,
  createNotify,
  createRequestFromClient,
  createRequestSendReplica,
  createResponseNodeIp,
  createSendReplica,
  createSendReplicaAck,
  PacketId,
  type Packet,
} from "../src/protocol/packets.ts";
import { bytesToUtf8, utf8ToBytes, writeU32BE } from "../src/protocol/bytes.ts";
import { isValidFileName } from "../src/protocol/filename.ts";
import type { NodeAddress } from "../src/types.ts";

/** Golden bytes below are captured from the Rust `Packet::to_bytes`. */

function toHex(bytes: Uint8Array): string {
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0"))
    .join(" ")
    .toUpperCase();
}

function fromHex(hex: string): Uint8Array {
  return Uint8Array.from(hex.trim().split(/\s+/), (byte) =>
    Number.parseInt(byte, 16),
  );
}

function frameOf(packetId: number, payload: readonly number[]): Uint8Array {
  const frame = new Uint8Array(FRAME_HEADER_SIZE + payload.length);
  frame[0] = packetId;
  writeU32BE(frame, 1, payload.length);
  frame.set(payload, FRAME_HEADER_SIZE);
  return frame;
}

function expectOk(result: Result<Packet, ProtocolError>): Packet {
  if (!result.ok) {
    throw new Error(
      `expected a decoded packet, got ${result.error.code}: ${result.error.message}`,
    );
  }
  return result.value;
}

function expectError(
  frame: Uint8Array,
  code: ProtocolErrorCode,
): ProtocolError {
  const result = decode(frame);
  if (result.ok) {
    throw new Error(`expected ${code}, got packet ${JSON.stringify(result.value)}`);
  }
  expect(result.error.code).toBe(code);
  return result.error;
}

/** Encode must match the golden bytes; decode must return the same packet. */
function expectGolden(packet: Packet, hex: string): void {
  const bytes = fromHex(hex);
  expect(toHex(encode(packet))).toBe(hex);
  expect(decode(bytes)).toEqual({ ok: true, value: packet });
  expect(toHex(encode(expectOk(decode(bytes))))).toBe(hex);
}

describe("C1 AskIp golden bytes", () => {
  test("port 9000", () => {
    expectGolden(createAskIp(9000), "06 00 00 00 02 23 28");
  });

  test("port 1 proves big-endian order", () => {
    expectGolden(createAskIp(1), "06 00 00 00 02 00 01");
  });
});

describe("C2 AskIpAck golden bytes", () => {
  test("master unknown, empty payload", () => {
    expectGolden(createAskIpAck(null), "07 00 00 00 00");
  });

  test("master 192.168.0.10:7888", () => {
    expectGolden(
      createAskIpAck({ ip: "192.168.0.10", port: 7888 }),
      "07 00 00 00 06 C0 A8 00 0A 1E D0",
    );
  });
});

describe("C3 Notify golden bytes", () => {
  test("master on 7888", () => {
    expectGolden(createNotify("master", 7888), "0F 00 00 00 03 01 1E D0");
  });

  test("data on 9000", () => {
    expectGolden(createNotify("data", 9000), "0F 00 00 00 03 02 23 28");
  });
});

describe("C10 Heartbeat golden bytes", () => {
  test("port 7888", () => {
    expectGolden(createHeartbeat(7888), "01 00 00 00 02 1E D0");
  });

  test("port 1 proves big-endian order", () => {
    expectGolden(createHeartbeat(1), "01 00 00 00 02 00 01");
  });
});

describe("C11 HeartbeatAck golden bytes", () => {
  test("node 192.168.0.10:9000, ASCII node id", () => {
    expectGolden(
      createHeartbeatAck({ ip: "192.168.0.10", port: 9000 }),
      "02 00 00 00 11 31 39 32 2E 31 36 38 2E 30 2E 31 30 3A 39 30 30 30",
    );
  });
});

describe("C12 Heartbeat and HeartbeatAck round trip", () => {
  test("extreme ports and IPs", () => {
    for (const port of [1, 65535]) {
      expect(expectOk(decode(encode(createHeartbeat(port))))).toEqual(
        createHeartbeat(port),
      );
      for (const ip of ["0.0.0.0", "255.255.255.255"]) {
        const ack = createHeartbeatAck({ ip, port });
        expect(expectOk(decode(encode(ack)))).toEqual(ack);
      }
    }
  });

  test("encoding a malformed node is a caller bug and throws", () => {
    expect(() => encode(createHeartbeatAck({ ip: "10.0.0", port: 1 }))).toThrow(
      RangeError,
    );
    expect(() =>
      encode(createHeartbeatAck({ ip: "10.0.0.5", port: 65536 })),
    ).toThrow(RangeError);
  });
});

describe("C13 Heartbeat payload size", () => {
  test("anything but 2 bytes is rejected", () => {
    for (const size of [0, 1, 3]) {
      const error = expectError(
        frameOf(PacketId.Heartbeat, new Array<number>(size).fill(0)),
        "invalid_payload_size",
      );
      expect(error.packetId).toBe(PacketId.Heartbeat);
      expect(error.expectedPayloadSize).toEqual([2]);
      expect(error.actualPayloadSize).toBe(size);
    }
  });
});

describe("C14 HeartbeatAck bad node id", () => {
  const ascii = (text: string): number[] =>
    Array.from(text, (char) => char.charCodeAt(0));

  const bad: [string, number[]][] = [
    ["empty (Rust non-IPv4 node)", []],
    ["no colon", ascii("10.0.0.5")],
    ["no port", ascii("10.0.0.5:")],
    ["three octets", ascii("10.0.0:7001")],
    ["octet above 255", ascii("256.0.0.1:7001")],
    ["port above 65535", ascii("10.0.0.5:65536")],
    ["trailing character", ascii("10.0.0.5:7001x")],
    ["non-ASCII byte", [...ascii("10.0.0.5:700"), 0xc3]],
    ["control character", [...ascii("10.0.0.5:700"), 0x00]],
  ];

  test("rejected as a value, never a throw", () => {
    for (const [name, payload] of bad) {
      const error = expectError(
        frameOf(PacketId.HeartbeatAck, payload),
        "invalid_node_id",
      );
      expect([name, error.packetId]).toEqual([name, PacketId.HeartbeatAck]);
      expect(error.actualPayloadSize).toBe(payload.length);
    }
  });
});

describe("C4 encode/decode fidelity", () => {
  const packets: Packet[] = [
    createAskIp(1),
    createAskIp(65535),
    createAskIp(0),
    createAskIpAck(null),
    createAskIpAck({ ip: "0.0.0.0", port: 1 }),
    createAskIpAck({ ip: "255.255.255.255", port: 65535 }),
    createAskIpAck({ ip: "10.20.30.40", port: 8080 }),
    createNotify("data", 1),
    createNotify("master", 65535),
    createNotify("dns", 0),
    createNotify("client", 4242),
  ];

  test("bytes in, bytes out", () => {
    for (const packet of packets) {
      const bytes = encode(packet);
      expect(decode(bytes)).toEqual({ ok: true, value: packet });
      expect(encode(expectOk(decode(bytes)))).toEqual(bytes);
    }
  });

  test("decoding does not mutate the frame", () => {
    const bytes = encode(createNotify("data", 9000));
    const before = Uint8Array.from(bytes);
    decode(bytes);
    expect(bytes).toEqual(before);
  });
});

describe("C5 truncated header", () => {
  test("fewer than five bytes", () => {
    for (let length = 0; length < FRAME_HEADER_SIZE; length += 1) {
      expectError(new Uint8Array(length), "truncated_header");
    }
  });

  test("partial header still reports truncation, not size", () => {
    const error = expectError(fromHex("06 00 00 00"), "truncated_header");
    expect(error.actualPayloadSize).toBe(0);
  });
});

describe("C6 payload size mismatch", () => {
  test("announced size exceeds the bytes received", () => {
    expectError(fromHex("06 00 00 00 02 23"), "size_mismatch");
  });

  test("trailing bytes after the payload", () => {
    expectError(fromHex("06 00 00 00 02 23 28 00"), "size_mismatch");
  });

  test("larger announced size", () => {
    expectError(fromHex("06 00 01 00 00"), "size_mismatch");
  });
});

describe("C7 per-packet payload size", () => {
  const cases: { id: number; sizes: number[] }[] = [
    { id: PacketId.AskIp, sizes: [0, 1, 3] },
    { id: PacketId.AskIpAck, sizes: [1, 5, 7] },
    { id: PacketId.Notify, sizes: [2, 4] },
  ];

  test("wrong payload size is rejected per packet", () => {
    for (const { id, sizes } of cases) {
      for (const size of sizes) {
        const error = expectError(
          frameOf(id, new Array<number>(size).fill(0)),
          "invalid_payload_size",
        );
        expect(error.packetId).toBe(id);
        expect(error.actualPayloadSize).toBe(size);
      }
    }
  });
});

describe("C8 unknown role byte", () => {
  test("Notify with a role outside the table", () => {
    for (const roleByte of [0, 5, 255]) {
      const error = expectError(
        frameOf(PacketId.Notify, [roleByte, 0x1e, 0xd0]),
        "unknown_role",
      );
      expect(error.value).toBe(roleByte);
    }
  });
});

describe("C9 unknown packet id", () => {
  test("ids this milestone does not handle", () => {
    for (const packetId of [0, 13, 14, 18, 255]) {
      const error = expectError(
        frameOf(packetId, []),
        "unknown_packet",
      );
      expect(error.packetId).toBe(packetId);
    }
  });
});

describe("C15 ids 1 and 2 are known", () => {
  test("an empty Heartbeat is a size error, not an unknown packet", () => {
    expectError(frameOf(PacketId.Heartbeat, []), "invalid_payload_size");
    expectError(frameOf(PacketId.HeartbeatAck, []), "invalid_node_id");
  });
});

describe("address value objects", () => {
  test("AskIpAck keeps the port and IP verbatim", () => {
    const master: NodeAddress = { ip: "172.16.254.3", port: 65534 };
    expect(expectOk(decode(encode(createAskIpAck(master))))).toEqual({
      id: PacketId.AskIpAck,
      master,
    });
  });
});

/** ASCII bytes of a fixture filename; only used where the fixture is ASCII. */
const asciiBytes = (text: string): number[] =>
  Array.from(text, (char) => char.charCodeAt(0));

describe("C16 RequestFromClient golden bytes", () => {
  test("write and read, port 7900, a.txt", () => {
    expectGolden(
      createRequestFromClient("write", 7900, "a.txt"),
      "08 00 00 00 08 01 1E DC 61 2E 74 78 74",
    );
    expectGolden(
      createRequestFromClient("read", 7900, "a.txt"),
      "08 00 00 00 08 00 1E DC 61 2E 74 78 74",
    );
  });
});

describe("C17 the last filename byte survives", () => {
  test("C16's bytes decode to a.txt, where Rust returns a.tx", () => {
    // Rust reads `payload[3..payload_size - 1]`, dropping the final byte.
    expect(
      expectOk(decode(fromHex("08 00 00 00 08 01 1E DC 61 2E 74 78 74"))),
    ).toEqual(createRequestFromClient("write", 7900, "a.txt"));
  });
});

describe("C18 ResponseNodeIp", () => {
  test("golden bytes for 192.168.0.10:7001; empty payload for null", () => {
    expectGolden(
      createResponseNodeIp({ ip: "192.168.0.10", port: 7001 }),
      "09 00 00 00 06 C0 A8 00 0A 1B 59",
    );
    expectGolden(createResponseNodeIp(null), "09 00 00 00 00");
  });

  test("other sizes are invalid_payload_size", () => {
    for (const size of [2, 5, 7]) {
      const error = expectError(
        frameOf(PacketId.ResponseNodeIp, new Array<number>(size).fill(0)),
        "invalid_payload_size",
      );
      expect(error.expectedPayloadSize).toEqual([0, 6]);
    }
  });
});

describe("C19 ClientUpload", () => {
  test("golden bytes for port 7900, a.txt, hi", () => {
    expectGolden(
      createClientUpload(7900, "a.txt", Uint8Array.from(asciiBytes("hi"))),
      "0A 00 00 00 0B 1E DC 61 2E 74 78 74 7C 7C 68 69",
    );
  });

  test("data with || and port 0x7C7C round-trip", () => {
    const packets = [
      createClientUpload(7900, "a.txt", Uint8Array.from(asciiBytes("a||b"))),
      createClientUpload(0x7c7c, "a.txt", Uint8Array.from(asciiBytes("hi"))),
    ];
    for (const packet of packets) {
      expect(expectOk(decode(encode(packet)))).toEqual(packet);
    }
  });

  test("a missing separator and empty data are errors", () => {
    expectError(
      frameOf(PacketId.ClientUpload, [0x1e, 0xdc, ...asciiBytes("a.txt")]),
      "missing_separator",
    );
    expectError(
      frameOf(PacketId.ClientUpload, [
        0x1e,
        0xdc,
        ...asciiBytes("a.txt"),
        0x7c,
        0x7c,
      ]),
      "invalid_payload_size",
    );
  });

  test("data is a view into the frame, not a copy", () => {
    const frame = fromHex("0A 00 00 00 0B 1E DC 61 2E 74 78 74 7C 7C 68 69");
    const packet = expectOk(decode(frame));
    if (packet.id !== PacketId.ClientUpload) {
      throw new Error(`expected a ClientUpload, got id ${packet.id}`);
    }
    expect(packet.data.buffer).toBe(frame.buffer);
    expect(packet.data.byteOffset).toBeGreaterThan(0);
  });
});

describe("C20 ClientRequestAck golden bytes", () => {
  test("write, port 7001, a.txt", () => {
    expectGolden(
      createClientRequestAck("write", 7001, "a.txt"),
      "0C 00 00 00 08 01 1B 59 61 2E 74 78 74",
    );
  });
});

describe("C21 ClientUploadAck", () => {
  test("golden bytes are empty; any payload is invalid_payload_size", () => {
    expectGolden(createClientUploadAck(), "10 00 00 00 00");
    const error = expectError(
      frameOf(PacketId.ClientUploadAck, [0]),
      "invalid_payload_size",
    );
    expect(error.expectedPayloadSize).toEqual([0]);
  });
});

describe("C22 bad action and short payloads", () => {
  test("an action byte other than 0 or 1 is invalid_action", () => {
    for (const actionByte of [2, 255]) {
      const error = expectError(
        frameOf(PacketId.RequestFromClient, [actionByte, 0x1e, 0xdc, 0x61]),
        "invalid_action",
      );
      expect(error.value).toBe(actionByte);
      expect(error.packetId).toBe(PacketId.RequestFromClient);
    }
  });

  test("shorter than action + port + one name byte", () => {
    for (const packetId of [
      PacketId.RequestFromClient,
      PacketId.ClientRequestAck,
    ]) {
      for (const size of [0, 1, 2, 3]) {
        const error = expectError(
          frameOf(packetId, new Array<number>(size).fill(0)),
          "invalid_payload_size",
        );
        expect(error.packetId).toBe(packetId);
        expect(error.actualPayloadSize).toBe(size);
      }
    }
  });
});

describe("C23 filename rule", () => {
  test("the shared rule rejects bad names and accepts good ones", () => {
    const bad = [
      "",
      "a/b",
      "..",
      ".",
      "a|b",
      "a\\b",
      "\u0001",
      "a\u007fb",
      "\ud800",
      "a".repeat(256),
    ];
    for (const name of bad) {
      expect([name, isValidFileName(name)]).toEqual([name, false]);
    }
    for (const name of ["é.txt", "日本", "a".repeat(255)]) {
      expect([name, isValidFileName(name)]).toEqual([name, true]);
    }
  });

  test("a decoded name that breaks the rule is invalid_filename", () => {
    const invalid = [
      [0x01, 0x1e, 0xdc, 0xc3, 0x28],
      [0x01, 0x1e, 0xdc, ...new Array<number>(256).fill(0x61)],
    ];
    for (const payload of invalid) {
      expectError(
        frameOf(PacketId.RequestFromClient, payload),
        "invalid_filename",
      );
    }
  });

  test("encoding a bad name or an empty upload throws", () => {
    expect(() => encode(createRequestFromClient("write", 7900, "a/b"))).toThrow(
      RangeError,
    );
    expect(() =>
      encode(createClientUpload(7900, "a.txt", new Uint8Array(0))),
    ).toThrow(RangeError);
  });
});

describe("C24 UTF-8 helpers", () => {
  test("round-trip 2, 3 and 4-byte characters", () => {
    for (const text of ["é", "日本", "😀"]) {
      const bytes = utf8ToBytes(text);
      expect(bytesToUtf8(bytes, 0, bytes.length)).toBe(text);
    }
  });

  test("strict decode rejects malformed sequences as a value", () => {
    const malformed = [
      [0x80],
      [0xc0, 0xaf],
      [0xe0, 0x80, 0x80],
      [0xed, 0xa0, 0x80],
      [0xf4, 0x90, 0x80, 0x80],
      [0xe6, 0x97],
      [0xc3, 0x28],
    ];
    for (const bytes of malformed) {
      const array = Uint8Array.from(bytes);
      expect(bytesToUtf8(array, 0, array.length)).toBeNull();
    }
  });

  test("encoding an unpaired surrogate throws", () => {
    expect(() => utf8ToBytes("\ud800")).toThrow(RangeError);
    expect(() => utf8ToBytes("\udc00")).toThrow(RangeError);
  });
});

describe("C25 RequestSendReplica golden bytes", () => {
  test("target 192.168.0.10:7001, a.txt", () => {
    expectGolden(
      createRequestSendReplica({ ip: "192.168.0.10", port: 7001 }, "a.txt"),
      "03 00 00 00 0B C0 A8 00 0A 1B 59 61 2E 74 78 74",
    );
  });
});

describe("C26 RequestSendReplica short payloads", () => {
  test("shorter than IP + port + one name byte", () => {
    for (const size of [0, 5, 6]) {
      const error = expectError(
        frameOf(PacketId.RequestSendReplica, new Array<number>(size).fill(0)),
        "invalid_payload_size",
      );
      expect(error.packetId).toBe(PacketId.RequestSendReplica);
      expect(error.actualPayloadSize).toBe(size);
    }
  });
});

describe("C27 SendReplica", () => {
  test("golden bytes for a.txt, hi", () => {
    expectGolden(
      createSendReplica("a.txt", Uint8Array.from(asciiBytes("hi"))),
      "04 00 00 00 09 61 2E 74 78 74 7C 7C 68 69",
    );
  });

  test("data containing || round-trips, as a view into the frame", () => {
    const packet = createSendReplica(
      "a.txt",
      Uint8Array.from(asciiBytes("a||b||c")),
    );
    expect(expectOk(decode(encode(packet)))).toEqual(packet);

    const frame = encode(packet);
    const decoded = expectOk(decode(frame));
    if (decoded.id !== PacketId.SendReplica) {
      throw new Error(`expected a SendReplica, got id ${decoded.id}`);
    }
    expect(decoded.data.buffer).toBe(frame.buffer);
    expect(decoded.data.byteOffset).toBeGreaterThan(0);
  });

  test("missing separator, no data and a lone trailing | are errors", () => {
    expectError(
      frameOf(PacketId.SendReplica, asciiBytes("a.txt")),
      "missing_separator",
    );
    expectError(
      frameOf(PacketId.SendReplica, [...asciiBytes("a.txt"), 0x7c, 0x7c]),
      "invalid_payload_size",
    );
    expectError(
      frameOf(PacketId.SendReplica, [...asciiBytes("a.txt"), 0x7c]),
      "missing_separator",
    );
    expect(() =>
      encode(createSendReplica("a.txt", new Uint8Array(0))),
    ).toThrow(RangeError);
  });
});

describe("C28 SendReplicaAck", () => {
  test("golden bytes for a.txt; an empty payload is invalid_payload_size", () => {
    expectGolden(
      createSendReplicaAck("a.txt"),
      "05 00 00 00 05 61 2E 74 78 74",
    );
    expectError(frameOf(PacketId.SendReplicaAck, []), "invalid_payload_size");
  });
});

describe("C29 bad names in the replication packets", () => {
  const badNames: [string, number[]][] = [
    ["slash", asciiBytes("a/b")],
    ["dot dot", asciiBytes("..")],
    ["pipe", asciiBytes("a|b")],
    ["invalid UTF-8", [0xc3, 0x28]],
    ["256 bytes", new Array<number>(256).fill(0x61)],
  ];

  test("all three reject them as invalid_filename", () => {
    for (const [, bytes] of badNames) {
      const frames = [
        frameOf(PacketId.RequestSendReplica, [
          0xc0, 0xa8, 0x00, 0x0a, 0x1b, 0x59, ...bytes,
        ]),
        frameOf(PacketId.SendReplica, [...bytes, 0x7c, 0x7c, 0x68, 0x69]),
        frameOf(PacketId.SendReplicaAck, bytes),
      ];
      for (const frame of frames) {
        expectError(frame, "invalid_filename");
      }
    }
  });
});

describe("C31 DataNodeSendData golden bytes", () => {
  test("golden bytes for a.txt, hi", () => {
    expectGolden(
      createDataNodeSendData("a.txt", Uint8Array.from(asciiBytes("hi"))),
      "0B 00 00 00 09 61 2E 74 78 74 7C 7C 68 69",
    );
  });

  test("data containing || round-trips, splitting at the first ||", () => {
    const packet = createDataNodeSendData(
      "a.txt",
      Uint8Array.from(asciiBytes("a||b||c")),
    );
    expect(expectOk(decode(encode(packet)))).toEqual(packet);
  });
});

describe("C32 DataNodeSendData separator and size errors", () => {
  test("empty payload, no separator and lone trailing | are missing_separator", () => {
    expectError(frameOf(PacketId.DataNodeSendData, []), "missing_separator");
    expectError(
      frameOf(PacketId.DataNodeSendData, asciiBytes("a.txt")),
      "missing_separator",
    );
    expectError(
      frameOf(PacketId.DataNodeSendData, [...asciiBytes("a.txt"), 0x7c]),
      "missing_separator",
    );
  });

  test("nothing after || is invalid_payload_size", () => {
    expectError(
      frameOf(PacketId.DataNodeSendData, [...asciiBytes("a.txt"), 0x7c, 0x7c]),
      "invalid_payload_size",
    );
  });
});

describe("C33 bad names in DataNodeSendData", () => {
  const badNames: [string, number[]][] = [
    ["slash", asciiBytes("a/b")],
    ["dot dot", asciiBytes("..")],
    ["pipe", asciiBytes("a|b")],
    ["invalid UTF-8", [0xc3, 0x28]],
    ["256 bytes", new Array<number>(256).fill(0x61)],
  ];

  test("all reject them as invalid_filename", () => {
    for (const [name, bytes] of badNames) {
      expect([
        name,
        expectError(
          frameOf(PacketId.DataNodeSendData, [...bytes, 0x7c, 0x7c, 0x68, 0x69]),
          "invalid_filename",
        ).packetId,
      ]).toEqual([name, PacketId.DataNodeSendData]);
    }
  });
});

describe("C34 DataNodeSendData encode checks and view", () => {
  test("encoding empty data or a bad name throws RangeError", () => {
    expect(() =>
      encode(createDataNodeSendData("a.txt", new Uint8Array(0))),
    ).toThrow(RangeError);
    expect(() =>
      encode(createDataNodeSendData("a/b", Uint8Array.from(asciiBytes("hi")))),
    ).toThrow(RangeError);
  });

  test("decoded data is a view into the frame, not a copy", () => {
    const frame = fromHex("0B 00 00 00 09 61 2E 74 78 74 7C 7C 68 69");
    const packet = expectOk(decode(frame));
    if (packet.id !== PacketId.DataNodeSendData) {
      throw new Error(`expected a DataNodeSendData, got id ${packet.id}`);
    }
    expect(packet.data.buffer).toBe(frame.buffer);
    expect(packet.data.byteOffset).toBeGreaterThan(0);
  });
});

describe("C35 DataNodeSendData id 11 is known", () => {
  test("a malformed id 11 frame is not unknown_packet", () => {
    const error = expectError(frameOf(PacketId.DataNodeSendData, []), "missing_separator");
    expect(error.packetId).toBe(PacketId.DataNodeSendData);
  });
});

describe("C36 GracefulShutdown golden bytes", () => {
  test("empty payload, round trip", () => {
    expectGolden(createGracefulShutdown(), "11 00 00 00 00");
  });
});

describe("C37 GracefulShutdown takes no payload", () => {
  test("any payload is invalid_payload_size", () => {
    for (const size of [1, 2, 6]) {
      const error = expectError(
        frameOf(PacketId.GracefulShutdown, new Array<number>(size).fill(0)),
        "invalid_payload_size",
      );
      expect(error.packetId).toBe(PacketId.GracefulShutdown);
      expect(error.expectedPayloadSize).toEqual([0]);
      expect(error.actualPayloadSize).toBe(size);
    }
  });
});

describe("C38 GracefulShutdown id 17 is known", () => {
  test("an empty id 17 frame decodes instead of being unknown_packet", () => {
    expect(expectOk(decode(frameOf(17, [])))).toEqual({
      id: PacketId.GracefulShutdown,
    });
  });
});
