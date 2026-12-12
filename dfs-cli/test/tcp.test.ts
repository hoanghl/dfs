import { afterEach, describe, expect, test } from "bun:test";
import net from "node:net";

import type { NodeAddress, Server } from "dfs-core";

import { createLogger } from "../src/platform/logger.ts";
import { createTcpTransport, type TcpOptions } from "../src/platform/tcp.ts";
import { waitFor } from "./wait-for.ts";

const HOST = "127.0.0.1";
const servers: Server[] = [];

afterEach(async () => {
  await Promise.all(servers.splice(0).map((server) => server.close()));
});

/** A transport listening on a free port, with the frames and log lines it produced. */
async function listener(options: Partial<TcpOptions> = {}) {
  const logs: string[] = [];
  const frames: { bytes: number[]; peer: NodeAddress }[] = [];
  const logger = createLogger("debug", (line) => logs.push(line));
  const tcp = createTcpTransport({ host: HOST, logger, ...options });
  const server = await tcp.transport.listen(0, (bytes, peer) => frames.push({ bytes: [...bytes], peer }));
  servers.push(server);
  return { ...tcp, server, frames, logs, address: { ip: HOST, port: server.port } };
}

/** A bare socket, for peers that misbehave. Resolves once connected. */
function dial(port: number): Promise<net.Socket> {
  return new Promise((resolve) => {
    const socket = net.createConnection({ host: HOST, port }, () => resolve(socket));
    socket.on("error", () => {});
    socket.resume();
  });
}

function closed(socket: net.Socket): Promise<void> {
  return new Promise((resolve) => socket.once("close", () => resolve()));
}

describe("createTcpTransport", () => {
  test("delivers the exact bytes and a plain IPv4 peer", async () => {
    const a = await listener();
    const b = await listener();
    const frame = Uint8Array.from({ length: 200_000 }, (_, index) => index % 251);

    await b.transport.send(a.address, frame);
    await waitFor(() => a.frames.length === 1);

    expect(a.frames[0]?.bytes).toEqual([...frame]);
    expect(a.frames[0]?.peer.ip).toBe(HOST);
    expect(a.boundPort()).toBe(a.server.port);
  });

  test("rejects and warns when nothing listens on the port", async () => {
    const a = await listener();
    const gone = await listener();
    await gone.server.close();

    await expect(a.transport.send(gone.address, new Uint8Array([1]))).rejects.toThrow();
    expect(a.logs.join("\n")).toContain("WARN send failed");
  });

  test("rejects when the port is taken", async () => {
    const a = await listener();
    const b = createTcpTransport({ host: HOST, logger: createLogger("error", () => {}) });

    await expect(b.transport.listen(a.server.port, () => {})).rejects.toMatchObject({ code: "EADDRINUSE" });
  });

  test("drops an oversized frame and keeps serving", async () => {
    const a = await listener({ maxFrameBytes: 8 });
    const socket = await dial(a.server.port);
    const gone = closed(socket);
    socket.end(new Uint8Array(9));
    await gone;

    await a.transport.send(a.address, new Uint8Array([1, 2]));
    await waitFor(() => a.frames.length === 1);

    expect(a.frames.map((frame) => frame.bytes)).toEqual([[1, 2]]);
    expect(a.logs.join("\n")).toContain("frame too large");
  });

  test("drops a peer that never ends its frame", async () => {
    const a = await listener({ socketTimeoutMs: 50 });
    const socket = await dial(a.server.port);
    socket.write(new Uint8Array([1]));
    await closed(socket);

    expect(a.frames).toEqual([]);
    expect(a.logs.join("\n")).toContain("timed out");
  });

  test("close does not wait for an open connection", async () => {
    const a = await listener();
    const socket = await dial(a.server.port);
    const gone = closed(socket);
    socket.write(new Uint8Array([1]));

    await a.server.close();
    await gone;

    expect(a.frames).toEqual([]);
  });
});
