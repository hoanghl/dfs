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

  test("ignores a connection that sends nothing", async () => {
    const a = await listener();
    const socket = await dial(a.server.port);
    const gone = closed(socket);
    socket.end();
    await gone;

    expect(a.frames).toEqual([]);
  });

  test("drops a connection when the shared byte budget is full", async () => {
    const a = await listener({ maxFrameBytes: 16, maxBufferedBytes: 20 });
    const first = await dial(a.server.port);
    const firstGone = closed(first);
    const second = await dial(a.server.port);
    const secondGone = closed(second);

    first.write(new Uint8Array(12));
    second.write(new Uint8Array(12));
    await waitFor(() => a.logs.join("\n").includes("buffers full"));

    expect(a.frames).toEqual([]);
    first.destroy();
    second.destroy();
    await Promise.all([firstGone, secondGone]);

    // The shared budget is free again, so a fresh frame still goes through.
    await a.transport.send(a.address, new Uint8Array(4));
    await waitFor(() => a.frames.some((frame) => frame.bytes.length === 4));
  });

  test("refuses connections beyond the limit and keeps serving", async () => {
    const a = await listener({ maxConnections: 1 });
    const first = await dial(a.server.port);
    // Let the server's connection callback count `first` before dialling again.
    await Bun.sleep(25);

    const second = net.createConnection({ host: HOST, port: a.server.port });
    const refused = new Promise<void>((resolve) => second.once("close", () => resolve()));
    second.on("error", () => {});
    second.resume();
    await refused;

    expect(a.logs.join("\n")).toContain("too many connections");
    first.end(new Uint8Array([1]));
    await waitFor(() => a.frames.length === 1);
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
