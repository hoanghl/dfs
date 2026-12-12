/**
 * `dfs-core`'s `Transport` on `node:net`: one TCP connection per frame, read to EOF.
 *
 * Failed sends and dropped connections are logged here, because the processors
 * ignore a `sendFailed` input without a trace.
 */

import net from "node:net";

import type { Logger, NodeAddress, Transport } from "dfs-core";

/** Most bytes buffered for one inbound frame. */
export const DEFAULT_MAX_FRAME_BYTES = 64 * 1024 * 1024;
/** Silence after which a connection, in either direction, is dropped. */
export const DEFAULT_SOCKET_TIMEOUT_MS = 5_000;

export interface TcpOptions {
  /** IPv4 address to bind. */
  readonly host: string;
  readonly logger: Logger;
  readonly maxFrameBytes?: number;
  readonly socketTimeoutMs?: number;
}

export interface TcpTransport {
  readonly transport: Transport;
  /** The port `listen` bound, or `null` before it resolves. */
  readonly boundPort: () => number | null;
}

/** IPv4 of the other end, without the prefix a dual-stack socket adds. */
function peerOf(socket: net.Socket): NodeAddress {
  return { ip: (socket.remoteAddress ?? "").replace(/^::ffff:/, ""), port: socket.remotePort ?? 0 };
}

function concat(chunks: readonly Uint8Array[], size: number): Uint8Array {
  const frame = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    frame.set(chunk, offset);
    offset += chunk.length;
  }
  return frame;
}

export function createTcpTransport(options: TcpOptions): TcpTransport {
  const { host, logger } = options;
  const maxFrameBytes = options.maxFrameBytes ?? DEFAULT_MAX_FRAME_BYTES;
  const socketTimeoutMs = options.socketTimeoutMs ?? DEFAULT_SOCKET_TIMEOUT_MS;
  let boundPort: number | null = null;

  const transport: Transport = {
    listen(port, onFrame) {
      return new Promise((resolve, reject) => {
        // `server.close` waits for open connections, so `close` has to destroy them.
        const open = new Set<net.Socket>();

        const server = net.createServer((socket) => {
          const peer = peerOf(socket);
          const chunks: Uint8Array[] = [];
          let size = 0;

          const drop = (reason: string) => {
            logger.warn("dropped connection", { peer, reason });
            socket.destroy();
          };

          open.add(socket);
          socket.setTimeout(socketTimeoutMs, () => drop("timed out"));
          // No encoding is set, so chunks are bytes, never strings.
          socket.on("data", (chunk: Buffer) => {
            if (socket.destroyed) return;
            size += chunk.length;
            if (size > maxFrameBytes) drop("frame too large");
            else chunks.push(chunk);
          });
          socket.on("end", () => {
            if (!socket.destroyed) onFrame(concat(chunks, size), peer);
          });
          // A bad peer must not crash the node.
          socket.on("error", (error) => logger.debug("connection error", { peer, error: error.message }));
          socket.on("close", () => open.delete(socket));
        });

        server.once("error", reject);
        server.listen(port, host, () => {
          server.off("error", reject);
          server.on("error", (error) => logger.error("listener error", { error: error.message }));
          const bound = (server.address() as net.AddressInfo).port;
          boundPort = bound;
          resolve({
            port: bound,
            close: () =>
              new Promise<void>((closed) => {
                server.close(() => closed());
                for (const socket of open) socket.destroy();
              }),
          });
        });
      });
    },

    send(to, frame) {
      return new Promise((resolve, reject) => {
        const socket = net.createConnection({ host: to.ip, port: to.port }, () => socket.end(frame));
        // Nothing is expected back, but unread input would keep `close` from firing.
        socket.resume();
        socket.setTimeout(socketTimeoutMs, () => socket.destroy(new Error("send timed out")));
        socket.once("error", (error) => {
          logger.warn("send failed", { to, error: error.message });
          reject(error);
        });
        socket.once("close", (hadError) => {
          if (!hadError) resolve();
        });
      });
    },
  };

  return { transport, boundPort: () => boundPort };
}
