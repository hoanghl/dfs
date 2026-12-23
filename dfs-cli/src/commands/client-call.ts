/** What `dfs put` and `dfs get` share: one `dfs-core` client call over TCP. */

import { createClient, type Client, type NodeAddress, type Transport } from "dfs-core";

import type { LogLevel } from "../platform/logger.ts";
import type { Platform } from "../platform/node.ts";
import type { Io } from "./command.ts";

export interface ClientCallOptions {
  readonly dns: NodeAddress;
  readonly host: string;
  readonly port: number;
  readonly timeoutMs: number;
  readonly logLevel: LogLevel;
}

/** Whether `dfs-core` refused the file name; it exports no check to call first. */
export function isInvalidName(error: unknown): error is RangeError {
  return error instanceof RangeError && error.message.startsWith("Invalid file name");
}

/** `work`, or a rejection as soon as `signal` aborts. */
function unlessAborted<T>(work: () => Promise<T>, signal: AbortSignal | undefined): Promise<T> {
  if (signal === undefined) return work();
  return new Promise((resolve, reject) => {
    const abort = () => reject(new Error("interrupted"));
    if (signal.aborted) return abort();
    signal.addEventListener("abort", abort, { once: true });
    work()
      .then(resolve, reject)
      .finally(() => signal.removeEventListener("abort", abort));
  });
}

/** Run `call` on a fresh client; resolves with its result and the Data node it used. */
export async function callClient<T>(
  platform: Platform,
  options: ClientCallOptions,
  io: Io,
  call: (client: Client) => Promise<T>,
): Promise<{ readonly result: T; readonly node: NodeAddress }> {
  const logger = platform.createLogger(options.logLevel, io.err);
  const tcp = platform.createTransport({ host: options.host, logger });

  // The client hides which node it talks to, so record each send: the last
  // one goes to the Data node.
  const sends: NodeAddress[] = [];
  const transport: Transport = {
    // The client always asks for port 0, so the chosen port goes in here.
    listen: (_port, onFrame) => tcp.transport.listen(options.port, onFrame),
    send: (to, frame) => {
      sends.push(to);
      return tcp.transport.send(to, frame);
    },
  };
  const client = createClient({
    dns: options.dns,
    transport,
    clock: platform.clock,
    logger,
    timeoutMs: options.timeoutMs,
  });

  const result = await unlessAborted(() => call(client), io.signal);

  const node = sends.at(-1);
  if (node === undefined) throw new Error("the call succeeded but no Data node was contacted");
  return { result, node };
}
