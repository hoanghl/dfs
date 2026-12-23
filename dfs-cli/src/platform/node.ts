/** The adapters `dfs serve`, `dfs put` and `dfs get` run on by default; tests swap in their own. */

import type { BlobStore, Clock, Logger } from "dfs-core";

import { createDiskBlobStore } from "./blobs.ts";
import { systemClock } from "./clock.ts";
import { createLogger, type LogLevel } from "./logger.ts";
import { createTcpTransport, type TcpOptions, type TcpTransport } from "./tcp.ts";

export interface Platform {
  readonly createTransport: (options: TcpOptions) => TcpTransport;
  readonly createLogger: (level: LogLevel, write: (line: string) => void) => Logger;
  readonly createBlobStore: (directory: string) => BlobStore;
  readonly clock: Clock;
}

export const nodePlatform: Platform = {
  createTransport: createTcpTransport,
  createLogger,
  createBlobStore: createDiskBlobStore,
  clock: systemClock,
};
