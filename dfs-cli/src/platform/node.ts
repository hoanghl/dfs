/** The adapters `dfs serve` runs on by default; tests swap in their own. */

import type { Clock, Logger } from "dfs-core";

import { systemClock } from "./clock.ts";
import { createLogger, type LogLevel } from "./logger.ts";
import { createTcpTransport, type TcpOptions, type TcpTransport } from "./tcp.ts";

export interface Platform {
  readonly createTransport: (options: TcpOptions) => TcpTransport;
  readonly createLogger: (level: LogLevel, write: (line: string) => void) => Logger;
  readonly clock: Clock;
}

export const nodePlatform: Platform = {
  createTransport: createTcpTransport,
  createLogger,
  clock: systemClock,
};
