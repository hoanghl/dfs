import type { Logger } from "dfs-core";

export const LOG_LEVELS = ["debug", "info", "warn", "error"] as const;

export type LogLevel = (typeof LOG_LEVELS)[number];

/** Writes `<iso time> <LEVEL> <message> <json meta>` lines at `level` and above. */
export function createLogger(level: LogLevel, write: (line: string) => void): Logger {
  const lowest = LOG_LEVELS.indexOf(level);
  const at = (current: LogLevel) => (message: string, meta?: Record<string, unknown>) => {
    if (LOG_LEVELS.indexOf(current) < lowest) return;
    const suffix = meta === undefined ? "" : ` ${JSON.stringify(meta)}`;
    write(`${new Date().toISOString()} ${current.toUpperCase()} ${message}${suffix}`);
  };
  return { debug: at("debug"), info: at("info"), warn: at("warn"), error: at("error") };
}
