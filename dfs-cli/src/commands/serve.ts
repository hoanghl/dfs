import { isIPv4 } from "node:net";
import { parseArgs } from "node:util";

import { parseAddress, parseInteger, type Address } from "../platform/address.ts";
import type { Command } from "./command.ts";

const ROLES = ["dns", "master", "data"] as const;
const LOG_LEVELS = ["debug", "info", "warn", "error"] as const;

const DNS_PORT = 7889;
const NODE_PORT = 7888;
const DEFAULT_HOST = "0.0.0.0";
const DEFAULT_RETRY_MS = 1_000;
const DEFAULT_HEARTBEAT_MS = 20_000;
/** The longest delay `setTimeout` takes; a longer one fires at once. */
const MAX_DELAY_MS = 2_147_483_647;

export type LogLevel = (typeof LOG_LEVELS)[number];

interface CommonOptions {
  readonly host: string;
  readonly port: number;
  readonly logLevel: LogLevel;
}

export type ServeOptions = CommonOptions &
  (
    | { readonly role: "dns" }
    | { readonly role: "master"; readonly dns: Address; readonly heartbeatMs: number }
    | { readonly role: "data"; readonly dns: Address; readonly retryMs: number }
  );

export type ParsedServeArgs =
  | { readonly kind: "options"; readonly options: ServeOptions }
  | { readonly kind: "help" }
  | { readonly kind: "error"; readonly message: string };

const HELP = `Usage: dfs serve --role <dns|master|data> [options]

Run a DFS node in the foreground until stopped.

Options:
  --role <role>         required; dns | master | data
  --dns <ip:port>       DNS node; required for master and data, rejected for dns
  --port <n>            listen port; default ${DNS_PORT} for dns, ${NODE_PORT} otherwise; 0 picks a free one
  --host <ipv4>         bind address; default ${DEFAULT_HOST}
  --retry-ms <n>        data only: pause between attempts to find the master; default ${DEFAULT_RETRY_MS}
  --heartbeat-ms <n>    master only: pause between heartbeats; default ${DEFAULT_HEARTBEAT_MS}
  --log-level <level>   debug | info | warn | error; default info
  -h, --help            show this help`;

function readFlags(args: readonly string[]) {
  return parseArgs({
    args: [...args],
    strict: true,
    allowPositionals: false,
    options: {
      role: { type: "string" },
      dns: { type: "string" },
      port: { type: "string" },
      host: { type: "string" },
      "retry-ms": { type: "string" },
      "heartbeat-ms": { type: "string" },
      "log-level": { type: "string" },
      help: { type: "boolean", short: "h" },
    },
  }).values;
}

function fail(message: string): ParsedServeArgs {
  return { kind: "error", message };
}

/** Turn the arguments after `serve` into typed options; never throws on bad input. */
export function parseServeArgs(args: readonly string[]): ParsedServeArgs {
  let flags: ReturnType<typeof readFlags>;
  try {
    flags = readFlags(args);
  } catch (error) {
    return fail(error instanceof Error ? error.message : String(error));
  }
  if (flags.help) return { kind: "help" };

  if (flags.role === undefined) return fail("--role is required (dns, master or data)");
  const role = ROLES.find((candidate) => candidate === flags.role?.toLowerCase());
  if (role === undefined) return fail(`--role must be dns, master or data, got '${flags.role}'`);

  const host = flags.host ?? DEFAULT_HOST;
  if (!isIPv4(host)) return fail(`--host must be an IPv4 address, got '${host}'`);

  const defaultPort = role === "dns" ? DNS_PORT : NODE_PORT;
  const port = flags.port === undefined ? defaultPort : parseInteger(flags.port, 0, 65_535);
  if (port === null) return fail(`--port must be 0 to 65535, got '${flags.port}'`);

  const levelText = flags["log-level"] ?? "info";
  const logLevel = LOG_LEVELS.find((candidate) => candidate === levelText);
  if (logLevel === undefined) return fail(`--log-level must be debug, info, warn or error, got '${levelText}'`);

  if (flags["retry-ms"] !== undefined && role !== "data") return fail("--retry-ms applies to --role data only");
  if (flags["heartbeat-ms"] !== undefined && role !== "master") {
    return fail("--heartbeat-ms applies to --role master only");
  }

  const common: CommonOptions = { host, port, logLevel };

  if (role === "dns") {
    if (flags.dns !== undefined) return fail("--dns is not accepted with --role dns");
    return { kind: "options", options: { ...common, role } };
  }

  if (flags.dns === undefined) return fail(`--dns <ip:port> is required with --role ${role}`);
  const dns = parseAddress(flags.dns);
  if (dns === null) return fail(`--dns must be ip:port, got '${flags.dns}'`);

  const delayFlag = role === "data" ? "retry-ms" : "heartbeat-ms";
  const delayText = flags[delayFlag];
  const defaultDelay = role === "data" ? DEFAULT_RETRY_MS : DEFAULT_HEARTBEAT_MS;
  const delay = delayText === undefined ? defaultDelay : parseInteger(delayText, 1, MAX_DELAY_MS);
  if (delay === null) return fail(`--${delayFlag} must be 1 to ${MAX_DELAY_MS}, got '${delayText}'`);

  return {
    kind: "options",
    options:
      role === "data" ? { ...common, role, dns, retryMs: delay } : { ...common, role, dns, heartbeatMs: delay },
  };
}

export const serve: Command = {
  name: "serve",
  summary: "run a DNS, Master or Data node until stopped",
  run(args, io) {
    const parsed = parseServeArgs(args);
    switch (parsed.kind) {
      case "help":
        io.out(HELP);
        return 0;
      case "error":
        io.err(`dfs serve: ${parsed.message}`);
        io.err("Run 'dfs serve --help' for usage.");
        return 2;
      case "options":
        io.out(`dfs serve: starting nodes is not implemented yet; parsed ${JSON.stringify(parsed.options)}`);
        return 0;
    }
  },
};
