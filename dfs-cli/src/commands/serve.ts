import { isIPv4 } from "node:net";
import { parseArgs } from "node:util";

import {
  Cluster,
  CombinedProcessor,
  DataProcessor,
  DEFAULT_HEARTBEAT_MS,
  DEFAULT_RETRY_MS,
  DnsProcessor,
  MasterProcessor,
  NodeDriver,
  StorageProcessor,
  type NodeAddress,
  type Processor,
} from "dfs-core";

import { parseAddress, parseInteger, parseIpv4 } from "../platform/address.ts";
import { LOG_LEVELS, type LogLevel } from "../platform/logger.ts";
import { nodePlatform, type Platform } from "../platform/node.ts";
import type { Command } from "./command.ts";

const ROLES = ["dns", "master", "data"] as const;

const DNS_PORT = 7889;
const NODE_PORT = 7888;
const DEFAULT_HOST = "0.0.0.0";
/** Where a Data node keeps uploads, as Rust's `dir_data` does. */
const DEFAULT_DATA_DIR = "./data";
/** The longest delay `setTimeout` takes; a longer one fires at once. */
const MAX_DELAY_MS = 2_147_483_647;

interface CommonOptions {
  readonly host: string;
  readonly port: number;
  readonly logLevel: LogLevel;
}

export type ServeOptions = CommonOptions &
  (
    | { readonly role: "dns" }
    | { readonly role: "master"; readonly dns: NodeAddress; readonly heartbeatMs: number }
    | {
        readonly role: "data";
        readonly dns: NodeAddress;
        readonly ip: string;
        readonly retryMs: number;
        readonly dataDir: string;
      }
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
  --ip <ipv4>           data only: the address other nodes use to reach it; required
  --data-dir <dir>      data only: where uploads are stored; default ${DEFAULT_DATA_DIR}
  --retry-ms <n>        data only: pause before asking DNS again while it knows no master; default ${DEFAULT_RETRY_MS}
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
      ip: { type: "string" },
      "data-dir": { type: "string" },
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
  if (flags.ip !== undefined && role !== "data") return fail("--ip applies to --role data only");
  if (flags["data-dir"] !== undefined && role !== "data") {
    return fail("--data-dir applies to --role data only");
  }

  const common: CommonOptions = { host, port, logLevel };

  if (role === "dns") {
    if (flags.dns !== undefined) return fail("--dns is not accepted with --role dns");
    return { kind: "options", options: { ...common, role } };
  }

  if (flags.dns === undefined) return fail(`--dns <ip:port> is required with --role ${role}`);
  const dns = parseAddress(flags.dns);
  if (dns === null) return fail(`--dns must be ip:port a node can be reached on, got '${flags.dns}'`);

  const delayFlag = role === "data" ? "retry-ms" : "heartbeat-ms";
  const delayText = flags[delayFlag];
  const defaultDelay = role === "data" ? DEFAULT_RETRY_MS : DEFAULT_HEARTBEAT_MS;
  const delay = delayText === undefined ? defaultDelay : parseInteger(delayText, 1, MAX_DELAY_MS);
  if (delay === null) return fail(`--${delayFlag} must be 1 to ${MAX_DELAY_MS}, got '${delayText}'`);

  if (role === "data") {
    if (flags.ip === undefined) return fail("--ip <ipv4> is required with --role data");
    const ip = parseIpv4(flags.ip);
    if (ip === null) return fail(`--ip must be an IPv4 address a peer can reach, got '${flags.ip}'`);
    const dataDir = flags["data-dir"] ?? DEFAULT_DATA_DIR;
    if (dataDir.length === 0) return fail("--data-dir must be a directory path, got ''");
    return { kind: "options", options: { ...common, role, dns, ip, retryMs: delay, dataDir } };
  }
  return { kind: "options", options: { ...common, role, dns, heartbeatMs: delay } };
}

function buildProcessor(options: ServeOptions): Processor {
  switch (options.role) {
    case "dns":
      return new DnsProcessor(new Cluster());
    case "master":
      return new MasterProcessor(options.dns, new Cluster(), { heartbeatMs: options.heartbeatMs });
    case "data": {
      const data = new DataProcessor(options.dns, { ip: options.ip, retryMs: options.retryMs });
      // Storage asks the Data role for the Master, which learns it from DNS.
      const storage = new StorageProcessor(() => data.masterAddress);
      return new CombinedProcessor([data, storage]);
    }
  }
}

function startupLine(options: ServeOptions, port: number | null): string {
  const dns = options.role === "dns" ? "" : `, dns ${options.dns.ip}:${options.dns.port}`;
  return `dfs serve: ${options.role} listening on ${options.host}:${port ?? options.port}${dns}`;
}

/** Resolves when `signal` aborts or `closed` settles, whichever comes first. */
function waitForStop(signal: AbortSignal | undefined, closed: Promise<void>): Promise<void> {
  return new Promise((resolve) => {
    const done = () => {
      signal?.removeEventListener("abort", done);
      resolve();
    };
    if (signal?.aborted) {
      resolve();
      return;
    }
    signal?.addEventListener("abort", done, { once: true });
    void closed.then(done);
  });
}

export function createServeCommand(platform: Platform): Command {
  return {
    name: "serve",
    summary: "run a DNS, Master or Data node until stopped",
    async run(args, io) {
      const parsed = parseServeArgs(args);
      if (parsed.kind === "help") {
        io.out(HELP);
        return 0;
      }
      if (parsed.kind === "error") {
        io.err(`dfs serve: ${parsed.message}`);
        io.err("Run 'dfs serve --help' for usage.");
        return 2;
      }

      const { options } = parsed;
      const logger = platform.createLogger(options.logLevel, io.err);
      const tcp = platform.createTransport({ host: options.host, logger });
      const store = options.role === "data" ? platform.createBlobStore(options.dataDir) : undefined;
      const driver = new NodeDriver(
        buildProcessor(options),
        tcp.transport,
        platform.clock,
        logger,
        store,
      );

      // A failed bind rejects here, and `run()` turns that into exit code 1.
      await driver.start(options.port);
      io.out(startupLine(options, tcp.boundPort()));
      await waitForStop(io.signal, driver.closed);
      await driver.stop();
      return 0;
    },
  };
}

export const serve: Command = createServeCommand(nodePlatform);
