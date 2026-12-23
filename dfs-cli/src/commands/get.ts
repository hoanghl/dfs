import { isIPv4 } from "node:net";
import { parseArgs } from "node:util";

import { DEFAULT_GET_TIMEOUT_MS, type NodeAddress } from "dfs-core";

import { parseAddress, parseInteger } from "../platform/address.ts";
import { LOG_LEVELS, type LogLevel } from "../platform/logger.ts";
import { nodePlatform, type Platform } from "../platform/node.ts";
import { writeOutput } from "../platform/output.ts";
import { callClient, isInvalidName } from "./client-call.ts";
import type { Command } from "./command.ts";

const DEFAULT_HOST = "0.0.0.0";
const DEFAULT_PORT = 0;
/** The longest delay `setTimeout` takes; a longer one fires at once. */
const MAX_DELAY_MS = 2_147_483_647;

export interface GetOptions {
  readonly name: string;
  readonly out: string;
  readonly dns: NodeAddress;
  readonly host: string;
  readonly port: number;
  readonly timeoutMs: number;
  readonly logLevel: LogLevel;
}

export type ParsedGetArgs =
  | { readonly kind: "options"; readonly options: GetOptions }
  | { readonly kind: "help" }
  | { readonly kind: "error"; readonly message: string };

const HELP = `Usage: dfs get <name> --dns <ip:port> [options]

Read one file from the cluster.

Options:
  --dns <ip:port>       required; DNS node that knows the Master
  --out <path>          where to write it, replacing any file there; default <name>
  --host <ipv4>         bind address for the replies; default ${DEFAULT_HOST}
  --port <n>            listen port for those replies; default ${DEFAULT_PORT}, any free one
  --timeout-ms <n>      longest wait for each reply; default ${DEFAULT_GET_TIMEOUT_MS}
  --log-level <level>   debug | info | warn | error; default info
  -h, --help            show this help`;

function fail(message: string): ParsedGetArgs {
  return { kind: "error", message };
}

function readArgs(args: readonly string[]) {
  return parseArgs({
    args: [...args],
    strict: true,
    allowPositionals: true,
    options: {
      out: { type: "string" },
      dns: { type: "string" },
      host: { type: "string" },
      port: { type: "string" },
      "timeout-ms": { type: "string" },
      "log-level": { type: "string" },
      help: { type: "boolean", short: "h" },
    },
  });
}

/** Turn the arguments after `get` into typed options; never throws on bad input. */
export function parseGetArgs(args: readonly string[]): ParsedGetArgs {
  let parsed: ReturnType<typeof readArgs>;
  try {
    parsed = readArgs(args);
  } catch (error) {
    return fail(error instanceof Error ? error.message : String(error));
  }
  if (parsed.values.help) return { kind: "help" };

  if (parsed.positionals.length === 0) return fail("a file name is required");
  if (parsed.positionals.length > 1) {
    return fail(`expected one file name, got ${parsed.positionals.length}`);
  }
  const name = parsed.positionals[0] as string;
  if (name.length === 0) return fail("the file name must not be empty");

  if (parsed.values.dns === undefined) return fail("--dns <ip:port> is required");
  const dns = parseAddress(parsed.values.dns);
  if (dns === null) {
    return fail(`--dns must be ip:port a node can be reached on, got '${parsed.values.dns}'`);
  }

  const out = parsed.values.out ?? name;
  if (out.length === 0) return fail("--out must not be empty");

  const host = parsed.values.host ?? DEFAULT_HOST;
  if (!isIPv4(host)) return fail(`--host must be an IPv4 address, got '${host}'`);

  const port = parsed.values.port === undefined ? DEFAULT_PORT : parseInteger(parsed.values.port, 0, 65_535);
  if (port === null) return fail(`--port must be 0 to 65535, got '${parsed.values.port}'`);

  const timeoutText = parsed.values["timeout-ms"];
  const timeoutMs =
    timeoutText === undefined ? DEFAULT_GET_TIMEOUT_MS : parseInteger(timeoutText, 1, MAX_DELAY_MS);
  if (timeoutMs === null) return fail(`--timeout-ms must be 1 to ${MAX_DELAY_MS}, got '${timeoutText}'`);

  const levelText = parsed.values["log-level"] ?? "info";
  const logLevel = LOG_LEVELS.find((candidate) => candidate === levelText);
  if (logLevel === undefined) return fail(`--log-level must be debug, info, warn or error, got '${levelText}'`);

  return { kind: "options", options: { name, out, dns, host, port, timeoutMs, logLevel } };
}

export function createGetCommand(platform: Platform): Command {
  return {
    name: "get",
    summary: "read one file from the cluster",
    async run(args, io) {
      const parsed = parseGetArgs(args);
      if (parsed.kind === "help") {
        io.out(HELP);
        return 0;
      }
      if (parsed.kind === "error") {
        io.err(`dfs get: ${parsed.message}`);
        io.err("Run 'dfs get --help' for usage.");
        return 2;
      }

      const { options } = parsed;
      let read;
      try {
        read = await callClient(platform, options, io, (client) => client.get(options.name));
      } catch (error) {
        if (!isInvalidName(error)) throw error;
        io.err(`dfs get: ${error.message}`);
        io.err("Run 'dfs get --help' for usage.");
        return 2;
      }
      const { result: data, node } = read;
      try {
        await writeOutput(options.out, data);
      } catch (error) {
        throw new Error(`cannot write '${options.out}': ${error instanceof Error ? error.message : String(error)}`);
      }
      io.out(`dfs get: read ${options.name} (${data.length} bytes) from ${node.ip}:${node.port} to ${options.out}`);
      return 0;
    },
  };
}

export const get: Command = createGetCommand(nodePlatform);
