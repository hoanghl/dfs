import { isIPv4 } from "node:net";
import { readFile, stat } from "node:fs/promises";
import { basename } from "node:path";
import { parseArgs } from "node:util";

import {
  createClient,
  DEFAULT_PUT_TIMEOUT_MS,
  type NodeAddress,
  type Transport,
} from "dfs-core";

import { parseAddress, parseInteger } from "../platform/address.ts";
import { LOG_LEVELS, type LogLevel } from "../platform/logger.ts";
import { nodePlatform, type Platform } from "../platform/node.ts";
import { DEFAULT_MAX_FRAME_BYTES } from "../platform/tcp.ts";
import type { Command } from "./command.ts";

const DEFAULT_HOST = "0.0.0.0";
const DEFAULT_PORT = 0;
/** The longest delay `setTimeout` takes; a longer one fires at once. */
const MAX_DELAY_MS = 2_147_483_647;

/**
 * Bytes a `ClientUpload` frame spends before the file: the 5-byte frame
 * header, the 2-byte client port and the two `|` separators around the name.
 */
const UPLOAD_HEADER_BYTES = 9;

/** Largest file the wire can carry under `name`, in bytes: one frame, file included. */
export function maxFileBytes(name: string): number {
  return DEFAULT_MAX_FRAME_BYTES - UPLOAD_HEADER_BYTES - new TextEncoder().encode(name).length;
}

export interface PutOptions {
  readonly path: string;
  readonly name: string;
  readonly dns: NodeAddress;
  readonly host: string;
  readonly port: number;
  readonly timeoutMs: number;
  readonly logLevel: LogLevel;
}

export type ParsedPutArgs =
  | { readonly kind: "options"; readonly options: PutOptions }
  | { readonly kind: "help" }
  | { readonly kind: "error"; readonly message: string };

const HELP = `Usage: dfs put <path> --dns <ip:port> [options]

Store one file in the cluster.

Options:
  --dns <ip:port>       required; DNS node that knows the Master
  --name <name>         stored name; default the path's base name
  --host <ipv4>         bind address for the Data node's reply; default ${DEFAULT_HOST}
  --port <n>            listen port for that reply; default ${DEFAULT_PORT}, any free one
  --timeout-ms <n>      longest wait for each reply; default ${DEFAULT_PUT_TIMEOUT_MS}
  --log-level <level>   debug | info | warn | error; default info
  -h, --help            show this help`;

function fail(message: string): ParsedPutArgs {
  return { kind: "error", message };
}

function readArgs(args: readonly string[]) {
  return parseArgs({
    args: [...args],
    strict: true,
    allowPositionals: true,
    options: {
      name: { type: "string" },
      dns: { type: "string" },
      host: { type: "string" },
      port: { type: "string" },
      "timeout-ms": { type: "string" },
      "log-level": { type: "string" },
      help: { type: "boolean", short: "h" },
    },
  });
}

/** Turn the arguments after `put` into typed options; never throws on bad input. */
export function parsePutArgs(args: readonly string[]): ParsedPutArgs {
  let parsed: ReturnType<typeof readArgs>;
  try {
    parsed = readArgs(args);
  } catch (error) {
    return fail(error instanceof Error ? error.message : String(error));
  }
  if (parsed.values.help) return { kind: "help" };

  if (parsed.positionals.length === 0) return fail("a file path is required");
  if (parsed.positionals.length > 1) {
    return fail(`expected one file path, got ${parsed.positionals.length}`);
  }
  const path = parsed.positionals[0] as string;

  if (parsed.values.dns === undefined) return fail("--dns <ip:port> is required");
  const dns = parseAddress(parsed.values.dns);
  if (dns === null) {
    return fail(`--dns must be ip:port a node can be reached on, got '${parsed.values.dns}'`);
  }

  const host = parsed.values.host ?? DEFAULT_HOST;
  if (!isIPv4(host)) return fail(`--host must be an IPv4 address, got '${host}'`);

  const port = parsed.values.port === undefined ? DEFAULT_PORT : parseInteger(parsed.values.port, 0, 65_535);
  if (port === null) return fail(`--port must be 0 to 65535, got '${parsed.values.port}'`);

  const timeoutText = parsed.values["timeout-ms"];
  const timeoutMs =
    timeoutText === undefined ? DEFAULT_PUT_TIMEOUT_MS : parseInteger(timeoutText, 1, MAX_DELAY_MS);
  if (timeoutMs === null) return fail(`--timeout-ms must be 1 to ${MAX_DELAY_MS}, got '${timeoutText}'`);

  const levelText = parsed.values["log-level"] ?? "info";
  const logLevel = LOG_LEVELS.find((candidate) => candidate === levelText);
  if (logLevel === undefined) return fail(`--log-level must be debug, info, warn or error, got '${levelText}'`);

  const name = parsed.values.name ?? basename(path);
  if (name.length === 0) return fail("--name must not be empty");

  return { kind: "options", options: { path, name, dns, host, port, timeoutMs, logLevel } };
}

/** Read the file, rejecting anything the protocol cannot carry before a socket opens. */
async function readUpload(path: string, name: string): Promise<Uint8Array> {
  let size: number;
  try {
    const info = await stat(path);
    if (!info.isFile()) throw new Error("not a regular file");
    size = info.size;
  } catch (error) {
    throw new Error(`cannot read '${path}': ${error instanceof Error ? error.message : String(error)}`);
  }

  const limit = maxFileBytes(name);
  if (size > limit) {
    throw new Error(`'${path}' is ${size} bytes, over the ${limit}-byte frame limit for ${JSON.stringify(name)}`);
  }

  const data = await readFile(path);
  if (data.length === 0) throw new Error(`'${path}' is empty; the protocol cannot store an empty file`);
  if (data.length > limit) {
    throw new Error(`'${path}' grew to ${data.length} bytes, over the ${limit}-byte frame limit`);
  }
  return data;
}

export function createPutCommand(platform: Platform): Command {
  return {
    name: "put",
    summary: "store one file in the cluster",
    async run(args, io) {
      const parsed = parsePutArgs(args);
      if (parsed.kind === "help") {
        io.out(HELP);
        return 0;
      }
      if (parsed.kind === "error") {
        io.err(`dfs put: ${parsed.message}`);
        io.err("Run 'dfs put --help' for usage.");
        return 2;
      }

      const { options } = parsed;
      const data = await readUpload(options.path, options.name);

      const logger = platform.createLogger(options.logLevel, io.err);
      const tcp = platform.createTransport({ host: options.host, logger });

      // The client hides which node takes the file, so record each send: the
      // last one is the upload, and the client uploads to the chosen Data node.
      const sends: NodeAddress[] = [];
      const transport: Transport = {
        listen: (port, onFrame) => tcp.transport.listen(port, onFrame),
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

      await client.put(options.name, data);

      const node = sends.at(-1);
      if (node === undefined) throw new Error("put succeeded but no Data node was contacted");
      io.out(`dfs put: stored ${options.name} (${data.length} bytes) on ${node.ip}:${node.port}`);
      return 0;
    },
  };
}

export const put: Command = createPutCommand(nodePlatform);
