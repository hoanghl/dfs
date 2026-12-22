import { describe, expect, test } from "bun:test";

import { DEFAULT_GET_TIMEOUT_MS } from "dfs-core";

import { run } from "../src/cli.ts";
import type { Io } from "../src/commands/command.ts";
import { parseGetArgs } from "../src/commands/get.ts";

const DNS = "192.168.0.133:7889";
const dns = { ip: "192.168.0.133", port: 7889 };

function capture(): { io: Io; out: string[]; err: string[] } {
  const out: string[] = [];
  const err: string[] = [];
  return { io: { out: (line) => out.push(line), err: (line) => err.push(line) }, out, err };
}

const defaults = {
  name: "a.txt",
  out: "a.txt",
  dns,
  host: "0.0.0.0",
  port: 0,
  timeoutMs: DEFAULT_GET_TIMEOUT_MS,
  logLevel: "info",
} as const;

describe("P11 parseGetArgs accepts", () => {
  test.each([
    ["defaults", ["a.txt", "--dns", DNS], defaults],
    [
      "every flag",
      [
        "a.txt",
        `--dns=${DNS}`,
        "--out=copy/b.txt",
        "--host=127.0.0.1",
        "--port=7900",
        "--timeout-ms=50",
        "--log-level=debug",
      ],
      { name: "a.txt", out: "copy/b.txt", dns, host: "127.0.0.1", port: 7900, timeoutMs: 50, logLevel: "debug" },
    ],
  ])("%s", (_name, args, options) => {
    expect<unknown>(parseGetArgs(args)).toEqual({ kind: "options", options });
  });
});

describe("P11 parseGetArgs rejects", () => {
  test.each([
    ["no name", ["--dns", DNS], "a file name is required"],
    ["two names", ["a.txt", "b.txt", "--dns", DNS], "expected one file name"],
    ["an empty name", ["", "--dns", DNS], "file name must not be empty"],
    ["no --dns", ["a.txt"], "--dns <ip:port> is required"],
    ["a --dns hostname", ["a.txt", "--dns", "localhost:7889"], "--dns must be ip:port"],
    ["a --dns this host", ["a.txt", "--dns", "0.0.0.0:7889"], "--dns must be ip:port"],
    ["an unknown flag", ["a.txt", "--dns", DNS, "--name", "b.txt"], "--name"],
    ["an empty --out", ["a.txt", "--dns", DNS, "--out="], "--out must not be empty"],
    ["an IPv6 --host", ["a.txt", "--dns", DNS, "--host", "::1"], "--host must be"],
    ["a port above 65535", ["a.txt", "--dns", DNS, "--port", "65536"], "--port must be"],
    ["a zero timeout", ["a.txt", "--dns", DNS, "--timeout-ms", "0"], "--timeout-ms must be"],
    ["a timeout setTimeout cannot hold", ["a.txt", "--dns", DNS, "--timeout-ms", "2147483648"], "--timeout-ms must be"],
    ["an unknown log level", ["a.txt", "--dns", DNS, "--log-level", "trace"], "--log-level must be"],
  ])("%s", (_name, args, message) => {
    expect(parseGetArgs(args)).toEqual({ kind: "error", message: expect.stringContaining(message) });
  });
});

describe("P11 dfs get", () => {
  test("--help shows its own help", async () => {
    const { io, out, err } = capture();

    expect(await run(["get", "--help"], io)).toBe(0);
    expect(out.join("\n")).toContain("Usage: dfs get");
    expect(err).toEqual([]);
  });

  test("a bad flag exits with a usage error", async () => {
    const { io, out, err } = capture();

    expect(await run(["get", "a.txt", "--dns", "nope"], io)).toBe(2);
    expect(err[0]).toStartWith("dfs get: --dns must be");
    expect(out).toEqual([]);
  });
});
