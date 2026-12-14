import { describe, expect, test } from "bun:test";

import { DEFAULT_PUT_TIMEOUT_MS } from "dfs-core";

import { run } from "../src/cli.ts";
import type { Io } from "../src/commands/command.ts";
import { parsePutArgs } from "../src/commands/put.ts";

const DNS = "192.168.0.133:7889";
const dns = { ip: "192.168.0.133", port: 7889 };

function capture(): { io: Io; out: string[]; err: string[] } {
  const out: string[] = [];
  const err: string[] = [];
  return { io: { out: (line) => out.push(line), err: (line) => err.push(line) }, out, err };
}

const defaults = {
  dns,
  host: "0.0.0.0",
  port: 0,
  timeoutMs: DEFAULT_PUT_TIMEOUT_MS,
  logLevel: "info",
} as const;

describe("parsePutArgs accepts", () => {
  test.each([
    ["defaults", ["a.txt", "--dns", DNS], { ...defaults, path: "a.txt", name: "a.txt" }],
    ["a name from a relative path", ["dir/sub/a.txt", "--dns", DNS], { ...defaults, path: "dir/sub/a.txt", name: "a.txt" }],
    ["a name from an absolute path", ["/tmp/x/a.txt", "--dns", DNS], { ...defaults, path: "/tmp/x/a.txt", name: "a.txt" }],
    [
      "every flag",
      [
        "a.txt",
        `--dns=${DNS}`,
        "--name=b.txt",
        "--host=127.0.0.1",
        "--port=7900",
        "--timeout-ms=50",
        "--log-level=debug",
      ],
      { dns, host: "127.0.0.1", port: 7900, timeoutMs: 50, logLevel: "debug", path: "a.txt", name: "b.txt" },
    ],
  ])("%s", (_name, args, options) => {
    expect<unknown>(parsePutArgs(args)).toEqual({ kind: "options", options });
  });
});

describe("parsePutArgs rejects", () => {
  test.each([
    ["no path", ["--dns", DNS], "a file path is required"],
    ["two paths", ["a.txt", "b.txt", "--dns", DNS], "expected one file path"],
    ["no --dns", ["a.txt"], "--dns <ip:port> is required"],
    ["a --dns hostname", ["a.txt", "--dns", "localhost:7889"], "--dns must be ip:port"],
    ["a --dns this host", ["a.txt", "--dns", "0.0.0.0:7889"], "--dns must be ip:port"],
    ["an unknown flag", ["a.txt", "--dns", DNS, "--data-dir", "./store"], "--data-dir"],
    ["an IPv6 --host", ["a.txt", "--dns", DNS, "--host", "::1"], "--host must be"],
    ["a port above 65535", ["a.txt", "--dns", DNS, "--port", "65536"], "--port must be"],
    ["a negative port", ["a.txt", "--dns", DNS, "--port=-1"], "--port must be"],
    ["a zero timeout", ["a.txt", "--dns", DNS, "--timeout-ms", "0"], "--timeout-ms must be"],
    ["a timeout setTimeout cannot hold", ["a.txt", "--dns", DNS, "--timeout-ms", "2147483648"], "--timeout-ms must be"],
    ["an unknown log level", ["a.txt", "--dns", DNS, "--log-level", "trace"], "--log-level must be"],
    ["an empty name", ["a.txt", "--dns", DNS, "--name="], "--name must not be empty"],
  ])("%s", (_name, args, message) => {
    expect(parsePutArgs(args)).toEqual({ kind: "error", message: expect.stringContaining(message) });
  });
});

describe("dfs put", () => {
  test("--help shows its own help", async () => {
    const { io, out, err } = capture();

    expect(await run(["put", "-h"], io)).toBe(0);
    expect(out.join("\n")).toContain("Usage: dfs put");
    expect(err).toEqual([]);
  });

  test("a bad flag exits with a usage error", async () => {
    const { io, out, err } = capture();

    expect(await run(["put", "a.txt", "--dns", "nope"], io)).toBe(2);
    expect(err[0]).toStartWith("dfs put: --dns must be");
    expect(out).toEqual([]);
  });
});
