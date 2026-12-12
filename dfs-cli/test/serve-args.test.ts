import { describe, expect, test } from "bun:test";

import { run } from "../src/cli.ts";
import type { Io } from "../src/commands/command.ts";
import { parseServeArgs } from "../src/commands/serve.ts";

const DNS = "192.168.0.133:7889";
const dns = { ip: "192.168.0.133", port: 7889 };
const common = { host: "0.0.0.0", logLevel: "info" } as const;

function capture(): { io: Io; out: string[]; err: string[] } {
  const out: string[] = [];
  const err: string[] = [];
  return { io: { out: (line) => out.push(line), err: (line) => err.push(line) }, out, err };
}

describe("parseServeArgs accepts", () => {
  test.each([
    ["dns defaults", ["--role", "dns"], { ...common, role: "dns", port: 7889 }],
    ["master defaults", ["--role", "master", "--dns", DNS], { ...common, role: "master", port: 7888, dns, heartbeatMs: 20_000 }],
    ["data defaults", ["--role", "data", "--dns", DNS], { ...common, role: "data", port: 7888, dns, retryMs: 1_000 }],
    ["a role in any case", ["--role", "DNS"], { ...common, role: "dns", port: 7889 }],
    [
      "every master flag",
      ["--role=master", `--dns=${DNS}`, "--port", "0", "--host", "127.0.0.1", "--heartbeat-ms", "50", "--log-level", "debug"],
      { role: "master", port: 0, host: "127.0.0.1", logLevel: "debug", dns, heartbeatMs: 50 },
    ],
    [
      "a data retry interval",
      ["--role", "data", "--dns", DNS, "--retry-ms", "250"],
      { ...common, role: "data", port: 7888, dns, retryMs: 250 },
    ],
  ])("%s", (_name, args, options) => {
    expect<unknown>(parseServeArgs(args)).toEqual({ kind: "options", options });
  });
});

describe("parseServeArgs rejects", () => {
  test.each([
    ["no role", [], "--role is required"],
    ["the client role", ["--role", "client"], "got 'client'"],
    ["an unknown flag", ["--role", "dns", "--ip", "10.0.0.1"], "--ip"],
    ["a flag without a value", ["--role"], "--role"],
    ["a positional argument", ["dns"], "dns"],
    ["master without --dns", ["--role", "master"], "--dns <ip:port> is required"],
    ["data without --dns", ["--role", "data"], "--dns <ip:port> is required"],
    ["dns with --dns", ["--role", "dns", "--dns", DNS], "not accepted"],
    ["a --dns without a port", ["--role", "data", "--dns", "10.0.0.1"], "--dns must be ip:port"],
    ["a --dns hostname", ["--role", "data", "--dns", "localhost:7889"], "--dns must be ip:port"],
    ["a --dns on port 0", ["--role", "data", "--dns", "10.0.0.1:0"], "--dns must be ip:port"],
    ["a --dns with two colons", ["--role", "data", "--dns", "::1:7889"], "--dns must be ip:port"],
    ["an IPv6 --host", ["--role", "dns", "--host", "::1"], "--host must be"],
    ["a port above 65535", ["--role", "dns", "--port", "65536"], "--port must be"],
    ["a port that is not a number", ["--role", "dns", "--port", "1e3"], "--port must be"],
    ["an unknown log level", ["--role", "dns", "--log-level", "trace"], "--log-level must be"],
    ["--retry-ms on a master", ["--role", "master", "--dns", DNS, "--retry-ms", "5"], "data only"],
    ["--heartbeat-ms on a data node", ["--role", "data", "--dns", DNS, "--heartbeat-ms", "5"], "master only"],
    ["a zero retry", ["--role", "data", "--dns", DNS, "--retry-ms", "0"], "--retry-ms must be"],
    ["a delay setTimeout cannot hold", ["--role", "master", "--dns", DNS, "--heartbeat-ms", "2147483648"], "--heartbeat-ms must be"],
  ])("%s", (_name, args, message) => {
    expect(parseServeArgs(args)).toEqual({ kind: "error", message: expect.stringContaining(message) });
  });
});

describe("dfs serve", () => {
  test("is listed in the top-level help", async () => {
    const { io, out } = capture();

    expect(await run(["--help"], io)).toBe(0);
    expect(out.join("\n")).toContain("serve  run a DNS, Master or Data node");
  });

  test("--help shows its own help", async () => {
    const { io, out, err } = capture();

    expect(await run(["serve", "-h"], io)).toBe(0);
    expect(out.join("\n")).toContain("Usage: dfs serve");
    expect(err).toEqual([]);
  });

  test("a bad flag exits with a usage error", async () => {
    const { io, out, err } = capture();

    expect(await run(["serve", "--role", "client"], io)).toBe(2);
    expect(err[0]).toStartWith("dfs serve: --role must be");
    expect(out).toEqual([]);
  });

  test("valid flags print the parsed options", async () => {
    const { io, out } = capture();

    expect(await run(["serve", "--role", "dns"], io)).toBe(0);
    expect(out[0]).toContain('"role":"dns"');
  });
});
