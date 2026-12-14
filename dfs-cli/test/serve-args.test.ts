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
    ["data defaults", ["--role", "data", "--dns", DNS, "--ip", "127.0.0.1"], { ...common, role: "data", port: 7888, dns, ip: "127.0.0.1", retryMs: 1_000, dataDir: "./data" }],
    [
      "every data flag",
      ["--role=data", `--dns=${DNS}`, "--ip=127.0.0.1", "--port=0", "--data-dir=./store", "--retry-ms=50", "--log-level=warn"],
      { role: "data", port: 0, host: "0.0.0.0", logLevel: "warn", dns, ip: "127.0.0.1", retryMs: 50, dataDir: "./store" },
    ],
    [
      "every master flag",
      ["--role=master", `--dns=${DNS}`, "--port", "0", "--host", "127.0.0.1", "--heartbeat-ms", "50", "--log-level", "debug"],
      { role: "master", port: 0, host: "127.0.0.1", logLevel: "debug", dns, heartbeatMs: 50 },
    ],
  ])("%s", (_name, args, options) => {
    expect<unknown>(parseServeArgs(args)).toEqual({ kind: "options", options });
  });
});

describe("parseServeArgs rejects", () => {
  test.each([
    ["the client role", ["--role", "client"], "got 'client'"],
    ["an unknown flag", ["--role", "dns", "--ip", "10.0.0.1"], "--ip"],
    ["master without --dns", ["--role", "master"], "--dns <ip:port> is required"],
    ["dns with --dns", ["--role", "dns", "--dns", DNS], "not accepted"],
    ["a --dns hostname", ["--role", "data", "--dns", "localhost:7889"], "--dns must be ip:port"],
    ["a --dns this host", ["--role", "data", "--dns", "0.0.0.0:7889"], "--dns must be ip:port"],
    ["a broadcast --dns", ["--role", "data", "--dns", "255.255.255.255:7889"], "--dns must be ip:port"],
    ["a multicast --dns", ["--role", "data", "--dns", "239.1.2.3:7889"], "--dns must be ip:port"],
    ["data without --ip", ["--role", "data", "--dns", DNS], "--ip <ipv4> is required"],
    ["an unroutable --ip", ["--role", "data", "--dns", DNS, "--ip", "0.0.0.0"], "--ip must be an IPv4 address"],
    ["--ip on a master", ["--role", "master", "--dns", DNS, "--ip", "127.0.0.1"], "data only"],
    ["--data-dir on a master", ["--role", "master", "--dns", DNS, "--data-dir", "./store"], "data only"],
    ["an empty --data-dir", ["--role", "data", "--dns", DNS, "--ip", "127.0.0.1", "--data-dir="], "--data-dir must be"],
    ["an IPv6 --host", ["--role", "dns", "--host", "::1"], "--host must be"],
    ["a port above 65535", ["--role", "dns", "--port", "65536"], "--port must be"],
    ["an unknown log level", ["--role", "dns", "--log-level", "trace"], "--log-level must be"],
    ["--retry-ms on a master", ["--role", "master", "--dns", DNS, "--retry-ms", "5"], "data only"],
    ["a delay setTimeout cannot hold", ["--role", "master", "--dns", DNS, "--heartbeat-ms", "2147483648"], "--heartbeat-ms must be"],
  ])("%s", (_name, args, message) => {
    expect(parseServeArgs(args)).toEqual({ kind: "error", message: expect.stringContaining(message) });
  });
});

describe("dfs serve", () => {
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
});
