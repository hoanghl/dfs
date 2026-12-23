/** Behavior `dfs put` and `dfs get` share: reply port, interruption and bad names. */

import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import type { Server } from "dfs-core";

import { run } from "../src/cli.ts";
import type { Io } from "../src/commands/command.ts";
import { createLogger } from "../src/platform/logger.ts";
import { createTcpTransport } from "../src/platform/tcp.ts";
import { waitFor } from "./wait-for.ts";

const servers: Server[] = [];
const roots: string[] = [];

afterEach(async () => {
  await Promise.all(servers.splice(0).map((server) => server.close()));
  await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true })));
});

function capture(signal?: AbortSignal): { io: Io; out: string[]; err: string[] } {
  const out: string[] = [];
  const err: string[] = [];
  return { io: { out: (line) => out.push(line), err: (line) => err.push(line), signal }, out, err };
}

/** A DNS stand-in that takes frames and never answers. */
async function silentDns() {
  const frames: Uint8Array[] = [];
  const tcp = createTcpTransport({ host: "127.0.0.1", logger: createLogger("error", () => {}) });
  const server = await tcp.transport.listen(0, (bytes) => frames.push(bytes));
  servers.push(server);
  return { at: `127.0.0.1:${server.port}`, port: server.port, frames };
}

/** The arguments of each command, run against `dns`. */
async function commands(dns: string): Promise<[string, string[]][]> {
  const root = await mkdtemp(join(tmpdir(), "dfs-call-"));
  roots.push(root);
  const source = join(root, "a.txt");
  await writeFile(source, "hello");
  const common = ["--dns", dns, "--host", "127.0.0.1", "--timeout-ms", "20000"];
  return [
    ["put", ["put", source, ...common]],
    ["get", ["get", "a.txt", "--out", join(root, "copy"), ...common]],
  ];
}

describe("dfs put and dfs get", () => {
  test("P16 --port is the port they listen on for replies", async () => {
    const dns = await silentDns();

    // The port is taken, so a command that uses it cannot bind.
    for (const [, args] of await commands(dns.at)) {
      const { io, err } = capture();
      expect(await run([...args, "--port", String(dns.port)], io)).toBe(1);
      expect(err.join("\n")).toContain("EADDRINUSE");
    }
    expect(dns.frames).toEqual([]);
  });

  test("P17 an abort while waiting for a reply exits 1", async () => {
    const dns = await silentDns();

    for (const [name, args] of await commands(dns.at)) {
      const controller = new AbortController();
      const { io, out, err } = capture(controller.signal);
      const seen = dns.frames.length;
      const exit = run(args, io);
      await waitFor(() => dns.frames.length > seen);
      controller.abort();

      expect(await exit).toBe(1);
      expect(err).toContain(`dfs ${name}: interrupted`);
      expect(out).toEqual([]);
    }
  });

  test("P18 an invalid file name is a usage error", async () => {
    const dns = await silentDns();
    const [[, put]] = (await commands(dns.at)) as [[string, string[]]];

    for (const args of [
      [...put, "--name", "dir/a.txt"],
      ["get", "dir/a.txt", "--dns", dns.at],
    ]) {
      const { io, err } = capture();
      expect(await run(args, io)).toBe(2);
      expect(err[0]).toContain("Invalid file name");
    }
    expect(dns.frames).toEqual([]);
  });
});
