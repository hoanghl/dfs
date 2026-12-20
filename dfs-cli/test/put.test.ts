/** `dfs put` end to end: real processors, `NodeDriver` and TCP on loopback. */

import { afterEach, describe, expect, test } from "bun:test";
import { existsSync } from "node:fs";
import { mkdtemp, open, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import type { Server } from "dfs-core";

import { run } from "../src/cli.ts";
import type { Io } from "../src/commands/command.ts";
import { createLogger } from "../src/platform/logger.ts";
import { createTcpTransport, DEFAULT_MAX_FRAME_BYTES } from "../src/platform/tcp.ts";
import { waitFor } from "./wait-for.ts";

const nodes: { stop: () => Promise<number> }[] = [];
const servers: Server[] = [];
const roots: string[] = [];

afterEach(async () => {
  await Promise.all(nodes.splice(0).map((node) => node.stop()));
  await Promise.all(servers.splice(0).map((server) => server.close()));
  await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true })));
});

function capture(): { io: Io; out: string[]; err: string[] } {
  const out: string[] = [];
  const err: string[] = [];
  return { io: { out: (line) => out.push(line), err: (line) => err.push(line) }, out, err };
}

/** Run `dfs serve` in process; `lines` collects its stdout and stderr. */
function start(...flags: string[]) {
  const lines: string[] = [];
  const controller = new AbortController();
  const push = (line: string) => lines.push(line);
  const exit = run(["serve", ...flags, "--host", "127.0.0.1", "--log-level", "debug"], {
    out: push,
    err: push,
    signal: controller.signal,
  });
  const node = {
    lines,
    exit,
    stop: () => {
      controller.abort();
      return exit;
    },
    logged: (text: string) => lines.some((line) => line.includes(text)),
    /** The bound port from the startup line. */
    port: async () => {
      const pattern = /listening on 127\.0\.0\.1:(\d+)/;
      await waitFor(() => lines.some((line) => pattern.test(line)));
      return Number(lines.join("\n").match(pattern)?.[1]);
    },
  };
  nodes.push(node);
  return node;
}

/** A fresh temporary directory, removed after the test. */
async function tempRoot(): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), "dfs-put-"));
  roots.push(root);
  return root;
}

describe("dfs put", () => {
  test("P3 stores the source bytes in the Data node's data directory", async () => {
    const root = await tempRoot();
    const bytes = Uint8Array.from({ length: 4096 }, (_, index) => (index * 31) % 256);
    const source = join(root, "source.bin");
    const dataDir = join(root, "store");
    await writeFile(source, bytes);

    const dns = start("--role", "dns", "--port", "0");
    const at = `127.0.0.1:${await dns.port()}`;
    const master = start("--role", "master", "--dns", at, "--port", "0");
    const data = start("--role", "data", "--dns", at, "--ip", "127.0.0.1", "--port", "0", "--data-dir", dataDir);
    const dataPort = await data.port();
    await waitFor(() => master.logged('master recorded member {"address":{"ip":"127.0.0.1","port":' + dataPort));

    const { io, out, err } = capture();
    expect(await run(["put", source, "--dns", at, "--host", "127.0.0.1"], io)).toBe(0);

    expect(out).toEqual([`dfs put: stored source.bin (${bytes.length} bytes) on 127.0.0.1:${dataPort}`]);
    // Info logs share stderr; nothing should have gone wrong.
    expect(err.join("\n")).not.toContain("WARN");
    expect(Array.from(await readFile(join(dataDir, "source.bin")))).toEqual([...bytes]);
  });

  test("P4 a file over the frame cap exits 1 without sending a frame", async () => {
    const source = join(await tempRoot(), "big.bin");
    const file = await open(source, "w");
    await file.truncate(DEFAULT_MAX_FRAME_BYTES + 1);
    await file.close();

    const frames: Uint8Array[] = [];
    const tcp = createTcpTransport({ host: "127.0.0.1", logger: createLogger("error", () => {}) });
    const server = await tcp.transport.listen(0, (bytes) => frames.push(bytes));
    servers.push(server);

    const { io, out, err } = capture();
    expect(await run(["put", source, "--dns", `127.0.0.1:${server.port}`, "--host", "127.0.0.1"], io)).toBe(1);

    expect(err.join("\n")).toContain("frame limit");
    expect(out).toEqual([]);
    expect(frames).toEqual([]);
  });

  test("P5 no Data node exits 1 with 'no data node'", async () => {
    const source = join(await tempRoot(), "a.txt");
    await writeFile(source, "hello");

    const dns = start("--role", "dns", "--port", "0");
    const at = `127.0.0.1:${await dns.port()}`;
    start("--role", "master", "--dns", at, "--port", "0");

    // DNS learns the Master through Notify, so the first put may still see none.
    let code = 1;
    let err: string[] = [];
    const deadline = Date.now() + 3_000;
    for (;;) {
      const captured = capture();
      code = await run(["put", source, "--dns", at, "--host", "127.0.0.1"], captured.io);
      err = captured.err;
      if (err.join("\n").includes("no data node")) break;
      if (Date.now() > deadline) throw new Error(`put never reported no data node: ${err.join("\n")}`);
      await Bun.sleep(20);
    }

    expect(code).toBe(1);
    expect(err.join("\n")).toContain("no data node");
  });

  test("P6 two Data nodes on 127.0.0.1 both hold the source bytes", async () => {
    const root = await tempRoot();
    const bytes = Uint8Array.from({ length: 4096 }, (_, index) => (index * 37) % 256);
    const source = join(root, "source.bin");
    const firstDir = join(root, "store-a");
    const secondDir = join(root, "store-b");
    await writeFile(source, bytes);

    const dns = start("--role", "dns", "--port", "0");
    const at = `127.0.0.1:${await dns.port()}`;
    const master = start("--role", "master", "--dns", at, "--port", "0");
    const first = start("--role", "data", "--dns", at, "--ip", "127.0.0.1", "--port", "0", "--data-dir", firstDir);
    const second = start("--role", "data", "--dns", at, "--ip", "127.0.0.1", "--port", "0", "--data-dir", secondDir);
    const firstPort = await first.port();
    const secondPort = await second.port();
    await waitFor(() => master.logged('master recorded member {"address":{"ip":"127.0.0.1","port":' + firstPort));
    await waitFor(() => master.logged('master recorded member {"address":{"ip":"127.0.0.1","port":' + secondPort));

    const { io, out, err } = capture();
    expect(await run(["put", source, "--dns", at, "--host", "127.0.0.1"], io)).toBe(0);

    expect(out).toHaveLength(1);
    expect(out[0]).toMatch(new RegExp(`^dfs put: stored source\\.bin \\(${bytes.length} bytes\\) on 127\\.0\\.0\\.1:(?:${firstPort}|${secondPort})$`));
    expect(err.join("\n")).not.toContain("WARN");
    // The replica lands after `put` resolves, so wait for the second copy.
    await waitFor(() => existsSync(join(firstDir, "source.bin")) && existsSync(join(secondDir, "source.bin")));
    expect(Array.from(await readFile(join(firstDir, "source.bin")))).toEqual([...bytes]);
    expect(Array.from(await readFile(join(secondDir, "source.bin")))).toEqual([...bytes]);
  });

  test("P7 one Data node stores the file in its own directory only", async () => {
    const root = await tempRoot();
    const bytes = Uint8Array.from({ length: 1024 }, (_, index) => (index * 13) % 256);
    const source = join(root, "source.bin");
    const dataDir = join(root, "store");
    await writeFile(source, bytes);

    const dns = start("--role", "dns", "--port", "0");
    const at = `127.0.0.1:${await dns.port()}`;
    const master = start("--role", "master", "--dns", at, "--port", "0");
    const data = start("--role", "data", "--dns", at, "--ip", "127.0.0.1", "--port", "0", "--data-dir", dataDir);
    const dataPort = await data.port();
    await waitFor(() => master.logged('master recorded member {"address":{"ip":"127.0.0.1","port":' + dataPort));

    const { io, out, err } = capture();
    expect(await run(["put", source, "--dns", at, "--host", "127.0.0.1"], io)).toBe(0);

    expect(out).toEqual([`dfs put: stored source.bin (${bytes.length} bytes) on 127.0.0.1:${dataPort}`]);
    expect(err.join("\n")).not.toContain("WARN");
    expect(Array.from(await readFile(join(dataDir, "source.bin")))).toEqual([...bytes]);
    expect(await readdir(dataDir)).toEqual(["source.bin"]);
  });
});
