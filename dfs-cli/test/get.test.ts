/** `dfs get` end to end: real processors, `NodeDriver` and TCP on loopback. */

import { afterEach, describe, expect, test } from "bun:test";
import { existsSync } from "node:fs";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { run } from "../src/cli.ts";
import type { Io } from "../src/commands/command.ts";
import { waitFor } from "./wait-for.ts";

const nodes: { stop: () => Promise<number> }[] = [];
const roots: string[] = [];

afterEach(async () => {
  await Promise.all(nodes.splice(0).map((node) => node.stop()));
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
  const root = await mkdtemp(join(tmpdir(), "dfs-get-"));
  roots.push(root);
  return root;
}

/** DNS, Master and `count` Data nodes under `root`, returned once the Master knows them all. */
async function cluster(root: string, count: number) {
  const dns = start("--role", "dns", "--port", "0");
  const at = `127.0.0.1:${await dns.port()}`;
  const master = start("--role", "master", "--dns", at, "--port", "0");
  const dataPorts: number[] = [];
  for (let index = 0; index < count; index++) {
    const dir = join(root, `store-${index}`);
    const data = start("--role", "data", "--dns", at, "--ip", "127.0.0.1", "--port", "0", "--data-dir", dir);
    const port = await data.port();
    await waitFor(() => master.logged(`master recorded member {"address":{"ip":"127.0.0.1","port":${port}`));
    dataPorts.push(port);
  }
  return { at, master, dataPorts };
}

/** `dfs put` `source`, then wait until the Master can name a holder for it. */
async function store(source: string, name: string, nodesOf: Awaited<ReturnType<typeof cluster>>) {
  const { io, err } = capture();
  const code = await run(["put", source, "--dns", nodesOf.at, "--host", "127.0.0.1"], io);
  if (code !== 0) throw new Error(`put failed: ${err.join("\n")}`);
  await waitFor(() => nodesOf.master.logged(`master recorded file {"name":"${name}"`));
}

describe("dfs get", () => {
  test("P8 reads back what dfs put stored on two Data nodes", async () => {
    const root = await tempRoot();
    const bytes = Uint8Array.from({ length: 4096 }, (_, index) => (index * 31) % 256);
    const source = join(root, "source.bin");
    const target = join(root, "copy.bin");
    await writeFile(source, bytes);
    const nodesOf = await cluster(root, 2);
    await store(source, "source.bin", nodesOf);

    const { io, out, err } = capture();
    const code = await run(["get", "source.bin", "--dns", nodesOf.at, "--host", "127.0.0.1", "--out", target], io);

    expect(code).toBe(0);
    expect(out).toHaveLength(1);
    const line = `^dfs get: read source\\.bin \\(4096 bytes\\) from 127\\.0\\.0\\.1:(?:${nodesOf.dataPorts.join("|")}) to `;
    expect(out[0]).toMatch(new RegExp(line));
    expect(out[0]).toEndWith(` to ${target}`);
    expect(err.join("\n")).not.toContain("WARN");
    expect(Array.from(await readFile(target))).toEqual([...bytes]);
  });

  test("P9 bytes holding the '||' separator come back unchanged", async () => {
    const root = await tempRoot();
    const bytes = Uint8Array.from([0x7c, 0x7c, 0x00, 0xff, 0x7c, 0x7c, 0x61, 0x7c]);
    const source = join(root, "pipes.bin");
    const target = join(root, "copy.bin");
    await writeFile(source, bytes);
    const nodesOf = await cluster(root, 1);
    await store(source, "pipes.bin", nodesOf);

    const { io, out } = capture();
    const code = await run(["get", "pipes.bin", "--dns", nodesOf.at, "--host", "127.0.0.1", "--out", target], io);

    expect(code).toBe(0);
    expect(out).toEqual([`dfs get: read pipes.bin (8 bytes) from 127.0.0.1:${nodesOf.dataPorts[0]} to ${target}`]);
    expect(Array.from(await readFile(target))).toEqual([...bytes]);

    const unwritable = capture();
    const missing = join(root, "no-such-dir", "copy.bin");
    expect(
      await run(["get", "pipes.bin", "--dns", nodesOf.at, "--host", "127.0.0.1", "--out", missing], unwritable.io),
    ).toBe(1);
    expect(unwritable.err.join("\n")).toContain(`dfs get: cannot write '${missing}'`);
    expect(unwritable.out).toEqual([]);
  });

  test("P10 an unknown file exits 1 and creates no output", async () => {
    const root = await tempRoot();
    const target = join(root, "copy.bin");
    const nodesOf = await cluster(root, 1);

    const { io, out, err } = capture();
    const code = await run(["get", "nope.bin", "--dns", nodesOf.at, "--host", "127.0.0.1", "--out", target], io);

    expect(code).toBe(1);
    expect(err.join("\n")).toContain("no data node");
    expect(out).toEqual([]);
    expect(existsSync(target)).toBe(false);
  });
});
