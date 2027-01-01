/** `dfs serve` end to end: real processors, `NodeDriver` and TCP on loopback, stopped by a signal or packet 17. */

import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import net from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";

import type { BlobStore } from "dfs-core";

import { run } from "../src/cli.ts";
import type { Command, Io } from "../src/commands/command.ts";
import { createServeCommand } from "../src/commands/serve.ts";
import { nodePlatform, type Platform } from "../src/platform/node.ts";
import { waitFor } from "./wait-for.ts";

const HOST = "127.0.0.1";
const GRACEFUL_SHUTDOWN = Uint8Array.from([0x11, 0, 0, 0, 0]);

const nodes: { stop: () => Promise<number> }[] = [];
const roots: string[] = [];

afterEach(async () => {
  await Promise.all(nodes.splice(0).map((node) => node.stop()));
  await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true })));
});

function capture() {
  const out: string[] = [];
  const err: string[] = [];
  return { io: { out: (line: string) => out.push(line), err: (line: string) => err.push(line) }, out, err };
}

function track(
  runServe: (io: Io) => Promise<number>,
) {
  const lines: string[] = [];
  const controller = new AbortController();
  const push = (line: string) => lines.push(line);
  const exit = runServe({ out: push, err: push, signal: controller.signal });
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

/** Run `dfs serve` in process; `lines` collects its stdout and stderr. */
function start(...flags: string[]) {
  return track((io) =>
    run(["serve", ...flags, "--host", HOST, "--log-level", "debug"], io),
  );
}

/** Run one command directly, with its own platform. */
function startWith(command: Command, ...flags: string[]) {
  return track(async (io) =>
    command.run([...flags, "--host", HOST, "--log-level", "debug"], io),
  );
}

/** A fresh temporary directory, removed after the test. */
async function tempRoot(): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), "dfs-serve-"));
  roots.push(root);
  return root;
}

/** Sends one raw frame to `port` and waits for the connection to close. */
function sendFrame(port: number, frame: Uint8Array): Promise<void> {
  return new Promise((resolve, reject) => {
    const socket = net.createConnection({ host: HOST, port }, () => socket.end(frame));
    socket.once("error", reject);
    socket.once("close", () => resolve());
  });
}

/** True when nothing accepts a connection on `port`. */
function refuses(port: number): Promise<boolean> {
  return new Promise((resolve) => {
    const socket = net.createConnection({ host: HOST, port });
    socket.once("connect", () => {
      socket.destroy();
      resolve(false);
    });
    socket.once("error", () => resolve(true));
  });
}

/** A blob store whose write starts only after `release()`. */
function holdWrites(inner: BlobStore) {
  let enter!: () => void;
  const started = new Promise<void>((resolve) => {
    enter = resolve;
  });
  let open!: () => void;
  const gate = new Promise<void>((resolve) => {
    open = resolve;
  });
  const store: BlobStore = {
    async write(name, data) {
      enter();
      await gate;
      return inner.write(name, data);
    },
    read: (name) => inner.read(name),
    has: (name) => inner.has(name),
  };
  return { store, started, release: () => open() };
}

describe("dfs serve", () => {
  test("Data started first joins the Master, gets heartbeats and every role stops cleanly", async () => {
    const dns = start("--role", "dns", "--port", "0");
    const at = `127.0.0.1:${await dns.port()}`;
    const data = start("--role", "data", "--dns", at, "--ip", HOST, "--port", "0", "--retry-ms", "20");
    const dataPort = await data.port();
    await waitFor(() => data.logged("will retry"));
    const master = start("--role", "master", "--dns", at, "--port", "0", "--heartbeat-ms", "20");

    await waitFor(() => master.logged('"role":"data"'));
    await waitFor(() => master.logged('master sent heartbeats {"count":1}'));
    await waitFor(() => data.logged("data answered heartbeat"));
    await waitFor(() => master.logged("master refreshed member"));

    expect(master.logged(`master recorded member {"address":{"ip":"127.0.0.1","port":${dataPort}},"role":"data"}`)).toBe(true);
    expect(await Promise.all([dns.stop(), master.stop(), data.stop()])).toEqual([0, 0, 0]);
  });

  test("a port already in use exits with failure", async () => {
    const first = start("--role", "dns", "--port", "0");
    const second = start("--role", "dns", "--port", String(await first.port()));

    expect(await second.exit).toBe(1);
    expect(second.lines.join("\n")).toMatch(/^dfs serve: .*(EADDRINUSE|in use)/);
  });

  test("P19 GracefulShutdown over TCP stops DNS, Master and Data and closes their ports", async () => {
    const dns = start("--role", "dns", "--port", "0");
    const dnsPort = await dns.port();
    const at = `127.0.0.1:${dnsPort}`;
    const master = start("--role", "master", "--dns", at, "--port", "0");
    const masterPort = await master.port();
    const data = start("--role", "data", "--dns", at, "--ip", HOST, "--port", "0", "--data-dir", await tempRoot());
    const dataPort = await data.port();

    for (const [node, port] of [
      [dns, dnsPort],
      [master, masterPort],
      [data, dataPort],
    ] as const) {
      await sendFrame(port, GRACEFUL_SHUTDOWN);
      expect(await node.exit).toBe(0);
      expect(await refuses(port)).toBe(true);
    }
  });

  test("P20 an abort during an upload lets put exit 0 and the Master record the file", async () => {
    const root = await tempRoot();
    const bytes = Uint8Array.from({ length: 4096 }, (_, index) => (index * 17) % 256);
    const source = join(root, "source.bin");
    await writeFile(source, bytes);
    const dataDir = join(root, "store");
    const held = holdWrites(nodePlatform.createBlobStore(dataDir));
    const platform: Platform = { ...nodePlatform, createBlobStore: () => held.store };

    const dns = start("--role", "dns", "--port", "0");
    const at = `127.0.0.1:${await dns.port()}`;
    const master = start("--role", "master", "--dns", at, "--port", "0");
    const data = startWith(
      createServeCommand(platform),
      "--role",
      "data",
      "--dns",
      at,
      "--ip",
      HOST,
      "--port",
      "0",
      "--data-dir",
      dataDir,
    );
    const dataPort = await data.port();
    await waitFor(() => master.logged('master recorded member {"address":{"ip":"127.0.0.1","port":' + dataPort));

    const { io, out, err } = capture();
    const put = run(["put", source, "--dns", at, "--host", HOST], io);
    await held.started;
    let putDone = false;
    void put.then(() => {
      putDone = true;
    });
    const dataExit = data.stop();
    await Bun.sleep(20);
    expect(putDone).toBe(false);

    held.release();
    expect(await put).toBe(0);
    expect(out).toEqual([`dfs put: stored source.bin (${bytes.length} bytes) on 127.0.0.1:${dataPort}`]);
    expect(err.join("\n")).not.toContain("WARN");
    await waitFor(() => master.logged('master recorded file {"name":"source.bin"'));
    expect(await dataExit).toBe(0);
  });

  test("P21 GracefulShutdown during an upload lets put exit 0 and the Master record the file", async () => {
    const root = await tempRoot();
    const bytes = Uint8Array.from({ length: 4096 }, (_, index) => (index * 19) % 256);
    const source = join(root, "source.bin");
    await writeFile(source, bytes);
    const dataDir = join(root, "store");
    const held = holdWrites(nodePlatform.createBlobStore(dataDir));
    const platform: Platform = { ...nodePlatform, createBlobStore: () => held.store };

    const dns = start("--role", "dns", "--port", "0");
    const at = `127.0.0.1:${await dns.port()}`;
    const master = start("--role", "master", "--dns", at, "--port", "0");
    const data = startWith(
      createServeCommand(platform),
      "--role",
      "data",
      "--dns",
      at,
      "--ip",
      HOST,
      "--port",
      "0",
      "--data-dir",
      dataDir,
    );
    const dataPort = await data.port();
    await waitFor(() => master.logged('master recorded member {"address":{"ip":"127.0.0.1","port":' + dataPort));

    const { io, out, err } = capture();
    const put = run(["put", source, "--dns", at, "--host", HOST], io);
    await held.started;
    let putDone = false;
    void put.then(() => {
      putDone = true;
    });
    await sendFrame(dataPort, GRACEFUL_SHUTDOWN);
    await Bun.sleep(20);
    expect(putDone).toBe(false);

    held.release();
    expect(await put).toBe(0);
    expect(out).toEqual([`dfs put: stored source.bin (${bytes.length} bytes) on 127.0.0.1:${dataPort}`]);
    expect(err.join("\n")).not.toContain("WARN");
    await waitFor(() => master.logged('master recorded file {"name":"source.bin"'));
    expect(await data.exit).toBe(0);
  });

  test("P22 an idle node of each role exits 0 on abort well before the 10 s limit", async () => {
    const dns = start("--role", "dns", "--port", "0");
    const at = `127.0.0.1:${await dns.port()}`;
    const master = start("--role", "master", "--dns", at, "--port", "0");
    const data = start("--role", "data", "--dns", at, "--ip", HOST, "--port", "0", "--data-dir", await tempRoot());
    await Promise.all([master.port(), data.port()]);

    const started = Date.now();
    expect(await Promise.all([dns.stop(), master.stop(), data.stop()])).toEqual([0, 0, 0]);
    expect(Date.now() - started).toBeLessThan(2_000);
  });
});
