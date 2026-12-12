/** `dfs serve` end to end: real processors, `NodeDriver` and TCP on loopback, stopped by a signal. */

import { afterEach, describe, expect, test } from "bun:test";

import { run } from "../src/cli.ts";
import { waitFor } from "./wait-for.ts";

const nodes: { stop: () => Promise<number> }[] = [];

afterEach(async () => {
  await Promise.all(nodes.splice(0).map((node) => node.stop()));
});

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

/** The address of a DNS node that has been started and stopped again, so nothing listens there. */
async function freeAddress(): Promise<{ port: number; address: string }> {
  const probe = start("--role", "dns", "--port", "0");
  const port = await probe.port();
  await probe.stop();
  return { port, address: `127.0.0.1:${port}` };
}

describe("dfs serve", () => {
  test("DNS, Master and Data join, heartbeat and stop cleanly", async () => {
    const dns = start("--role", "dns", "--port", "0");
    const at = `127.0.0.1:${await dns.port()}`;
    const master = start("--role", "master", "--dns", at, "--port", "0", "--heartbeat-ms", "20");
    await master.port();
    const data = start("--role", "data", "--dns", at, "--port", "0", "--retry-ms", "20");
    const dataPort = await data.port();

    await waitFor(() => master.logged('"role":"data"'));
    await waitFor(() => master.logged('master sent heartbeats {"count":1}'));

    expect(master.logged(`master recorded member {"address":{"ip":"127.0.0.1","port":${dataPort}},"role":"data"}`)).toBe(true);
    expect(await Promise.all([dns.stop(), master.stop(), data.stop()])).toEqual([0, 0, 0]);
  });

  test("a Data node started before the Master retries until it joins", async () => {
    const dns = start("--role", "dns", "--port", "0");
    const at = `127.0.0.1:${await dns.port()}`;
    const data = start("--role", "data", "--dns", at, "--port", "0", "--retry-ms", "20");
    await waitFor(() => data.logged("will retry"));

    const master = start("--role", "master", "--dns", at, "--port", "0");

    await waitFor(() => data.logged("data notified master"));
    await waitFor(() => master.logged('"role":"data"'));
  });

  test("a Master started before DNS warns that its notify failed", async () => {
    const { address } = await freeAddress();

    const master = start("--role", "master", "--dns", address, "--port", "0");

    await waitFor(() => master.logged("WARN send failed"));
    expect(await master.stop()).toBe(0);
  });

  test("a port already in use exits with failure", async () => {
    const first = start("--role", "dns", "--port", "0");
    const second = start("--role", "dns", "--port", String(await first.port()));

    expect(await second.exit).toBe(1);
    expect(second.lines.join("\n")).toMatch(/^dfs serve: .*(EADDRINUSE|in use)/);
  });

  test("a signal that is already aborted stops the node at once", async () => {
    const controller = new AbortController();
    controller.abort();

    const code = await run(["serve", "--role", "dns", "--host", "127.0.0.1", "--port", "0"], {
      out: () => {},
      err: () => {},
      signal: controller.signal,
    });

    expect(code).toBe(0);
  });
});
