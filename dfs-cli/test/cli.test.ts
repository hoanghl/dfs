import { expect, test } from "bun:test";

import { run, VERSION } from "../src/cli.ts";
import type { Command, Io } from "../src/commands/command.ts";

function capture(): { io: Io; out: string[]; err: string[] } {
  const out: string[] = [];
  const err: string[] = [];
  return { io: { out: (line) => out.push(line), err: (line) => err.push(line) }, out, err };
}

const echo: Command = {
  name: "echo",
  summary: "print the arguments",
  run: (args, io) => {
    io.out(args.join(" "));
    return 0;
  },
};

const boom: Command = {
  name: "boom",
  summary: "always fails",
  run: () => {
    throw new Error("kaput");
  },
};

test("--version prints the version", async () => {
  const { io, out } = capture();

  expect(await run(["--version"], io, [])).toBe(0);
  expect(out).toEqual([VERSION]);
});

test("--help lists registered commands", async () => {
  const { io, out } = capture();

  expect(await run(["--help"], io, [echo])).toBe(0);
  expect(out.join("\n")).toContain("echo  print the arguments");
});

test("no arguments prints help and exits with usage error", async () => {
  const { io, out } = capture();

  expect(await run([], io, [])).toBe(2);
  expect(out.join("\n")).toContain("Usage: dfs");
});

test("an unknown command is a usage error", async () => {
  const { io, err } = capture();

  expect(await run(["nope"], io, [echo])).toBe(2);
  expect(err[0]).toBe("dfs: unknown command 'nope'");
});

test("a command receives the remaining arguments", async () => {
  const { io, out } = capture();

  expect(await run(["echo", "a", "b"], io, [echo])).toBe(0);
  expect(out).toEqual(["a b"]);
});

test("a throwing command exits with failure and reports the message", async () => {
  const { io, err } = capture();

  expect(await run(["boom"], io, [boom])).toBe(1);
  expect(err).toEqual(["dfs boom: kaput"]);
});
