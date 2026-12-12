#!/usr/bin/env bun
import { run } from "./cli.ts";

// `once`, so a second Ctrl+C still kills a node that does not stop.
const stop = new AbortController();
process.once("SIGINT", () => stop.abort());
process.once("SIGTERM", () => stop.abort());

const code = await run(Bun.argv.slice(2), {
  out: (line) => console.log(line),
  err: (line) => console.error(line),
  signal: stop.signal,
});

process.exit(code);
