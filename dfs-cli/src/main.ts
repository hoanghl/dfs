#!/usr/bin/env bun
import { run } from "./cli.ts";

const code = await run(Bun.argv.slice(2), {
  out: (line) => console.log(line),
  err: (line) => console.error(line),
});

process.exit(code);
