import { describe, expect, test } from "bun:test";

import { CombinedProcessor } from "../src/core/combined.ts";
import type { Input, Output, Processor } from "../src/core/processor.ts";

const STARTED: Input = { kind: "started", port: 7_000, now: 1_000 };

/** A processor that records every input and returns scripted outputs. */
class Part implements Processor {
  readonly inputs: Input[] = [];
  deadline: number | null = null;
  /** @param script Outputs to return for each input; none by default. */
  constructor(private readonly script: (input: Input) => Output[] = () => []) {}

  /** Record `input` and return the scripted outputs. */
  handle(input: Input): Output[] {
    this.inputs.push(input);
    return this.script(input);
  }

  /** The deadline a test has set, or `null` for none. */
  nextDeadline(): number | null {
    return this.deadline;
  }
}

/** A `log` output carrying `message`. */
const log = (message: string): Output => ({ kind: "log", level: "info", message });

describe("CombinedProcessor", () => {
  test("gives every part the same input and concatenates outputs in part order", () => {
    const storage = new Part(() => [log("storage first"), log("storage second")]);
    const role = new Part(() => [log("role")]);
    const combined = new CombinedProcessor([storage, role]);

    expect(combined.handle(STARTED)).toEqual([
      log("storage first"),
      log("storage second"),
      log("role"),
    ]);
    expect(storage.inputs[0]).toBe(STARTED);
    expect(role.inputs[0]).toBe(STARTED);
  });

  test("nextDeadline is the earliest part deadline", () => {
    const storage = new Part();
    storage.deadline = 5_000;
    const role = new Part();
    role.deadline = 3_000;

    expect(new CombinedProcessor([storage, role]).nextDeadline()).toBe(3_000);
  });

  test("nextDeadline ignores parts with no deadline", () => {
    const storage = new Part();
    const role = new Part();
    role.deadline = 3_000;

    expect(new CombinedProcessor([storage, role]).nextDeadline()).toBe(3_000);
  });

  test("nextDeadline is null when every part returns null", () => {
    expect(new CombinedProcessor([new Part(), new Part()]).nextDeadline()).toBeNull();
  });
});
