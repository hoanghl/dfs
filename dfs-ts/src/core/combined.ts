/**
 * Runs several processors as one, so a node can carry more than one role.
 *
 * Every part receives the same input and the outputs are concatenated in part
 * order; the earliest deadline wins, so no part's timer waits on another.
 * Parts share no state: each keeps its own, and an input a part does not own
 * is simply ignored by that part.
 */

import type { Input, Output, Processor } from "./processor.js";

/** A processor made of other processors, such as Storage + Master or Storage + Data. */
export class CombinedProcessor implements Processor {
  /** @param parts Processors to run, in the order their outputs are kept. */
  constructor(private readonly parts: readonly Processor[]) {}

  /** Give `input` to every part and concatenate their outputs in part order. */
  handle(input: Input): Output[] {
    const outputs: Output[] = [];
    for (const part of this.parts) outputs.push(...part.handle(input));
    return outputs;
  }

  /** The earliest non-null part deadline, or `null` when every part returns `null`. */
  nextDeadline(): number | null {
    let earliest: number | null = null;
    for (const part of this.parts) {
      const deadline = part.nextDeadline();
      if (deadline !== null && (earliest === null || deadline < earliest)) {
        earliest = deadline;
      }
    }
    return earliest;
  }
}
