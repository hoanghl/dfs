/**
 * File catalog: which node holds each file, and which node should take one.
 *
 * State only, no I/O. One holder per name; replica sets arrive with M1.4. Like
 * Rust, only recorded files count towards a node's load, so uploads placed but
 * not yet acknowledged can all go to the same node.
 */

import type { NodeAddress } from "../types.js";
import { memberKey } from "./cluster.js";

/** Name → holder map with least-loaded placement. */
export class Catalog {
  private readonly holders = new Map<string, NodeAddress>();

  /** Set the holder of `name`, replacing any previous one. */
  record(name: string, holder: NodeAddress): void {
    this.holders.set(name, holder);
  }

  /** Node holding `name`, or `undefined` when the file is unknown. */
  holder(name: string): NodeAddress | undefined {
    return this.holders.get(name);
  }

  /**
   * Pick the node that should take an upload of `name`; records nothing.
   *
   * The current holder wins when it is a candidate, so a re-upload leaves no
   * stale copy behind. Otherwise the candidate holding the fewest files wins,
   * the first one on a tie. `null` when there is no candidate.
   */
  place(name: string, candidates: readonly NodeAddress[]): NodeAddress | null {
    const current = this.holders.get(name);
    if (current !== undefined) {
      const key = memberKey(current);
      const same = candidates.find((candidate) => memberKey(candidate) === key);
      if (same !== undefined) return same;
    }

    const counts = new Map<string, number>();
    for (const holder of this.holders.values()) {
      const key = memberKey(holder);
      counts.set(key, (counts.get(key) ?? 0) + 1);
    }

    let best: NodeAddress | null = null;
    let fewest = Number.POSITIVE_INFINITY;
    for (const candidate of candidates) {
      const count = counts.get(memberKey(candidate)) ?? 0;
      if (count < fewest) {
        best = candidate;
        fewest = count;
      }
    }
    return best;
  }
}
