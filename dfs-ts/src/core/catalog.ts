/**
 * File catalog: which nodes hold replicas of each file, and which node should hold one.
 *
 * State only, no I/O. Each name maps to an ordered replica set, and a node's
 * load is the number of recorded replicas it holds. Like Rust, only recorded
 * files count towards a node's load, so uploads placed but not yet
 * acknowledged can all go to the same node.
 */

import type { NodeAddress } from "../types.js";
import { memberKey } from "./cluster.js";

/** Name → ordered replica holders, with least-loaded placement. */
export class Catalog {
  private readonly holdersByName = new Map<string, NodeAddress[]>();

  /** Add `holder` as a replica of `name` once, keeping the order it was recorded in. */
  record(name: string, holder: NodeAddress): void {
    const holders = this.holdersByName.get(name);
    if (holders === undefined) {
      this.holdersByName.set(name, [holder]);
      return;
    }
    const key = memberKey(holder);
    if (!holders.some((existing) => memberKey(existing) === key)) holders.push(holder);
  }

  /** Replica holders of `name` in recorded order; `[]` when the file is unknown. */
  holders(name: string): NodeAddress[] {
    return [...(this.holdersByName.get(name) ?? [])];
  }

  /**
   * Pick the Data node that currently holds a recorded replica of `name`;
   * records nothing and never falls back to a non-holder.
   *
   * The first recorded holder that is still a candidate wins, keeping the
   * recorded order even when the candidate order differs. `null` when the file
   * is unknown or no recorded holder is a candidate.
   */
  holder(name: string, candidates: readonly NodeAddress[]): NodeAddress | null {
    return this.matchingHolder(this.holdersByName.get(name), candidates);
  }

  /**
   * Pick the node that should take an upload of `name`; records nothing.
   *
   * The first recorded holder that is still a candidate wins, so a re-upload
   * goes to a node that already holds the file. Otherwise the candidate
   * holding the fewest replicas wins, the first one on a tie. `null` when
   * there is no candidate.
   */
  place(name: string, candidates: readonly NodeAddress[]): NodeAddress | null {
    const holders = this.holdersByName.get(name);
    const match = this.matchingHolder(holders, candidates);
    if (match !== null) return match;
    return this.leastLoaded(candidates, holders);
  }

  /** First recorded holder in `holders` that is also a candidate, keeping recorded order. */
  private matchingHolder(
    holders: readonly NodeAddress[] | undefined,
    candidates: readonly NodeAddress[],
  ): NodeAddress | null {
    if (holders === undefined) return null;
    for (const holder of holders) {
      const key = memberKey(holder);
      const same = candidates.find((candidate) => memberKey(candidate) === key);
      if (same !== undefined) return same;
    }
    return null;
  }

  /**
   * Pick the least-loaded candidate that does not hold `name`; ties go to the
   * first candidate and `null` when every candidate holds it. Records nothing.
   */
  replicaTarget(name: string, candidates: readonly NodeAddress[]): NodeAddress | null {
    return this.leastLoaded(candidates, this.holdersByName.get(name));
  }

  /** Least-loaded candidate not in `holders`, or `null` when none remains. */
  private leastLoaded(
    candidates: readonly NodeAddress[],
    holders: readonly NodeAddress[] | undefined,
  ): NodeAddress | null {
    const loads = this.loads();
    const held = holders === undefined ? undefined : new Set(holders.map(memberKey));

    let best: NodeAddress | null = null;
    let fewest = Number.POSITIVE_INFINITY;
    for (const candidate of candidates) {
      const key = memberKey(candidate);
      if (held?.has(key)) continue;
      const count = loads.get(key) ?? 0;
      if (count < fewest) {
        best = candidate;
        fewest = count;
      }
    }
    return best;
  }

  /** Number of recorded replicas each node holds, keyed by `ip:port`. */
  private loads(): Map<string, number> {
    const counts = new Map<string, number>();
    for (const holders of this.holdersByName.values()) {
      for (const holder of holders) {
        const key = memberKey(holder);
        counts.set(key, (counts.get(key) ?? 0) + 1);
      }
    }
    return counts;
  }
}
