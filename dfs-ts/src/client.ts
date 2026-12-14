/**
 * The app-facing client: one call per whole write.
 *
 * Each `put` runs a `PutProcessor` on a `NodeDriver` of its own, listening on a
 * free port until the write ends. Replies arrive on that port, so puts running
 * at the same time cannot take each other's.
 */

import { PutProcessor, type PutOutcome } from "./core/client.js";
import type { Processor } from "./core/processor.js";
import { NodeDriver } from "./driver/driver.js";
import type { Clock, Logger, Transport } from "./driver/platform.js";
import type { NodeAddress } from "./types.js";

/** What a client needs to reach the cluster. */
export interface ClientOptions {
  /** DNS node that knows the Master. */
  readonly dns: NodeAddress;
  /** Must allow several listeners at once when puts overlap. */
  readonly transport: Transport;
  readonly clock: Clock;
  readonly logger: Logger;
  /** Longest wait for each reply; defaults to `DEFAULT_PUT_TIMEOUT_MS`. */
  readonly timeoutMs?: number;
}

export interface Client {
  /**
   * Store `data` under `name`. Resolves once the Data node has stored it; the
   * Master may record it a moment later. `data` must not change until then.
   *
   * Rejects on an invalid name, empty data, no Master or Data node, a failed
   * send, a reply that does not come in time, or a port that cannot be bound.
   * After a timeout the file may still have been stored.
   */
  put(name: string, data: Uint8Array): Promise<void>;
}

/** Build a client; it opens nothing until a call. */
export function createClient(options: ClientOptions): Client {
  return {
    async put(name, data) {
      const put = new PutProcessor(options.dns, name, data, options.timeoutMs);
      let finish: (outcome: PutOutcome) => void = () => {};
      const finished = new Promise<PutOutcome>((resolve) => {
        finish = resolve;
      });
      // The driver reports nothing back, so watch the outcome after every input.
      const watched: Processor = {
        handle: (input) => {
          const outputs = put.handle(input);
          if (put.outcome !== null) finish(put.outcome);
          return outputs;
        },
        nextDeadline: () => put.nextDeadline(),
      };

      const driver = new NodeDriver(watched, options.transport, options.clock, options.logger);
      try {
        await driver.start(0);
        const outcome = await finished;
        if (!outcome.ok) throw new Error(`put ${JSON.stringify(name)} failed: ${outcome.error}`);
      } finally {
        await driver.stop();
      }
    },
  };
}
