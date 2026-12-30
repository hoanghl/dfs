/**
 * The app-facing client: one call per whole read or write.
 *
 * Each `put` or `get` runs its processor on a `NodeDriver` of its own,
 * listening on a free port until the call ends. Replies arrive on that port,
 * so calls running at the same time cannot take each other's.
 */

import { GetProcessor, PutProcessor, type GetOutcome, type PutOutcome } from "./core/client.js";
import type { Processor } from "./core/processor.js";
import { NodeDriver } from "./driver/driver.js";
import type { Clock, Logger, Transport } from "./driver/platform.js";
import type { NodeAddress } from "./types.js";

/** What a client needs to reach the cluster. */
export interface ClientOptions {
  /** DNS node that knows the Master. */
  readonly dns: NodeAddress;
  /** Must allow several listeners at once when calls overlap. */
  readonly transport: Transport;
  readonly clock: Clock;
  readonly logger: Logger;
  /** Longest wait for each reply, from 1 to 2147483647 ms; defaults to `DEFAULT_PUT_TIMEOUT_MS` or `DEFAULT_GET_TIMEOUT_MS`. */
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

  /**
   * Read `name` from the cluster. Resolves with a fresh copy of the file bytes
   * once the Data node sends them; the Master may log the read ack a moment
   * later. The Master records a file when a Data node acks the put, so a read
   * right after `put` may miss until that ack is processed.
   *
   * Rejects on an invalid name, no Master or Data holder, a reply naming
   * another file, a failed send, a reply that does not come in time, an
   * out-of-range timeout, or a port that cannot be bound. Nothing is retried.
   */
  get(name: string): Promise<Uint8Array>;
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
        await driver.stop(0);
      }
    },

    async get(name) {
      const get = new GetProcessor(options.dns, name, options.timeoutMs);
      let finish: (outcome: GetOutcome) => void = () => {};
      const finished = new Promise<GetOutcome>((resolve) => {
        finish = resolve;
      });
      // The driver reports nothing back, so watch the outcome after every input.
      const watched: Processor = {
        handle: (input) => {
          const outputs = get.handle(input);
          if (get.outcome !== null) finish(get.outcome);
          return outputs;
        },
        nextDeadline: () => get.nextDeadline(),
      };

      const driver = new NodeDriver(watched, options.transport, options.clock, options.logger);
      try {
        await driver.start(0);
        const outcome = await finished;
        if (!outcome.ok) throw new Error(`get ${JSON.stringify(name)} failed: ${outcome.error}`);
        return outcome.data;
      } finally {
        await driver.stop(0);
      }
    },
  };
}
