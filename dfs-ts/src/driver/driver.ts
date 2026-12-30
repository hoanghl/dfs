/**
 * The one place that runs a {@link Processor}: it owns the listener, the
 * timer, the sends and the blob reads and writes, and turns each of them into an input.
 *
 * Inputs are handled one at a time, in order. Sends and blob I/O start without
 * `await`, so one slow peer or disk never holds up the others; a rejected send
 * comes back as a `sendFailed` input, a settled write as a `writeBlobResult`
 * input and a settled read as a `readBlobResult` input.
 *
 * A stop closes the listener at once, then drains: results of writes, reads and
 * sends already started are still fed, until none is left or the grace period ends.
 */

import type { Input, Output, Processor } from "../core/processor.js";
import type { BlobStore, Clock, Logger, Server, Timer, Transport } from "./platform.js";

/** Longest a {@link NodeDriver.stop} waits for started work, in milliseconds. */
export const DEFAULT_STOP_GRACE_MS = 10_000;

/** Largest delay a platform timer accepts; above it, and for `NaN`, it fires almost at once. */
const MAX_GRACE_MS = 2_147_483_647;

/** The kinds of work a stop waits for. */
type Work = "writes" | "reads" | "sends";

/**
 * Runs one {@link Processor} on a transport and a clock.
 *
 * It is the only code that touches I/O: frames, timer expiry, failed sends and
 * settled reads and writes become inputs, and the processor's outputs become
 * log lines, sends and blob reads and writes.
 */
export class NodeDriver {
  /** Frames that arrived while `listen` was still resolving; fed after `started`. */
  private readonly early: Input[] = [];
  private ready = false;
  /** Set when a stop begins: frames and timeouts are ignored, no timer is armed. */
  private stopping = false;
  /** Set when the drain ends: every input is dropped. */
  private stopped = false;
  private timer: Timer | null = null;
  private server: Server | null = null;
  private listening: Promise<Server> | null = null;
  /** Work started and not yet settled with its result fed. */
  private readonly inFlight: Record<Work, number> = { writes: 0, reads: 0, sends: 0 };
  /** Ends a running drain; `null` when none is waiting. */
  private onIdle: (() => void) | null = null;
  private markClosed!: () => void;

  /** Resolves once a stop, from {@link stop} or a `stop` output, is complete. */
  readonly closed: Promise<void> = new Promise((resolve) => {
    this.markClosed = resolve;
  });

  /**
   * @param processor Role logic; receives every input, one at a time.
   * @param transport Where frames arrive from and sends go to.
   * @param clock Source of `now` for inputs and of the single timer.
   * @param logger Destination for `log` outputs.
   * @param blobStore Destination for `writeBlob` and `readBlob` outputs; without it every write and read fails.
   */
  constructor(
    private readonly processor: Processor,
    private readonly transport: Transport,
    private readonly clock: Clock,
    private readonly logger: Logger,
    private readonly blobStore?: BlobStore,
  ) {}

  /**
   * Bind `port`, feed `started` with the bound port, then deliver frames.
   *
   * Frames that arrive while `listen` is still resolving are held and fed
   * after `started`, so no frame ever precedes it. Resolves once startup is
   * done; the node keeps running on events until {@link stop}. After a stop it
   * does nothing.
   *
   * @param port Port to listen on; `0` lets the transport pick one.
   */
  async start(port: number): Promise<void> {
    if (this.stopping) return;
    this.listening = this.transport.listen(port, (bytes, peer) => {
      const input: Input = { kind: "frame", bytes, peer, now: this.clock.now() };
      if (this.ready) this.feed(input);
      else this.early.push(input);
    });
    const server = await this.listening;
    // A stop() that ran during listen closes the server; wait for that.
    if (this.stopping) return this.closed;
    this.server = server;
    this.ready = true;
    this.feed({ kind: "started", port: server.port, now: this.clock.now() });
    for (const input of this.early.splice(0)) this.feed(input);
  }

  /**
   * Stop the node: cancel the timer, close the listener, then wait for the
   * writes, reads and sends already started.
   *
   * While waiting, their results are still fed and the outputs carried out;
   * frames and timeouts are ignored. Work still unfinished after `graceMs` is
   * left behind and logged, and its result is dropped. Only the first call
   * sets the grace period; every call resolves with {@link closed}.
   *
   * @param graceMs Longest wait on the injected clock, from 0 to 2147483647 ms;
   * `0` does not wait. Outside that range the call rejects with a `RangeError`
   * and the node keeps running.
   */
  stop(graceMs: number = DEFAULT_STOP_GRACE_MS): Promise<void> {
    if (!Number.isFinite(graceMs) || graceMs < 0 || graceMs > MAX_GRACE_MS) {
      return Promise.reject(new RangeError(`graceMs must be between 0 and ${MAX_GRACE_MS}`));
    }
    if (!this.stopping) {
      this.stopping = true;
      this.timer?.cancel();
      this.timer = null;
      void Promise.all([this.closeListener(), this.drain(graceMs)]).then(() => this.markClosed());
    }
    return this.closed;
  }

  /** Close the listener, waiting first for a `listen` still resolving. */
  private async closeListener(): Promise<void> {
    // A rejected listen is reported by start(), and leaves nothing to close.
    const server = this.server ?? (await this.listening?.catch(() => null));
    try {
      await server?.close();
    } catch (error) {
      this.logger.warn("listener close failed", { error: error instanceof Error ? error.message : String(error) });
    }
  }

  /**
   * Resolve when no work is in flight or `graceMs` has passed, and from that
   * moment drop every input.
   */
  private drain(graceMs: number): Promise<void> {
    return new Promise((resolve) => {
      const end = () => {
        this.onIdle = null;
        this.stopped = true;
        resolve();
      };
      if (this.idle() || graceMs === 0) {
        end();
        return;
      }
      const grace = this.clock.after(graceMs, () => {
        this.logger.warn("stop cut off unfinished work", { ...this.inFlight });
        end();
      });
      this.onIdle = () => {
        grace.cancel();
        end();
      };
    });
  }

  private idle(): boolean {
    return this.inFlight.writes + this.inFlight.reads + this.inFlight.sends === 0;
  }

  /**
   * Count `work` as in flight until it settles. `work` must include feeding its
   * result, so the work that result starts is counted before this one ends.
   */
  private track(kind: Work, work: Promise<void>): void {
    this.inFlight[kind] += 1;
    void work.finally(() => {
      this.inFlight[kind] -= 1;
      if (this.idle()) this.onIdle?.();
    });
  }

  /**
   * Run one input through the processor, carry out its outputs, then re-arm
   * the timer, or stop if one of the outputs asked for it.
   *
   * Calls never nest, so inputs need no queue and are handled in the order
   * they arrive: {@link Transport} never calls `onFrame` from inside `send`,
   * and timer and send-failure callbacks always run later.
   */
  private feed(input: Input): void {
    if (this.stopped) return;
    if (this.stopping && (input.kind === "frame" || input.kind === "timeout")) return;
    const outputs = this.processor.handle(input);
    for (const output of outputs) this.execute(output);
    // Only now, so work listed after a `stop` output is started and counted first.
    if (outputs.some((output) => output.kind === "stop")) void this.stop();
    if (!this.stopping) this.rearmTimer();
  }

  /**
   * Carry out one processor output.
   *
   * A `log` goes to the logger. A `send` starts without `await`, so peers do
   * not wait on each other; a rejection comes back as a `sendFailed` input.
   * A `writeBlob` and a `readBlob` follow the same pattern and answer with a
   * `writeBlobResult` or a `readBlobResult` input. A `stop` is left to
   * {@link feed}.
   */
  private execute(output: Output): void {
    switch (output.kind) {
      case "log":
        this.logger[output.level](output.message, output.meta);
        return;
      case "send":
        this.track(
          "sends",
          this.transport.send(output.to, output.bytes).catch(() => {
            this.feed({ kind: "sendFailed", to: output.to, now: this.clock.now() });
          }),
        );
        return;
      case "writeBlob":
        this.writeBlob(output);
        return;
      case "readBlob":
        this.readBlob(output);
        return;
      case "stop":
        return;
    }
  }

  /**
   * Start one blob write without `await`; its result returns as `writeBlobResult`.
   *
   * With no `BlobStore`, a failure is fed on a later tick, so a processor sees
   * the same input whether the adapter is missing or the write itself fails.
   */
  private writeBlob(output: Extract<Output, { kind: "writeBlob" }>): void {
    if (this.blobStore === undefined) {
      const write = Promise.resolve().then(() => {
        this.feed({
          kind: "writeBlobResult",
          writeId: output.writeId,
          ok: false,
          error: "no blob store",
          now: this.clock.now(),
        });
      });
      this.track("writes", write);
      return;
    }
    const write = this.blobStore.write(output.name, output.data).then(
      () => {
        this.feed({ kind: "writeBlobResult", writeId: output.writeId, ok: true, now: this.clock.now() });
      },
      (error: unknown) => {
        this.feed({
          kind: "writeBlobResult",
          writeId: output.writeId,
          ok: false,
          error: error instanceof Error ? error.message : String(error),
          now: this.clock.now(),
        });
      },
    );
    this.track("writes", write);
  }

  /**
   * Start one blob read without `await`; its result returns as `readBlobResult`.
   *
   * With no `BlobStore`, a failure is fed on a later tick, so a processor sees
   * the same input whether the adapter is missing or the read itself fails.
   */
  private readBlob(output: Extract<Output, { kind: "readBlob" }>): void {
    if (this.blobStore === undefined) {
      const read = Promise.resolve().then(() => {
        this.feed({
          kind: "readBlobResult",
          readId: output.readId,
          ok: false,
          error: "no blob store",
          now: this.clock.now(),
        });
      });
      this.track("reads", read);
      return;
    }
    const read = this.blobStore.read(output.name).then(
      (data) => {
        this.feed({ kind: "readBlobResult", readId: output.readId, ok: true, data, now: this.clock.now() });
      },
      (error: unknown) => {
        this.feed({
          kind: "readBlobResult",
          readId: output.readId,
          ok: false,
          error: error instanceof Error ? error.message : String(error),
          now: this.clock.now(),
        });
      },
    );
    this.track("reads", read);
  }

  /**
   * Replace the pending timer with one for `processor.nextDeadline()`.
   *
   * No deadline means no timer. A deadline already past fires at once. When
   * the timer fires it feeds a `timeout` input.
   */
  private rearmTimer(): void {
    this.timer?.cancel();
    this.timer = null;
    const deadline = this.processor.nextDeadline();
    if (deadline === null) return;
    this.timer = this.clock.after(Math.max(0, deadline - this.clock.now()), () => {
      this.timer = null;
      this.feed({ kind: "timeout", now: this.clock.now() });
    });
  }
}
