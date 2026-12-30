import { describe, expect, test } from "bun:test";

import { createClient } from "../src/client.ts";
import { DEFAULT_GET_TIMEOUT_MS, DEFAULT_PUT_TIMEOUT_MS } from "../src/core/client.ts";
import type { Input, Output, Processor } from "../src/core/processor.ts";
import { DEFAULT_STOP_GRACE_MS, NodeDriver } from "../src/driver/driver.ts";
import type { BlobStore, Server, Transport } from "../src/driver/platform.ts";
import type { NodeAddress } from "../src/types.ts";
import {
  createManualClock,
  createMemoryNetwork,
  createRecordingLogger,
  settle,
  type ManualClock,
} from "./memory-platform.ts";

const NODE_IP = "10.0.0.2";
const PEER: NodeAddress = { ip: "10.0.0.3", port: 7001 };
const OTHER: NodeAddress = { ip: "10.0.0.4", port: 7002 };
const BYTES = new Uint8Array([1, 2, 3]);

/**
 * A processor that records every input and answers from a script.
 *
 * `deadline` is what `nextDeadline()` returns; tests set it directly.
 */
class ScriptedProcessor implements Processor {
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

  /** Kinds of the inputs seen so far, in order. */
  get kinds(): string[] {
    return this.inputs.map((input) => input.kind);
  }
}

/** A `send` output carrying a fixed payload to `to`. */
const send = (to: NodeAddress): Output => ({ kind: "send", to, bytes: BYTES });

const WRITE_ID = 7;
const READ_ID = 3;
const BLOB_NAME = "notes.txt";
const BLOB = new Uint8Array([9, 8, 7]);

/** A `writeBlob` output for {@link WRITE_ID}, {@link BLOB_NAME} and {@link BLOB}. */
const writeBlob = (): Output => ({ kind: "writeBlob", writeId: WRITE_ID, name: BLOB_NAME, data: BLOB });

/** A `readBlob` output for {@link READ_ID} and {@link BLOB_NAME}. */
const readBlob = (): Output => ({ kind: "readBlob", readId: READ_ID, name: BLOB_NAME });

/** A `BlobStore` that records each write and read, settled by `write` and `read`. */
function recordingBlobStore(
  write: BlobStore["write"] = () => Promise.resolve(),
  read: BlobStore["read"] = () => Promise.resolve(BLOB),
) {
  const writes: { name: string; data: Uint8Array }[] = [];
  const reads: string[] = [];
  const blobStore: BlobStore = {
    async write(name, data) {
      writes.push({ name, data });
      await write(name, data);
    },
    async read(name) {
      reads.push(name);
      return read(name);
    },
    async has() {
      return false;
    },
  };
  return { blobStore, writes, reads };
}

/**
 * Build a driver on the memory platform.
 *
 * @param processor The processor under test.
 * @param wrap Optionally wrap the memory transport to inject behaviour.
 * @param blobStore Optional blob store; without it every `writeBlob` fails.
 */
function setup(
  processor: Processor,
  wrap: (inner: Transport) => Transport = (inner) => inner,
  blobStore?: BlobStore,
) {
  const network = createMemoryNetwork();
  const inner = network.createTransport(NODE_IP);
  const clock: ManualClock = createManualClock();
  const logger = createRecordingLogger();
  const driver = new NodeDriver(processor, wrap(inner), clock, logger, blobStore);
  return { network, clock, logger, driver };
}

/** A promise with its settlers, to hold a send, read or write open. */
function deferred<T = void>() {
  let resolve!: (value: T) => void;
  let reject!: (error: Error) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

/** A transport wrapper whose sends stay open until the test settles them. */
function holdSends() {
  const sends: ReturnType<typeof deferred<void>>[] = [];
  const wrap = (inner: Transport): Transport => ({
    listen: inner.listen,
    send() {
      const held = deferred();
      sends.push(held);
      return held.promise;
    },
  });
  return { sends, wrap };
}

/** Whether `promise` has resolved, after queued work has run. */
async function isResolved(promise: Promise<unknown>): Promise<boolean> {
  let resolved = false;
  void promise.then(() => {
    resolved = true;
  });
  await settle();
  return resolved;
}

describe("NodeDriver", () => {
  test("feeds started with the bound port before any frame", async () => {
    const processor = new ScriptedProcessor();
    const { driver } = setup(processor, (inner) => ({
      send: inner.send,
      // A frame lands while listen is still resolving.
      async listen(port, onFrame) {
        const server = await inner.listen(port, onFrame);
        onFrame(BYTES, PEER);
        return server;
      },
    }));

    await driver.start(0);

    expect(processor.kinds).toEqual(["started", "frame"]);
    expect(processor.inputs[0]).toMatchObject({ kind: "started", port: 41_000 });
    await driver.stop();
  });

  test("starts every send of one input without awaiting any", async () => {
    const processor = new ScriptedProcessor((input) =>
      input.kind === "started" ? [send(PEER), send(OTHER), send({ ip: "10.0.0.5", port: 7003 })] : [],
    );
    const started: NodeAddress[] = [];
    const { driver } = setup(processor, (inner) => ({
      listen: inner.listen,
      send(to) {
        started.push(to);
        return new Promise<void>(() => {}); // never settles
      },
    }));

    await driver.start(0);

    expect(started).toHaveLength(3);
    await driver.stop(0);
  });

  test("feeds sendFailed when a send is rejected", async () => {
    const processor = new ScriptedProcessor((input) =>
      input.kind === "started" ? [send(PEER), send(OTHER)] : [],
    );
    const { clock, driver } = setup(processor, (inner) => ({
      listen: inner.listen,
      send: (to) => (to.port === OTHER.port ? Promise.reject(new Error("refused")) : Promise.resolve()),
    }));

    await driver.start(0);
    await settle();

    expect(processor.inputs.slice(1)).toEqual([{ kind: "sendFailed", to: OTHER, now: clock.now() }]);
    await driver.stop();
  });

  test("calls BlobStore.write with the same name and bytes as a writeBlob output", async () => {
    const processor = new ScriptedProcessor((input) => (input.kind === "started" ? [writeBlob()] : []));
    const { blobStore, writes } = recordingBlobStore();
    const { driver } = setup(processor, undefined, blobStore);

    await driver.start(0);
    await settle();

    expect(writes).toEqual([{ name: BLOB_NAME, data: BLOB }]);
    await driver.stop();
  });

  test("feeds writeBlobResult with ok when a write resolves", async () => {
    const processor = new ScriptedProcessor((input) => (input.kind === "started" ? [writeBlob()] : []));
    const { blobStore } = recordingBlobStore();
    const { clock, driver } = setup(processor, undefined, blobStore);

    await driver.start(0);
    await settle();

    expect(processor.inputs.slice(1)).toEqual([
      { kind: "writeBlobResult", writeId: WRITE_ID, ok: true, now: clock.now() },
    ]);
    await driver.stop();
  });

  test("feeds writeBlobResult with the error text when a write rejects", async () => {
    const processor = new ScriptedProcessor((input) => (input.kind === "started" ? [writeBlob()] : []));
    const { blobStore } = recordingBlobStore(() => Promise.reject(new Error("disk full")));
    const { clock, driver } = setup(processor, undefined, blobStore);

    await driver.start(0);
    await settle();

    expect(processor.inputs.slice(1)).toEqual([
      { kind: "writeBlobResult", writeId: WRITE_ID, ok: false, error: "disk full", now: clock.now() },
    ]);
    await driver.stop();
  });

  test("feeds a failed writeBlobResult, never a throw, when no BlobStore is configured", async () => {
    const processor = new ScriptedProcessor((input) => (input.kind === "started" ? [writeBlob()] : []));
    const { clock, driver } = setup(processor);

    await driver.start(0);
    await settle();

    expect(processor.inputs.slice(1)).toEqual([
      { kind: "writeBlobResult", writeId: WRITE_ID, ok: false, error: "no blob store", now: clock.now() },
    ]);
    await driver.stop();
  });

  test("drops a writeBlobResult that settles after stop", async () => {
    let finish!: () => void;
    const pending = new Promise<void>((resolve) => {
      finish = resolve;
    });
    const processor = new ScriptedProcessor((input) => (input.kind === "started" ? [writeBlob()] : []));
    const { blobStore } = recordingBlobStore(() => pending);
    const { driver } = setup(processor, undefined, blobStore);

    await driver.start(0);
    await driver.stop(0);
    finish();
    await settle();

    expect(processor.kinds).toEqual(["started"]);
  });

  test("R1 calls BlobStore.read with the name of a readBlob output and feeds the bytes", async () => {
    const processor = new ScriptedProcessor((input) => (input.kind === "started" ? [readBlob()] : []));
    const { blobStore, reads } = recordingBlobStore();
    const { clock, driver } = setup(processor, undefined, blobStore);

    await driver.start(0);
    await settle();

    expect(reads).toEqual([BLOB_NAME]);
    expect(processor.inputs.slice(1)).toEqual([
      { kind: "readBlobResult", readId: READ_ID, ok: true, data: BLOB, now: clock.now() },
    ]);
    await driver.stop();
  });

  test("R1 feeds readBlobResult with the error text when a read rejects", async () => {
    const processor = new ScriptedProcessor((input) => (input.kind === "started" ? [readBlob()] : []));
    const { blobStore } = recordingBlobStore(undefined, () =>
      Promise.reject(new Error("no blob named notes.txt")),
    );
    const { clock, driver } = setup(processor, undefined, blobStore);

    await driver.start(0);
    await settle();

    expect(processor.inputs.slice(1)).toEqual([
      { kind: "readBlobResult", readId: READ_ID, ok: false, error: "no blob named notes.txt", now: clock.now() },
    ]);
    await driver.stop();
  });

  test("R1 feeds a failed readBlobResult, never a throw, when no BlobStore is configured", async () => {
    const processor = new ScriptedProcessor((input) => (input.kind === "started" ? [readBlob()] : []));
    const { clock, driver } = setup(processor);

    await driver.start(0);
    await settle();

    expect(processor.inputs.slice(1)).toEqual([
      { kind: "readBlobResult", readId: READ_ID, ok: false, error: "no blob store", now: clock.now() },
    ]);
    await driver.stop();
  });

  test("R1 drops a readBlobResult that settles after stop", async () => {
    let finish!: (data: Uint8Array) => void;
    const pending = new Promise<Uint8Array>((resolve) => {
      finish = resolve;
    });
    const processor = new ScriptedProcessor((input) => (input.kind === "started" ? [readBlob()] : []));
    const { blobStore } = recordingBlobStore(undefined, () => pending);
    const { driver } = setup(processor, undefined, blobStore);

    await driver.start(0);
    await driver.stop(0);
    finish(BLOB);
    await settle();

    expect(processor.kinds).toEqual(["started"]);
  });

  test("re-arms one timer from nextDeadline and feeds timeout when it passes", async () => {
    const processor = new ScriptedProcessor();
    const { clock, network, driver } = setup(processor);
    const start = clock.now();
    processor.deadline = start + 500;
    await driver.start(0);

    clock.advance(499);
    expect(processor.kinds).toEqual(["started"]);

    // A frame moves the deadline later; the earlier timer must not fire.
    processor.deadline = start + 2_000;
    const peer = network.createTransport(PEER.ip);
    await peer.listen(PEER.port, () => {});
    await peer.send({ ip: NODE_IP, port: 41_000 }, BYTES);
    await settle();
    clock.advance(1);
    expect(processor.kinds).toEqual(["started", "frame"]);

    processor.deadline = null;
    clock.advance(1_500);
    expect(processor.kinds).toEqual(["started", "frame", "timeout"]);
    expect(processor.inputs[2]).toEqual({ kind: "timeout", now: start + 2_000 });

    // No deadline left, so nothing is armed.
    clock.advance(10_000);
    expect(processor.kinds).toHaveLength(3);
    await driver.stop();
  });

  test("stop closes the listener and the timer, and is safe to call twice", async () => {
    const processor = new ScriptedProcessor();
    const { clock, network, driver } = setup(processor);
    processor.deadline = clock.now() + 100;
    await driver.start(0);
    const peer = network.createTransport(PEER.ip);
    await peer.listen(PEER.port, () => {});

    await driver.stop();
    await driver.stop();
    clock.advance(1_000);
    await peer.send({ ip: NODE_IP, port: 41_000 }, BYTES);
    await settle();

    expect(processor.kinds).toEqual(["started"]);
    // The port is free again.
    await network.createTransport(NODE_IP).listen(41_000, () => {});
  });

  test.each([
    ["D1", "writeBlob", writeBlob, "writeBlobResult"],
    ["D2", "readBlob", readBlob, "readBlobResult"],
  ] as const)("%s stop during a %s feeds its result and waits for the sends it triggers", async (_id, _name, output, result) => {
    const write = deferred();
    const read = deferred<Uint8Array>();
    const processor = new ScriptedProcessor((input) => {
      if (input.kind === "started") return [output()];
      return input.kind === result ? [send(PEER), send(OTHER)] : [];
    });
    const { blobStore } = recordingBlobStore(() => write.promise, () => read.promise);
    const { sends, wrap } = holdSends();
    const { clock, driver } = setup(processor, wrap, blobStore);

    await driver.start(0);
    const stopping = driver.stop();
    expect(await isResolved(stopping)).toBe(false);

    write.resolve();
    read.resolve(BLOB);
    expect(await isResolved(stopping)).toBe(false);
    expect(processor.kinds).toEqual(["started", result]);
    expect(sends).toHaveLength(2);

    sends[0]?.resolve();
    expect(await isResolved(stopping)).toBe(false);
    sends[1]?.resolve();
    expect(await isResolved(stopping)).toBe(true);
    // The grace timer went with the drain.
    expect(clock.armed()).toBe(0);
  });

  test("D3 stop waits for a send in flight, and a rejected send still feeds sendFailed", async () => {
    const processor = new ScriptedProcessor((input) => (input.kind === "started" ? [send(PEER)] : []));
    const { sends, wrap } = holdSends();
    const { driver } = setup(processor, wrap);

    await driver.start(0);
    const stopping = driver.stop();
    expect(await isResolved(stopping)).toBe(false);

    sends[0]?.reject(new Error("refused"));
    expect(await isResolved(stopping)).toBe(true);
    expect(processor.kinds).toEqual(["started", "sendFailed"]);
  });

  test("D4 a draining node ignores frames and timeouts, closes its listener and arms no timer", async () => {
    const processor = new ScriptedProcessor((input) => (input.kind === "started" ? [send(PEER), send(OTHER)] : []));
    const { sends, wrap } = holdSends();
    let deliver!: () => void;
    const { clock, network, driver } = setup(processor, (inner) => ({
      send: wrap(inner).send,
      listen(port, onFrame) {
        deliver = () => onFrame(BYTES, PEER);
        return inner.listen(port, onFrame);
      },
    }));
    processor.deadline = clock.now() + 100;

    await driver.start(0);
    const stopping = driver.stop();
    // Only the grace timer is left.
    expect(clock.armed()).toBe(1);
    await settle();
    await network.createTransport(NODE_IP).listen(41_000, () => {});

    deliver();
    sends[0]?.reject(new Error("refused"));
    await settle();
    // Handling that result must not arm the processor's timer again.
    expect(clock.armed()).toBe(1);
    clock.advance(1_000);
    expect(processor.kinds).toEqual(["started", "sendFailed"]);

    sends[1]?.resolve();
    await stopping;
    expect(clock.armed()).toBe(0);
  });

  test("D5 stop gives up after the grace period, warns once and drops later results", async () => {
    const write = deferred();
    const read = deferred<Uint8Array>();
    const processor = new ScriptedProcessor((input) =>
      input.kind === "started" ? [send(PEER), writeBlob(), readBlob()] : [],
    );
    const { blobStore } = recordingBlobStore(() => write.promise, () => read.promise);
    const { sends, wrap } = holdSends();
    const { clock, logger, driver } = setup(processor, wrap, blobStore);

    await driver.start(0);
    const stopping = driver.stop();
    expect(DEFAULT_STOP_GRACE_MS).toBe(10_000);
    clock.advance(DEFAULT_STOP_GRACE_MS - 1);
    expect(await isResolved(stopping)).toBe(false);
    clock.advance(1);
    expect(await isResolved(stopping)).toBe(true);

    write.resolve();
    read.resolve(BLOB);
    sends[0]?.reject(new Error("refused"));
    await settle();
    expect(processor.kinds).toEqual(["started"]);
    expect(logger.entries).toEqual([
      { level: "warn", message: "stop cut off unfinished work", meta: { writes: 1, reads: 1, sends: 1 } },
    ]);
  });

  test("D6 a stop output waits for a send listed after it and does not re-arm the timer", async () => {
    const processor = new ScriptedProcessor((input) =>
      input.kind === "started" ? [{ kind: "stop" }, send(PEER)] : [],
    );
    const { sends, wrap } = holdSends();
    const { clock, driver } = setup(processor, wrap);
    processor.deadline = clock.now() + 100;

    await driver.start(0);
    expect(await isResolved(driver.closed)).toBe(false);
    expect(clock.armed()).toBe(1);

    sends[0]?.resolve();
    expect(await isResolved(driver.closed)).toBe(true);
    expect(clock.armed()).toBe(0);
    expect(processor.kinds).toEqual(["started"]);
  });

  test("D7 stop(0) resolves without waiting and without a warning", async () => {
    const write = deferred();
    const processor = new ScriptedProcessor((input) => (input.kind === "started" ? [send(PEER), writeBlob()] : []));
    const { blobStore } = recordingBlobStore(() => write.promise);
    const { wrap } = holdSends();
    const { clock, logger, driver } = setup(processor, wrap, blobStore);

    await driver.start(0);
    const stopping = driver.stop(0);
    write.resolve();
    await stopping;

    expect(processor.kinds).toEqual(["started"]);
    expect(clock.armed()).toBe(0);
    expect(logger.entries).toEqual([]);
  });

  test.each([
    ["put", DEFAULT_PUT_TIMEOUT_MS],
    ["get", DEFAULT_GET_TIMEOUT_MS],
  ] as const)("D7 a failed %s returns at once, not after the grace period", async (call, timeoutMs) => {
    const network = createMemoryNetwork();
    const clock = createManualClock();
    const { wrap } = holdSends();
    const transport = wrap(network.createTransport(NODE_IP));
    const client = createClient({ dns: PEER, transport, clock, logger: createRecordingLogger() });

    const done = call === "put" ? client.put(BLOB_NAME, BLOB) : client.get(BLOB_NAME);
    const failure = done.then(() => "resolved", () => "rejected");
    await settle();
    clock.advance(timeoutMs);

    // The clock does not move again, so waiting for the open send would hang.
    expect(await failure).toBe("rejected");
    expect(clock.armed()).toBe(0);
  });

  test("D8 every stop call and closed resolve together, and a later stop(0) does not cut the drain", async () => {
    const processor = new ScriptedProcessor((input) => (input.kind === "started" ? [send(PEER)] : []));
    const { sends, wrap } = holdSends();
    const { driver } = setup(processor, wrap);

    await driver.start(0);
    const all = Promise.all([driver.stop(), driver.stop(0), driver.closed]);
    expect(await isResolved(all)).toBe(false);

    sends[0]?.resolve();
    expect(await isResolved(all)).toBe(true);
  });

  test("D8 stop while listen is still resolving closes the server", async () => {
    const gate = deferred();
    const processor = new ScriptedProcessor();
    const { network, driver } = setup(processor, (inner) => ({
      send: inner.send,
      async listen(port, onFrame) {
        await gate.promise;
        return inner.listen(port, onFrame);
      },
    }));

    const starting = driver.start(0);
    const stopping = driver.stop();
    expect(await isResolved(stopping)).toBe(false);

    gate.resolve();
    await Promise.all([starting, stopping, driver.stop()]);
    // A start after the stop binds nothing.
    await driver.start(0);

    expect(processor.kinds).toEqual([]);
    await network.createTransport(NODE_IP).listen(41_000, () => {});
  });

  test.each([Infinity, NaN, -1, 2 ** 31])("stop(%p) rejects with RangeError and leaves the node running", async (graceMs) => {
    const processor = new ScriptedProcessor();
    const { clock, network, driver } = setup(processor);
    processor.deadline = clock.now() + 100;
    await driver.start(0);

    await expect(driver.stop(graceMs)).rejects.toThrow(RangeError);

    // Still armed and still listening.
    expect(clock.armed()).toBe(1);
    await expect(network.createTransport(NODE_IP).listen(41_000, () => {})).rejects.toThrow("in use");
    // The largest delay a timer accepts is allowed.
    await driver.stop(2 ** 31 - 1);
  });

  test("a failed listener close warns, and the stop still resolves", async () => {
    const processor = new ScriptedProcessor();
    const { logger, driver } = setup(processor, (inner) => ({
      send: inner.send,
      async listen(port, onFrame) {
        const server = await inner.listen(port, onFrame);
        return { port: server.port, close: () => Promise.reject(new Error("boom")) };
      },
    }));

    await driver.start(0);
    await driver.stop();

    expect(logger.entries).toEqual([{ level: "warn", message: "listener close failed", meta: { error: "boom" } }]);
  });

  test("a listen that rejects during stop fails start and still resolves the stop", async () => {
    const listening = deferred<Server>();
    const processor = new ScriptedProcessor();
    const { logger, driver } = setup(processor, (inner) => ({ send: inner.send, listen: () => listening.promise }));

    const starting = driver.start(0);
    const stopping = driver.stop();
    listening.reject(new Error("port in use"));

    await expect(starting).rejects.toThrow("port in use");
    await stopping;
    expect(logger.entries).toEqual([]);
  });
});
