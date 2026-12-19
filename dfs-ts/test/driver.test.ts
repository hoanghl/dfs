import { describe, expect, test } from "bun:test";

import type { Input, Output, Processor } from "../src/core/processor.ts";
import { NodeDriver } from "../src/driver/driver.ts";
import type { BlobStore, Transport } from "../src/driver/platform.ts";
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
    await driver.stop();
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
    await driver.stop();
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
    await driver.stop();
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
});
