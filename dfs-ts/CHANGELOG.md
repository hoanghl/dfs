# Changelog

## 0.1.5 — 2026-12-31

- Codec for `GracefulShutdown` (17): an empty payload, and any payload bytes return a `ProtocolError` value.
- `NodeDriver.stop(graceMs)` finishes started work: it closes the listener, ignores new frames and timeouts, and keeps feeding write, read and send results until none is left or `graceMs` (default `DEFAULT_STOP_GRACE_MS` = 10 s) has passed; `0` does not wait. New `closed` promise, and a new `stop` output lets a processor ask for the same. A `stop()` can now take up to the grace period, so pass `0` to return at once, as `put` and `get` do. `start` after `stop` no longer binds the port. `stop` rejects with `RangeError` outside 0 to 2147483647 ms. A failed listener close is now logged at `warn` and the stop resolves, where `stop()` used to reject. `Transport` adapters must keep `send` working after the listener closes, and must settle `listen` and `close`.
- `DnsProcessor`, `MasterProcessor` and `DataProcessor` stop on `GracefulShutdown`: each logs at `info` and returns a `stop` output, so the node finishes started work and then `closed` resolves. A combined Data node asks once, and a running `put` or `get` ignores the packet. Unlike Rust, DNS stops too. The packet has no sender check, so anyone who can reach the port can stop the node, and the Master is not told: it keeps choosing a stopped Data node until M2.2. End-to-end shutdown test on the memory network (`test/shutdown.test.ts`); README status is M1.6.

## 0.1.4 — 2026-12-22

- `createClient(...).get(name)` reads a file: asks DNS for the Master, asks the Master for a recorded holder, requests the file and returns a fresh copy of its bytes on its own listener; it rejects on an invalid name, no Master or holder, a reply for another file, a failed send, an out-of-range `timeoutMs` or a timeout (default `DEFAULT_GET_TIMEOUT_MS` = 30 s), and nothing is retried. This adds a required `get` member to the `Client` interface, and `put` now also rejects an out-of-range `timeoutMs`. `get` requires 0.1.4 nodes: 0.1.3 Masters ignore read requests, so it times out until they are upgraded. End-to-end read test on the memory network (`test/read.test.ts`); README status is M1.5.
- `MasterProcessor` routes reads through `Catalog.holder(name, candidates)`, which returns the first recorded holder still in the Data members or `null`; read requests get `ResponseNodeIp(holder)` (never a fallback placement), and a Data node's read `ClientRequestAck` is logged only without recording a holder or starting replication.
- `StorageProcessor` serves client reads: a read `RequestFromClient` asks for the local blob, then a successful read sends `DataNodeSendData` to the client's payload address and `ClientRequestAck(read)` to the Master. A failed or empty read logs an error instead of throwing and sends nothing; with no Master known the data is still sent and a warning logged. Replica reads keep their `SendReplica` path.
- Codec for `DataNodeSendData` (11): encodes and decodes `name||bytes` with the shared `||` scan. Encoding rejects empty data or a bad file name with `RangeError`; a short payload, bad UTF-8 or missing separator returns a `ProtocolError` value, and `data` is a view into the decoded frame.

## 0.1.3 — 2026-12-20

- End-to-end replication test on the memory network (`test/replication.test.ts`): two Data nodes both store the bytes and the catalog names both; one Data node keeps one copy; a holder that cannot read still acks the put and logs an error; with three Data nodes the second file goes first to the node the first file skipped. README status is M1.4.
- `Catalog`: each name keeps an ordered replica set. `record` adds a holder once, `holders` returns the recorded holders (a copy, `[]` when unknown) and replaces `holder`; load counts every holder. `place` still prefers an existing holder that is a candidate, and `replicaTarget` picks the least-loaded candidate that is not a holder, ties to candidate order, `null` when every candidate holds it. `MasterProcessor` records a Data member's write ack and asks it to send `RequestSendReplica` to `replicaTarget` until a file has `copies` holders (default and only supported values: `1` or `2`, via `MasterOptions.copies`). It matches `SendReplicaAck` by name and frame peer IP, records the pending target and clears pending; duplicate `ClientRequestAck` while pending, unknown names and wrong-IP or no-pending acks log and change nothing.
- `readBlob` output and `readBlobResult` input: a processor asks `NodeDriver` to read one blob through the optional `BlobStore` without awaiting, and gets `{ readId, ok, data?, error? }` back on a later input; with no store the read fails instead of throwing.
- `StorageProcessor` handles replication: `RequestSendReplica` reads the holder's copy and sends `SendReplica` with its bytes to the target; `SendReplica` writes exactly the received bytes and acks the Master with `SendReplicaAck`. A failed read or write logs an error and sends nothing; a stored replica with no Master known logs a warning.
- Codec for the three replication packets: `RequestSendReplica` (3), `SendReplica` (4) and `SendReplicaAck` (5). Unlike Rust, a short payload, a bad filename or a lone trailing `|` is an error, not a panic; `SendReplica.data` is a view into the decoded frame, and `ClientUpload` and `SendReplica` share one `||` scan.

## 0.1.2 — 2026-12-14

- `createClient(...).put(name, data)`: asks DNS for the Master, asks the Master for a Data node, uploads and waits for the ack, on its own listener. It rejects when the name is invalid, the data is empty, there is no Master or Data node, a send fails, or a reply takes longer than `timeoutMs` (default `DEFAULT_PUT_TIMEOUT_MS` = 30 s); nothing is retried.
- End-to-end write test on the memory network with DNS, Master and two Data nodes; README status is M1.3.
- `StorageProcessor`: writes a `ClientUpload` through `writeBlob`, then sends `ClientUploadAck` to the client and `ClientRequestAck(write)` to the Master; a failed write is logged and nobody is acked. Run it on a Data node with `CombinedProcessor`, passing `() => data.masterAddress`.
- `DataProcessor.masterAddress`: the Master learned from `AskIpAck`, or `null` before joining.
- `MasterProcessor` answers a write `RequestFromClient` with `ResponseNodeIp` and records the file on `ClientRequestAck` from a Data member; read requests are logged and ignored until M1.5.
- `Catalog`: one holder per file name; placement keeps the current holder, else picks the Data member with the fewest files. Pass one as `MasterOptions.catalog` to inspect it. Unlike Rust, the Master never picks itself.
- `writeBlob` output and `writeBlobResult` input: a processor asks `NodeDriver` to write one blob through the optional `BlobStore` without awaiting, and gets `{ writeId, ok, error? }` back on a later input; with no store the write fails instead of throwing.
- `CombinedProcessor`: runs several processors as one node, giving each part the same input, concatenating their outputs in part order and taking the earliest non-null deadline.
- Codec for the five write packets: `RequestFromClient` (8), `ResponseNodeIp` (9), `ClientUpload` (10), `ClientRequestAck` (12) and `ClientUploadAck` (16), plus the shared `Action` code.
- Strict UTF-8 helpers in `protocol/bytes.ts`, since core has no `TextEncoder`, and one `isValidFileName` rule in `protocol/filename.ts` for codec, storage and client.
- Unlike Rust: the last filename byte survives, `ClientUpload` looks for `||` only after the port, and a short payload is an error instead of a panic; `ClientUpload.data` is a view into the decoded frame.

## 0.1.1 — 2026-12-13

- `DataProcessor` takes a `DataOptions` object with the IP it advertises (`ip`, required) and `retryMs`; it answers each `Heartbeat` with `HeartbeatAck(ip:port)` to the Master learned from `AskIpAck`, not to the frame peer. A heartbeat before joining is logged at `warn` and dropped, where Rust panics.
- End-to-end heartbeat test on the memory network: DNS, Master and Data join, and one Master interval refreshes the Data member's `lastSeen`; README status is M1.2.

## 0.1.0 — 2026-12-12

First release, published to GitHub Packages as `@hoanghl/dfs-core`.

- Package skeleton: `package.json`, strict `tsconfig`, `src/index.ts`, `platform.ts`, `types.ts`, `bun test` harness, CI workflow.
- `DnsProcessor` and `MasterProcessor` on `NodeDriver`; `cluster.ts` moves to `core/` and takes `now`, `platform.ts` moves to `driver/`, and `Clock.every`, `node.ts` and `roles/` are removed.
- `Cluster` is a class; `test/layering.test.ts` fails if `core/` imports `driver/`.
- `core/frame.ts` `onFrame` decodes a frame once for every role; processors `switch` on `packet.id`.
- `DataProcessor`: asks DNS for the Master on start, retries every `retryMs` (default 1 s) while DNS has none, then notifies it; unlike Rust, which gives up.
- `index.ts` exports `NodeDriver`, `DnsProcessor`, `MasterProcessor`, `DataProcessor`, `Cluster` and the core types; README status is M1.1.
- Codec: `Heartbeat` (id 1, 2-byte port) and `HeartbeatAck` (id 2, ASCII `ip:port` node id), new `invalid_node_id` error, ASCII helpers in `bytes.ts`; golden bytes confirmed against the Rust build.
- `MasterProcessor` heartbeats its Data members every `heartbeatMs` (default `DEFAULT_HEARTBEAT_MS` = 20 s) on the driver's clock, and `HeartbeatAck` refreshes `lastSeen` through the new `Cluster.touch`; unlike Rust, an ack never adds a member.
