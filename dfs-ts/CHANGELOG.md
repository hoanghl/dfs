# Changelog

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
