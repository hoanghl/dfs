# `dfs-ts` — TypeScript rewrite

Home of the DFS rewrite. The directory is `dfs-ts/`; the library is **`dfs-core`**, imported by `dfs-cli` and `xbutler-fe`. It is published to GitHub Packages as `@hoanghl/dfs-core`.

Status: **M1.6** (graceful shutdown). The wire codec, `NodeDriver`, the DNS, Master, Data and storage processors and `createClient` are in: a Data node joins the cluster through DNS and answers the Master's heartbeats, `client.put` stores a file on the Data node the Master picks, the Master has a second Data node copy it, and `client.get` reads a file from a recorded holder. On `GracefulShutdown` a DNS, Master or Data node closes its listener, finishes the work it has started and resolves `NodeDriver.closed`. `dfs-cli` supplies the first Node TCP adapter.

## Install

Apps, including `dfs-cli` in this repo, install the published package:

1. Create a classic personal access token with only the `read:packages` scope. GitHub asks for one even to install a public package.
2. Add `.npmrc` to the app's root. It holds no secret, so it can be committed:

   ```ini
   @hoanghl:registry=https://npm.pkg.github.com
   //npm.pkg.github.com/:_authToken=${GITHUB_PACKAGES_TOKEN}
   ```

3. Pin an exact version in the app's `package.json`. The `npm:` alias keeps `import … from "dfs-core"` unchanged:

   ```jsonc
   "dependencies": { "dfs-core": "npm:@hoanghl/dfs-core@0.1.5" }
   ```

4. Export `GITHUB_PACKAGES_TOKEN` and run `bun install`. Cloud builds (EAS, CI) need it as a secret of the same name.

## Write a file

`transport`, `clock` and `logger` are your adapters for the interfaces in `driver/platform.ts`.

```ts
import { createClient } from "dfs-core";

const client = createClient({ dns: { ip: "192.168.0.2", port: 7889 }, transport, clock, logger });
await client.put("notes.txt", bytes);
```

The Data node connects back to deliver the upload ack and read bytes, so the client's machine must accept inbound connections for both `put` and `get`.

## Read a file

```ts
const bytes = await client.get("notes.txt");
```

`get` returns a fresh `Uint8Array` copy of the file bytes. A read right after `put` may miss until the Master records the write ack. `get` requires 0.1.4 nodes: 0.1.3 Masters ignore read requests, so it times out until they are upgraded.

## Release

A published version cannot be overwritten, so every release needs a new `version`.

1. In a PR, bump `version` in `package.json` and move the `CHANGELOG.md` bullets under it.
2. After the merge, on an up-to-date `master`, with a `write:packages` token as `GITHUB_PACKAGES_TOKEN` in the repo root's `.env`:

   ```bash
   cd dfs-ts
   bun install --frozen-lockfile
   bun run typecheck && bun test && bun run check:package
   bun --env-file=../.env publish --dry-run
   bun --env-file=../.env publish
   ```

   `--env-file` is required: Bun does not load the root `.env` from `dfs-ts/`. `prepack` rebuilds `dist/` from scratch.
3. Check under **Package settings** on GitHub that the package is **Private**. A public package cannot be made private again.

## Commands

```bash
bun install
bun run typecheck     # tsc --noEmit
bun test              # bun test
bun run build         # tsc -> dist/
bun run check:package # publint + attw
```

## Layout

```
dfs-ts/
├── package.json      "type": "module", exports (types + default), files: ["dist"], sideEffects: false
├── tsconfig.json     strict, lib ES2022, types: [] (no Node globals)
├── src/
│   ├── index.ts      the only public entry
│   ├── client.ts     createClient: one call per read or write
│   ├── types.ts      NodeAddress, Role, NodeConfig
│   ├── protocol/     packets, codec, bytes: pure
│   ├── core/         sans-IO processors (`handle(input) → outputs`); never imports `driver/`
│   └── driver/       NodeDriver and platform.ts (Transport, BlobStore, Clock, Logger)
└── test/             bun test
```

Lands later: `driver/outbox.ts`.

## Rules

- One package, no workspaces: `dfs-cli` and `xbutler-fe` consume `dfs-core`, they are not part of it.
- `src/` stays runtime-agnostic, because the same code runs on Node.js and on React Native: use no `Buffer`, `node:*` modules, `setTimeout`, or `console`. `tsconfig.json` sets `"types": []`, so importing Node.js APIs fails the build instead of being caught in review.
- I/O arrives through `driver/platform.ts` only, and only `NodeDriver` calls it; `core/` returns outputs instead of doing I/O.
- Time arrives as `now` in each input and as `nextDeadline()`, so timers are testable without mocks.
- Where an older design note and `1128-redesign.md` disagree, the redesign wins: roles are `Processor` classes composed by the driver, never subclassed; `core/` never imports `driver/` (`test/layering.test.ts`).
- Build with `tsc` (JS + `.d.ts`, no bundler); test with `bun test`.
