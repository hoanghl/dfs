# `dfs-ts` — TypeScript rewrite

Home of the DFS rewrite. The directory is `dfs-ts/`; the library is **`dfs-core`**, imported by `dfs-cli` and `xbutler-fe`. It is published to GitHub Packages as `@hoanghl/dfs-core`.

Status: **M1.1** (initialization) and the Master side of **M1.2** (heartbeat). The wire codec, `NodeDriver` and the DNS, Master and Data processors are in: a Data node joins the cluster through DNS, keeps retrying until a Master exists, and the Master then heartbeats it. The Data node does not answer heartbeats yet. `createClient` and the real TCP adapter come later.

## Install

`dfs-cli`, in this repo, links the source with `"dfs-core": "file:../dfs-ts"`. Other apps install the published package:

1. Create a classic personal access token with only the `read:packages` scope. GitHub asks for one even to install a public package.
2. Add `.npmrc` to the app's root. It holds no secret, so it can be committed:

   ```ini
   @hoanghl:registry=https://npm.pkg.github.com
   //npm.pkg.github.com/:_authToken=${GITHUB_PACKAGES_TOKEN}
   ```

3. Pin an exact version in the app's `package.json`. The `npm:` alias keeps `import … from "dfs-core"` unchanged:

   ```jsonc
   "dependencies": { "dfs-core": "npm:@hoanghl/dfs-core@0.1.0" }
   ```

4. Export `GITHUB_PACKAGES_TOKEN` and run `bun install`. Cloud builds (EAS, CI) need it as a secret of the same name.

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
│   ├── types.ts      NodeAddress, Role, NodeConfig
│   ├── protocol/     packets, codec, bytes: pure
│   ├── core/         sans-IO processors (`handle(input) → outputs`); never imports `driver/`
│   └── driver/       NodeDriver and platform.ts (Transport, BlobStore, Clock, Logger)
└── test/             bun test
```

Lands with M1.1 and later, per file: `core/` (`catalog.ts`, `storage.ts`), `driver/outbox.ts` and `client.ts`.

## Rules

- One package, no workspaces: `dfs-cli` and `xbutler-fe` consume `dfs-core`, they are not part of it.
- `src/` stays runtime-agnostic, because the same code runs on Node.js and on React Native: use no `Buffer`, `node:*` modules, `setTimeout`, or `console`. `tsconfig.json` sets `"types": []`, so importing Node.js APIs fails the build instead of being caught in review.
- I/O arrives through `driver/platform.ts` only, and only `NodeDriver` calls it; `core/` returns outputs instead of doing I/O.
- Time arrives as `now` in each input and as `nextDeadline()`, so timers are testable without mocks.
- Where an older design note and `1128-redesign.md` disagree, the redesign wins: roles are `Processor` classes composed by the driver, never subclassed; `core/` never imports `driver/` (`test/layering.test.ts`).
- Build with `tsc` (JS + `.d.ts`, no bundler); test with `bun test`.
