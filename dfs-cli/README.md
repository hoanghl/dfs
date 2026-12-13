# `dfs-cli` — the `dfs` command

Bun + TypeScript command-line interface for the DFS cluster. Status: `dfs serve` runs a DNS, Master or Data node. There are no file commands yet.

## `dfs serve`

```text
dfs serve --role <dns|master|data> [options]
```

It runs one node in the foreground until Ctrl+C or SIGTERM. Run `dfs serve --help` for the options.

On one host, in three terminals (from source, write `bun run dev --` in place of `dfs`):

```bash
dfs serve --role dns
dfs serve --role master --dns 127.0.0.1:7889
dfs serve --role data   --dns 127.0.0.1:7889 --ip 127.0.0.1 --port 7890   # 7888 is the Master's
```

- **Start DNS first.** A Master or Data node that cannot reach DNS logs `send failed` and does not try again; restart it. A Data node started before the Master does keep asking.
- **A failed send is not retried.** Data logs `data notified master` before the send settles, so a reachable DNS that names an unreachable Master leaves `send failed` beside that success line until you restart the Data node.
- **Across machines**, give `--dns` the DNS host's LAN IP, even to a Master on that host: DNS records the Master's address from the connection, and `127.0.0.1` is useless to other machines.
- **`--ip` is where peers reach a Data node.** Data puts it in `HeartbeatAck`, so pass the LAN IP, not `0.0.0.0`; `--host` only chooses what to bind.
- **`--dns` must be a unicast address.** `0.0.0.0`, broadcast and multicast are rejected because a send to them never leaves the host.
- Data answers the Master's heartbeats; marking a silent node down waits for M2.2.

Stdout carries the startup line; logs go to stderr.

## Install

`dfs-core` comes from GitHub Packages, which asks for a token with the `read:packages` scope. With `GITHUB_PACKAGES_TOKEN` in the repo root's `.env`:

```bash
bun --env-file=../.env install
```

Or export `GITHUB_PACKAGES_TOKEN` and run `bun install`. A change in `dfs-ts` reaches the CLI only after a release.

## Commands

```bash
bun run dev -- --help   # run from source
bun run typecheck       # tsc --noEmit
bun test
bun run build           # single-file executable at dist/dfs
```

## Layout

```
dfs-cli/
├── package.json
├── tsconfig.json
├── src/
│   ├── main.ts           entry (shebang): wires argv and console into run()
│   ├── cli.ts            run(argv, io, commands) → exit code; help, version, dispatch
│   ├── commands/
│   │   ├── command.ts    Command and Io types
│   │   ├── index.ts      COMMANDS registry
│   │   └── serve.ts      `dfs serve`: flags, role → processor → NodeDriver
│   └── platform/         Node adapters for `dfs-core`
│       ├── node.ts       the set `serve` runs on
│       ├── tcp.ts        Transport: one TCP connection per frame
│       ├── clock.ts      Clock
│       ├── logger.ts     Logger
│       └── address.ts    parse `ip:port` and bounded integers
└── test/                 bun test
```

## Adding a command

1. Create `src/commands/<name>.ts` exporting a `Command` (`name`, `summary`, `run(args, io) → exit code`).
2. Add it to `COMMANDS` in `src/commands/index.ts`.
3. Test it through `run([...], io, [command])` with a captured `Io`.

Exit codes: `0` ok, `1` command failed, `2` usage error.
