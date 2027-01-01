# `dfs-cli` — the `dfs` command

Bun + TypeScript command-line interface for the DFS cluster. Status: `dfs serve` runs a DNS, Master or Data node, `dfs put` stores one file through them and `dfs get` reads it back.

## `dfs serve`

```text
dfs serve --role <dns|master|data> [options]
```

It runs one node in the foreground until Ctrl+C, SIGTERM or a GracefulShutdown packet (packet 17) from any peer. Run `dfs serve --help` for the options.

On one host, in three terminals (from source, write `bun run dev --` in place of `dfs`):

```bash
dfs serve --role dns
dfs serve --role master --dns 127.0.0.1:7889
dfs serve --role data   --dns 127.0.0.1:7889 --ip 127.0.0.1 --port 7890 --data-dir ./data
```

To run two Data nodes on the same host, give the second one its own port and directory:

```bash
dfs serve --role data --dns 127.0.0.1:7889 --ip 127.0.0.1 --port 7891 --data-dir ./data-2
```

- **Stopping drains first.** Ctrl+C, SIGTERM and packet 17 stop accepting new frames and finish in-flight work, waiting at most 10 s; pressing Ctrl+C twice kills the process at once. After SIGTERM or packet 17 the first Ctrl+C changes nothing and the drain goes on. `dfs serve` exits 0 after the drain.
- **Start DNS first.** A Master or Data node that cannot reach DNS logs `send failed` and does not try again; restart it. A Data node started before the Master does keep asking.
- **A write is replicated once.** After a Data node stores an upload, the Master copies it to a second Data node, so both `--data-dir`s hold the file. With only one Data node, no copy is made.
- **Stopping a Data node can leave one copy.** A node stopped during or right after an upload may never send its replica, even after it restarts. `get` also fails while a file's first holder is down, even if another node has a copy.
- **Stopping a Data node makes most new uploads fail.** The Master does not notice that a node is down and soon picks it for every new file, even when other Data nodes are running. Restart the node with the same `--ip`, `--port` and `--data-dir`; uploads and reads then work again.
- **The Data node stores uploads under `--data-dir`** (default `./data`). It creates the directory on the first write and keeps files flat under it. That is where a stored file ends up.
- **A failed send is not retried.** Data logs `data notified master` before the send settles, so a reachable DNS that names an unreachable Master leaves `send failed` beside that success line until you restart the Data node.
- **Across machines**, give `--dns` the DNS host's LAN IP, even to a Master on that host: DNS records the Master's address from the connection, and `127.0.0.1` is useless to other machines.
- **`--ip` is where peers reach a Data node.** Data puts it in `HeartbeatAck`, so pass the LAN IP, not `0.0.0.0`; `--host` only chooses what to bind.
- **`--dns` must be a unicast address.** `0.0.0.0`, broadcast and multicast are rejected because a send to them never leaves the host.
- Data answers the Master's heartbeats; marking a silent node down waits for M2.2.

Stdout carries the startup line; logs go to stderr.

## `dfs put`

```text
dfs put <path> --dns <ip:port> [--name <name>] [--host <ipv4>] [--port <n>] [--timeout-ms <n>] [--log-level <level>]
```

It stores one file through a running cluster and prints where it landed:

```bash
dfs put ./photo.jpg --dns 127.0.0.1:7889
# dfs put: stored photo.jpg (48213 bytes) on 127.0.0.1:7890
```

- **The name defaults to the path's base name**; `--name` overrides it.
- **The client listens for replies on `--host`:`--port`.** The defaults are `0.0.0.0` and `0` (any free port), and the Data node dials back the IP it saw, so the host must be reachable from the Data node.
- **One frame carries at most 64 MiB.** A larger file is rejected before anything is sent (exit 1); streaming larger files is later work.
- **`--timeout-ms` bounds each reply**, including the upload; it defaults to 30000. After a timeout the file may still have been stored.
- **Ctrl+C or SIGTERM stops the wait** (exit 1). The file may still have been stored.
- Exit codes: `0` stored, `1` failed or interrupted put or unreadable file, `2` usage error or invalid name.

## `dfs get`

```text
dfs get <name> --dns <ip:port> [--out <path>] [--host <ipv4>] [--port <n>] [--timeout-ms <n>] [--log-level <level>]
```

It reads one stored file from a running cluster and writes it to disk:

```bash
dfs get photo.jpg --dns 127.0.0.1:7889 --out ./copy.jpg
# dfs get: read photo.jpg (48213 bytes) from 127.0.0.1:7890 to ./copy.jpg
```

- **`--out` defaults to the name**, so the file lands in the current directory. A file already there is replaced only once the new one is fully written; devices and pipes such as `/dev/stdout` are written directly.
- **Nothing is written when the read fails.** An unknown name fails with `master has no data node for the file`.
- **A `get` right after a `put` can miss.** `put` returns before the Master records the file; run `get` again.
- **The file comes back in one frame**, so anything `put` accepts can be read. `--host` and `--port` work as for `put`.
- **`--timeout-ms` bounds each reply**, including the file; it defaults to 30000. A Data node that cannot read its copy sends nothing, so the read times out.
- **Every node must run `dfs-core` 0.1.4 or later.** An older Master ignores read requests, so restart nodes that are already running: the Master first, then every Data node.
- **Restarting the Master forgets every stored file**, because its records are in memory. Data nodes do not rejoin until they restart too; files stored before stay unreadable until they are put again.
- **Ctrl+C or SIGTERM stops the wait** (exit 1) and writes nothing.
- Exit codes: `0` read, `1` failed or interrupted get or unwritable output, `2` usage error or invalid name.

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
│   │   ├── serve.ts      `dfs serve`: flags, role → processor → NodeDriver
│   │   ├── client-call.ts  one client call over TCP, shared by put and get
│   │   ├── put.ts        `dfs put`: flags, file checks, client → stored line
│   │   └── get.ts        `dfs get`: flags, client → output file and read line
│   └── platform/         Node adapters for `dfs-core`
│       ├── node.ts       the set `serve`, `put` and `get` run on
│       ├── tcp.ts        Transport: one TCP connection per frame
│       ├── blobs.ts      BlobStore: flat files under a data directory
│       ├── clock.ts      Clock
│       ├── output.ts     write a download without destroying the old file
│       ├── logger.ts     Logger
│       └── address.ts    parse `ip:port` and bounded integers
└── test/                 bun test
```

## Adding a command

1. Create `src/commands/<name>.ts` exporting a `Command` (`name`, `summary`, `run(args, io) → exit code`).
2. Add it to `COMMANDS` in `src/commands/index.ts`.
3. Test it through `run([...], io, [command])` with a captured `Io`.

Exit codes: `0` ok, `1` command failed, `2` usage error.
