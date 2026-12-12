# `dfs-cli` — the `dfs` command

Bun + TypeScript command-line interface for the DFS cluster. Status: template only, no commands yet.

## Commands

```bash
bun install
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
│   └── commands/
│       ├── command.ts    Command and Io types
│       └── index.ts      COMMANDS registry
└── test/                 bun test
```

## Adding a command

1. Create `src/commands/<name>.ts` exporting a `Command` (`name`, `summary`, `run(args, io) → exit code`).
2. Add it to `COMMANDS` in `src/commands/index.ts`.
3. Test it through `run([...], io, [command])` with a captured `Io`.

Exit codes: `0` ok, `1` command failed, `2` usage error.

`dfs-core` is not a dependency yet; add it when the first command needs it.
