# Changelog

## Unreleased

- Package skeleton: Bun entry, `run()` dispatcher with help, version and a command registry, strict `tsconfig`, `bun test` harness, CI workflow.
- `dfs serve --role dns|master|data`: runs one node on TCP until SIGINT or SIGTERM, on `dfs-core` 0.1.1 from GitHub Packages; Data answers Master heartbeats and advertises `--ip`. Inbound buffering is bounded per connection and in total, empty connections are ignored, and `--dns` must be a unicast address.
