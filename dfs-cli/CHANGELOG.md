# Changelog

## Unreleased

- Package skeleton: Bun entry, `run()` dispatcher with help, version and a command registry, strict `tsconfig`, `bun test` harness, CI workflow.
- `dfs serve --role dns|master|data`: runs one node on TCP until SIGINT or SIGTERM, on `dfs-core` 0.1.1 from GitHub Packages; Data answers Master heartbeats and advertises `--ip`. Inbound buffering is bounded per connection and in total, empty connections are ignored, and `--dns` must be a unicast address.
- `dfs-core` 0.1.2, adding `dfs put` and the Data node file store.
- `dfs serve --role data --data-dir <dir>` (default `./data`): Data runs `DataProcessor` + `StorageProcessor`, and uploads land as flat files under the directory. Writes go to a temp file and are renamed into place; names that are absolute or escape the directory are refused.
- `dfs put <path> --dns <ip:port>`: stores one file and prints `dfs put: stored <name> (<n> bytes) on <ip:port>`. The name defaults to the path's base name; a file over the 64 MiB frame cap is rejected before anything is sent; exit codes are 0 stored, 1 failed, 2 usage error.
- `dfs-core` 0.1.3, adding replication over real TCP: after `dfs put`, the Master copies the file to a second Data node; with one Data node no copy is made.
- `dfs-core` 0.1.4, adding `dfs get <name> --dns <ip:port>`: reads one file from its holder, writes it to `--out` (default `<name>`, replacing any file there) and prints `dfs get: read <name> (<n> bytes) from <ip:port> to <path>`. Nothing is written when the read fails; exit codes are 0 read, 1 failed, 2 usage error. Running nodes need 0.1.4 too: an older Master ignores read requests.
- `dfs get` writes `--out` through a temp file and a rename, so a failed write keeps the old file.
- `dfs put` and `dfs get`: `--port` now sets the reply port (it was ignored), the first Ctrl+C or SIGTERM stops the call with exit 1, and an invalid file name exits 2.
- `dfs-core` 0.1.5, adding graceful shutdown: `dfs serve` stops on Ctrl+C, SIGTERM or a GracefulShutdown packet (17), drains in-flight work for up to 10 s, and exits 0; pressing Ctrl+C twice still kills it at once.
