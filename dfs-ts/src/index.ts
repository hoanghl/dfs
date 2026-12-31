/**
 * Public entry point of `dfs-core`.
 *
 * Only this module is exported by the package. It publishes the driver, the
 * three role processors of M1.1 (initialization), the Master and Data options
 * of M1.2 (heartbeat), `CombinedProcessor`, the `Catalog`, `StorageProcessor`
 * and `createClient` of M1.3, replica sets and Master-driven replication of
 * M1.4, client reads and writes of M1.5, graceful shutdown of M1.6 and the
 * types they are built on.
 */

export type { NodeAddress, NodeConfig, Role } from "./types.js";

export { createClient } from "./client.js";
export type { Client, ClientOptions } from "./client.js";
export { Catalog } from "./core/catalog.js";
export { DEFAULT_GET_TIMEOUT_MS, DEFAULT_PUT_TIMEOUT_MS } from "./core/client.js";
export { Cluster, memberKey } from "./core/cluster.js";
export type { ClusterMember } from "./core/cluster.js";
export { CombinedProcessor } from "./core/combined.js";
export { DataProcessor, DEFAULT_RETRY_MS } from "./core/data.js";
export type { DataOptions } from "./core/data.js";
export { DnsProcessor } from "./core/dns.js";
export { DEFAULT_COPIES, DEFAULT_HEARTBEAT_MS, MasterProcessor } from "./core/master.js";
export type { MasterOptions } from "./core/master.js";
export type { Input, Output, Processor } from "./core/processor.js";
export { StorageProcessor } from "./core/storage.js";

export { DEFAULT_STOP_GRACE_MS, NodeDriver } from "./driver/driver.js";
export type { BlobStore, Clock, Logger, Server, Timer, Transport } from "./driver/platform.js";
