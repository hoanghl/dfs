import { describe, expect, test } from "bun:test";

import { Cluster } from "../src/core/cluster.ts";
import { DataProcessor } from "../src/core/data.ts";
import { DnsProcessor } from "../src/core/dns.ts";
import { DEFAULT_HEARTBEAT_MS, MasterProcessor } from "../src/core/master.ts";
import type { Processor } from "../src/core/processor.ts";
import { NodeDriver } from "../src/driver/driver.ts";
import type { NodeAddress } from "../src/types.ts";
import { createManualClock, createMemoryNetwork, createRecordingLogger, settle } from "./memory-platform.ts";

const DNS: NodeAddress = { ip: "10.0.0.1", port: 53 };
const MASTER: NodeAddress = { ip: "10.0.0.4", port: 7000 };
const DATA: NodeAddress = { ip: "10.0.0.5", port: 7001 };

/** DNS, Master and Data on one memory network; the Master's clock stays reachable. */
function setup() {
  const network = createMemoryNetwork();
  const dnsCluster = new Cluster();
  const masterCluster = new Cluster();
  const masterClock = createManualClock();
  const node = (processor: Processor, address: NodeAddress, clock = createManualClock()) =>
    new NodeDriver(processor, network.createTransport(address.ip), clock, createRecordingLogger());
  return {
    masterCluster,
    masterClock,
    dns: node(new DnsProcessor(dnsCluster), DNS),
    master: node(new MasterProcessor(DNS, masterCluster), MASTER, masterClock),
    data: node(new DataProcessor(DNS, { ip: DATA.ip }), DATA),
  };
}

describe("Heartbeat end to end", () => {
  test("H11 one Master interval refreshes the Data member's lastSeen", async () => {
    const { dns, master, data, masterCluster, masterClock } = setup();

    await dns.start(DNS.port);
    await master.start(MASTER.port);
    await settle();
    await data.start(DATA.port);
    await settle();

    // The join stamped lastSeen with the Master's clock, before any tick.
    const joinedAt = masterClock.now();
    expect(masterCluster.get(DATA)).toEqual({ address: DATA, role: "data", lastSeen: joinedAt });

    masterClock.advance(DEFAULT_HEARTBEAT_MS);
    await settle();

    // The ack refreshed the same member at the tick time, not at the join time.
    expect(masterClock.now()).toBe(joinedAt + DEFAULT_HEARTBEAT_MS);
    expect(masterCluster.get(DATA)).toEqual({
      address: DATA,
      role: "data",
      lastSeen: joinedAt + DEFAULT_HEARTBEAT_MS,
    });
    expect(masterCluster.list()).toHaveLength(1);
    await Promise.all([dns.stop(), master.stop(), data.stop()]);
  });
});
