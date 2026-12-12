import { describe, expect, test } from "bun:test";

import { Cluster } from "../src/core/cluster.ts";
import type { NodeAddress } from "../src/types.ts";

const DATA: NodeAddress = { ip: "10.0.0.5", port: 7001 };

describe("Cluster.touch", () => {
  test("refreshes lastSeen and keeps the role", () => {
    const cluster = new Cluster();
    cluster.upsert(DATA, "master", 100);

    const touched = cluster.touch(DATA, 250);

    expect(touched).toEqual({ address: DATA, role: "master", lastSeen: 250 });
    expect(cluster.get(DATA)).toEqual(touched);
  });

  test("returns undefined for an unknown member and does not add it", () => {
    const cluster = new Cluster();

    expect(cluster.touch(DATA, 250)).toBeUndefined();
    expect(cluster.has(DATA)).toBe(false);
  });
});
