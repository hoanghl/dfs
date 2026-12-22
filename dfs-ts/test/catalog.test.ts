import { describe, expect, test } from "bun:test";

import { Catalog } from "../src/core/catalog.ts";
import type { NodeAddress } from "../src/types.ts";

const A: NodeAddress = { ip: "10.0.0.5", port: 7001 };
const B: NodeAddress = { ip: "10.0.0.8", port: 7004 };
const C: NodeAddress = { ip: "10.0.0.9", port: 7005 };
const D: NodeAddress = { ip: "10.0.0.10", port: 7006 };

describe("Catalog", () => {
  test("K1 no candidates places nowhere", () => {
    expect(new Catalog().place("a.txt", [])).toBeNull();
  });

  test("K2 the candidate with the fewest files wins", () => {
    const catalog = new Catalog();
    catalog.record("a.txt", A);

    expect(catalog.place("b.txt", [A, B])).toEqual(B);
  });

  test("K3 a tie goes to the first candidate", () => {
    const catalog = new Catalog();

    expect(catalog.place("a.txt", [A, B])).toEqual(A);
    expect(catalog.place("a.txt", [B, A])).toEqual(B);
  });

  test("K4 placing records nothing", () => {
    const catalog = new Catalog();

    catalog.place("a.txt", [A, B]);

    expect(catalog.holders("a.txt")).toEqual([]);
    expect(catalog.place("b.txt", [A, B])).toEqual(A);
  });

  test("K5 a known file stays on its holder, even when that node is busier", () => {
    const catalog = new Catalog();
    catalog.record("a.txt", A);
    catalog.record("b.txt", A);

    expect(catalog.place("a.txt", [B, A])).toEqual(A);
  });

  test("K6 a holder that is no longer a candidate is replaced", () => {
    const catalog = new Catalog();
    catalog.record("a.txt", A);

    expect(catalog.place("a.txt", [B])).toEqual(B);
  });

  test("R10 record adds holders once and in order, and an unknown name has []", () => {
    const catalog = new Catalog();

    expect(catalog.holders("missing.txt")).toEqual([]);

    catalog.record("a.txt", A);
    catalog.record("a.txt", { ...A });
    catalog.record("a.txt", B);

    expect(catalog.holders("a.txt")).toEqual([A, B]);
  });

  test("R10 holders returns a copy that cannot mutate the catalog", () => {
    const catalog = new Catalog();
    catalog.record("a.txt", A);

    const holders = catalog.holders("a.txt");
    holders.push(B);

    expect(catalog.holders("a.txt")).toEqual([A]);
  });

  test("R11 replicaTarget skips holders and picks the least-loaded non-holder", () => {
    const catalog = new Catalog();
    catalog.record("a.txt", A);
    catalog.record("a.txt", B);
    catalog.record("b.txt", A);
    catalog.record("c.txt", C);
    // Loads A=2, B=1, C=1, D=0. A and B already hold a.txt.

    expect(catalog.replicaTarget("a.txt", [A, B, C, D])).toEqual(D);
    expect(catalog.replicaTarget("a.txt", [A, B, C])).toEqual(C);
    expect(catalog.replicaTarget("a.txt", [A, B])).toBeNull();
    expect(catalog.replicaTarget("a.txt", [])).toBeNull();
  });

  test("R11 replicaTarget ties go to the first candidate", () => {
    const catalog = new Catalog();
    catalog.record("a.txt", A);
    catalog.record("a.txt", B);
    catalog.record("b.txt", C);
    catalog.record("c.txt", D);
    // Non-holders C and D both have one file.

    expect(catalog.replicaTarget("a.txt", [C, D])).toEqual(C);
    expect(catalog.replicaTarget("a.txt", [D, C])).toEqual(D);
  });

  test("R11 load counts every replica and place keeps an existing holder", () => {
    const catalog = new Catalog();
    catalog.record("a.txt", A);
    catalog.record("a.txt", B);
    catalog.record("b.txt", A);
    // A holds two replicas, B holds one.

    expect(catalog.place("c.txt", [A, B])).toEqual(B);

    // B is still a recorded holder of a.txt, so it wins over a lighter node.
    expect(catalog.place("a.txt", [D, B])).toEqual(B);
  });

  test("R11 place uses the first recorded holder that is still a candidate", () => {
    const catalog = new Catalog();
    catalog.record("a.txt", A);
    catalog.record("a.txt", B);

    expect(catalog.place("a.txt", [B, A])).toEqual(A);
    expect(catalog.place("a.txt", [B, D])).toEqual(B);
  });

  test("K7 holder returns the first recorded candidate, or null when unknown or none", () => {
    const catalog = new Catalog();
    catalog.record("a.txt", A);
    catalog.record("a.txt", B);

    expect(catalog.holder("a.txt", [A, B])).toEqual(A);
    expect(catalog.holder("a.txt", [B, A])).toEqual(A);
    expect(catalog.holder("missing.txt", [A, B])).toBeNull();
    expect(catalog.holder("a.txt", [])).toBeNull();
  });

  test("K8 holder skips non-candidate holders, prefers recorded order and records nothing", () => {
    const catalog = new Catalog();
    catalog.record("a.txt", A);
    catalog.record("a.txt", B);

    expect(catalog.holder("a.txt", [B, D])).toEqual(B);
    expect(catalog.holder("a.txt", [D])).toBeNull();
    expect(catalog.holder("b.txt", [A, B])).toBeNull();
    expect(catalog.holders("a.txt")).toEqual([A, B]);
    expect(catalog.holders("b.txt")).toEqual([]);
    expect(catalog.place("b.txt", [A, B])).toEqual(A);
  });
});
