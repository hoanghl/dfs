import { describe, expect, test } from "bun:test";

import { Catalog } from "../src/core/catalog.ts";
import type { NodeAddress } from "../src/types.ts";

const A: NodeAddress = { ip: "10.0.0.5", port: 7001 };
const B: NodeAddress = { ip: "10.0.0.8", port: 7004 };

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

    expect(catalog.holder("a.txt")).toBeUndefined();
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

  test("K7 re-recording a name moves it, and the load with it", () => {
    const catalog = new Catalog();
    catalog.record("a.txt", A);
    catalog.record("a.txt", B);

    expect(catalog.holder("a.txt")).toEqual(B);
    expect(catalog.place("b.txt", [B, A])).toEqual(A);
  });
});
