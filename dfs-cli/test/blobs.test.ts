import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { createDiskBlobStore } from "../src/platform/blobs.ts";

const roots: string[] = [];

afterEach(async () => {
  await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true })));
});

/** A fresh temporary directory, removed after the test. */
async function tempRoot(): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), "dfs-blobs-"));
  roots.push(root);
  return root;
}

const BYTES = Uint8Array.from({ length: 256 }, (_, index) => index);

describe("createDiskBlobStore", () => {
  test("writes, reads and reports a file, creating the directory first", async () => {
    const store = createDiskBlobStore(join(await tempRoot(), "nested", "data"));

    await store.write("a.bin", BYTES);

    expect(Array.from(await store.read("a.bin"))).toEqual([...BYTES]);
    expect(await store.has("a.bin")).toBe(true);
    expect(await store.has("missing.bin")).toBe(false);
    await expect(store.read("missing.bin")).rejects.toThrow("ENOENT");
  });

  test("a second write replaces the first and leaves no temp file", async () => {
    const root = await tempRoot();
    const store = createDiskBlobStore(root);
    await store.write("a.bin", BYTES);
    await store.write("a.bin", Uint8Array.of(9));

    expect(Array.from(await store.read("a.bin"))).toEqual([9]);
    expect(await readdir(root)).toEqual(["a.bin"]);
  });

  test.each(["..", "../other", "a/b", "/etc/passwd"])("refuses the name %p", async (name) => {
    const store = createDiskBlobStore(join(await tempRoot(), "data"));

    await expect(store.write(name, BYTES)).rejects.toThrow("blob name");
    await expect(store.read(name)).rejects.toThrow("blob name");
    await expect(store.has(name)).rejects.toThrow("blob name");
  });

  test("refuses an absolute name even when it points inside the directory", async () => {
    const root = await tempRoot();
    const store = createDiskBlobStore(root);

    await expect(store.write(join(root, "a.bin"), BYTES)).rejects.toThrow("must be relative");
  });
});
