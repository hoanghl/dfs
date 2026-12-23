/** `writeOutput`: what survives a write, and what is replaced. */

import { afterEach, describe, expect, test } from "bun:test";
import { chmod, lstat, mkdtemp, readdir, readFile, rm, stat, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { writeOutput } from "../src/platform/output.ts";

const roots: string[] = [];

afterEach(async () => {
  await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true })));
});

async function tempRoot(): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), "dfs-output-"));
  roots.push(root);
  return root;
}

const bytes = new TextEncoder().encode("new");

describe("writeOutput", () => {
  test("P12 a write that fails part way keeps the old file and leaves no temp file", async () => {
    const root = await tempRoot();
    const path = join(root, "keep.bin");
    await writeFile(path, "old");
    const module = join(import.meta.dir, "../src/platform/output.ts");
    const script = `const { writeOutput } = await import(${JSON.stringify(module)});
      await writeOutput(${JSON.stringify(path)}, new Uint8Array(1 << 20));`;

    // The file size limit stands in for a full disk.
    const child = Bun.spawn(["sh", "-c", 'ulimit -f 8; exec "$0" -e "$1"', process.execPath, script], {
      stderr: "ignore",
    });

    expect(await child.exited).not.toBe(0);
    expect(await readFile(path, "utf8")).toBe("old");
    expect(await readdir(root)).toEqual(["keep.bin"]);
  });

  test("P13 writes through a symlink and keeps the target's mode", async () => {
    const root = await tempRoot();
    const real = join(root, "real");
    const link = join(root, "link");
    await writeFile(real, "old");
    await chmod(real, 0o600);
    await symlink("real", link);

    await writeOutput(link, bytes);

    expect((await lstat(link)).isSymbolicLink()).toBe(true);
    expect(await readFile(real, "utf8")).toBe("new");
    expect((await stat(real)).mode & 0o777).toBe(0o600);
  });

  test("P14 a dangling symlink, a long name and a device are written", async () => {
    const root = await tempRoot();
    const link = join(root, "link");
    await symlink("later", link);
    await writeOutput(link, bytes);
    expect(await readFile(join(root, "later"), "utf8")).toBe("new");

    const long = join(root, "n".repeat(255));
    await writeOutput(long, bytes);
    expect(await readFile(long, "utf8")).toBe("new");

    await writeOutput("/dev/null", bytes);
  });

  test("P15 a read-only file is refused and unchanged", async () => {
    const path = join(await tempRoot(), "locked");
    await writeFile(path, "old");
    await chmod(path, 0o400);

    await expect(writeOutput(path, bytes)).rejects.toThrow("EACCES");
    expect(await readFile(path, "utf8")).toBe("old");
  });
});
