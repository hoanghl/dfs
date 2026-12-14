/**
 * `BlobStore` on the local file system, one flat directory per Data node.
 *
 * Files are written beside their target and renamed into place, so a reader
 * never sees half an upload. A name is a value, not a path: one that is
 * absolute or resolves outside the directory is refused.
 */

import { randomUUID } from "node:crypto";
import { mkdir, readFile, rename, rm, stat, writeFile } from "node:fs/promises";
import { dirname, isAbsolute, resolve } from "node:path";

import type { BlobStore } from "dfs-core";

/** The file `name` maps to, or a throw when it would leave `root`. */
function target(root: string, name: string): string {
  if (isAbsolute(name)) {
    throw new Error(`blob name ${JSON.stringify(name)} must be relative`);
  }
  const path = resolve(root, name);
  if (dirname(path) !== root) {
    throw new Error(`blob name ${JSON.stringify(name)} resolves outside ${root}`);
  }
  return path;
}

/**
 * A store whose files live directly under `directory`.
 *
 * The directory is created on the first write, so a node can start before its
 * data directory exists. Reads and `has` never create it.
 */
export function createDiskBlobStore(directory: string): BlobStore {
  const root = resolve(directory);

  return {
    async write(name, data) {
      const path = target(root, name);
      await mkdir(root, { recursive: true });

      const temp = `${path}.${randomUUID()}.tmp`;
      await writeFile(temp, data);
      try {
        await rename(temp, path);
      } catch (error) {
        await rm(temp, { force: true });
        throw error;
      }
    },

    async read(name) {
      return readFile(target(root, name));
    },

    async has(name) {
      try {
        await stat(target(root, name));
        return true;
      } catch (error) {
        if ((error as { code?: string }).code === "ENOENT") return false;
        throw error;
      }
    },
  };
}
