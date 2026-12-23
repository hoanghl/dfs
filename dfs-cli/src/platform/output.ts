/** Write a downloaded file so that a failed write leaves the old one intact. */

import { randomBytes } from "node:crypto";
import { access, chmod, constants, lstat, realpath, rename, rm, stat, writeFile } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";

function missing(error: unknown): null {
  if ((error as { code?: string }).code === "ENOENT") return null;
  throw error;
}

/**
 * Write `data` to `path`. A regular or new file is written beside its target
 * and renamed into place; a symlink keeps pointing at the replaced file.
 *
 * Devices, pipes, directories and dangling links are written directly: there
 * is nothing to preserve, and renaming would replace them.
 */
export async function writeOutput(path: string, data: Uint8Array): Promise<void> {
  const info = await stat(path).catch(missing);
  const direct =
    resolve(path).startsWith("/dev/") ||
    (info === null ? (await lstat(path).catch(missing)) !== null : !info.isFile());
  if (direct) return writeFile(path, data);

  let target = path;
  if (info !== null) {
    target = await realpath(path);
    // A rename would get past a read-only file.
    await access(target, constants.W_OK);
  }

  // Not derived from the target's name, which may already be as long as allowed.
  const temp = join(dirname(target), `.dfs-${randomBytes(6).toString("hex")}.tmp`);
  try {
    await writeFile(temp, data, { flag: "wx" });
    if (info !== null) await chmod(temp, info.mode & 0o7777);
    await rename(temp, target);
  } catch (error) {
    await rm(temp, { force: true });
    throw error;
  }
}
