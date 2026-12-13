/**
 * The one filename rule, shared by the codec, storage and the client.
 *
 * A name is a value, not a path: it never reaches the file system as given, so
 * the rule only has to keep the wire predictable and the store flat.
 */

import { bytesToUtf8, utf8ToBytes } from "./bytes.js";

/** Longest filename the protocol carries, in UTF-8 bytes. */
export const MAX_FILENAME_BYTES = 255;

/**
 * `true` when `name` may travel: 1 to 255 UTF-8 bytes, no `/`, `\`, `|` or
 * control character, and not `.` or `..`. Never throws.
 */
export function isValidFileName(name: string): boolean {
  if (name === "." || name === "..") {
    return false;
  }

  let bytes: Uint8Array;
  try {
    bytes = utf8ToBytes(name);
  } catch {
    // An unpaired surrogate has no UTF-8 form to put on the wire.
    return false;
  }
  if (bytes.length < 1 || bytes.length > MAX_FILENAME_BYTES) {
    return false;
  }

  const text = bytesToUtf8(bytes, 0, bytes.length);
  if (text === null) {
    return false;
  }
  for (const char of text) {
    const codePoint = char.codePointAt(0) as number;
    if (codePoint < 0x20 || (codePoint >= 0x7f && codePoint <= 0x9f)) {
      return false;
    }
    if (char === "/" || char === "\\" || char === "|") {
      return false;
    }
  }
  return true;
}
