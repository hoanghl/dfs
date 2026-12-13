/**
 * Big-endian integers, IPv4 conversion and printable-ASCII text over plain
 * `Uint8Array`.
 *
 * Core never touches `Buffer` or other Node globals: the same module has to run
 * unchanged on the mobile runtime. Reads throw `RangeError` outside the buffer,
 * so callers parsing untrusted bytes validate the frame size first (see
 * `codec.ts`); a throw from here is a programming error, not a protocol error.
 */

function u8At(bytes: Uint8Array, offset: number): number {
  const value = bytes[offset];
  if (value === undefined) {
    throw new RangeError(
      `Cannot read 1 byte at offset ${offset}: buffer is ${bytes.length} bytes`,
    );
  }
  return value;
}

function writeUintBE(
  bytes: Uint8Array,
  offset: number,
  value: number,
  size: number,
): void {
  const max = 2 ** (8 * size) - 1;
  if (!Number.isInteger(value) || value < 0 || value > max) {
    throw new RangeError(`Value ${value} does not fit in uint${8 * size}`);
  }
  if (offset < 0 || offset + size > bytes.length) {
    throw new RangeError(
      `Cannot write ${size} bytes at offset ${offset}: buffer is ${bytes.length} bytes`,
    );
  }

  let remaining = value;
  for (let index = size - 1; index >= 0; index -= 1) {
    bytes[offset + index] = remaining % 256;
    remaining = Math.floor(remaining / 256);
  }
}

/** Read a big-endian `u8`. */
export function readU8(bytes: Uint8Array, offset: number): number {
  return u8At(bytes, offset);
}

/** Read a big-endian `u16`. */
export function readU16BE(bytes: Uint8Array, offset: number): number {
  return (u8At(bytes, offset) << 8) | u8At(bytes, offset + 1);
}

/** Read a big-endian `u32`. */
export function readU32BE(bytes: Uint8Array, offset: number): number {
  return (
    ((u8At(bytes, offset) << 24) |
      (u8At(bytes, offset + 1) << 16) |
      (u8At(bytes, offset + 2) << 8) |
      u8At(bytes, offset + 3)) >>>
    0
  );
}

/** Write a big-endian `u8`. */
export function writeU8(bytes: Uint8Array, offset: number, value: number): void {
  writeUintBE(bytes, offset, value, 1);
}

/** Write a big-endian `u16`. */
export function writeU16BE(
  bytes: Uint8Array,
  offset: number,
  value: number,
): void {
  writeUintBE(bytes, offset, value, 2);
}

/** Write a big-endian `u32`. */
export function writeU32BE(
  bytes: Uint8Array,
  offset: number,
  value: number,
): void {
  writeUintBE(bytes, offset, value, 4);
}

/** Parse a dotted-quad IPv4 address into four bytes. */
export function ipv4ToBytes(ip: string): Uint8Array {
  const parts = ip.split(".");
  if (parts.length !== 4) {
    throw new RangeError(`Invalid IPv4 address: ${ip}`);
  }

  const bytes = new Uint8Array(4);
  for (const [index, part] of parts.entries()) {
    if (!/^\d{1,3}$/.test(part)) {
      throw new RangeError(`Invalid IPv4 address: ${ip}`);
    }
    const octet = Number(part);
    if (octet > 255) {
      throw new RangeError(`Invalid IPv4 address: ${ip}`);
    }
    bytes[index] = octet;
  }
  return bytes;
}

/** Write a dotted-quad IPv4 address as four bytes. */
export function writeIpv4(
  bytes: Uint8Array,
  offset: number,
  ip: string,
): void {
  if (offset < 0 || offset + 4 > bytes.length) {
    throw new RangeError(
      `Cannot write 4 bytes at offset ${offset}: buffer is ${bytes.length} bytes`,
    );
  }
  bytes.set(ipv4ToBytes(ip), offset);
}

/** Read four bytes as a dotted-quad IPv4 address. */
export function readIpv4(bytes: Uint8Array, offset: number): string {
  return [
    u8At(bytes, offset),
    u8At(bytes, offset + 1),
    u8At(bytes, offset + 2),
    u8At(bytes, offset + 3),
  ].join(".");
}

/**
 * Text as ASCII bytes. Throws `RangeError` on a character outside printable
 * ASCII (0x20 to 0x7E): the node id is ASCII-only, and `TextEncoder` is not
 * available in core.
 */
export function asciiToBytes(text: string): Uint8Array {
  const bytes = new Uint8Array(text.length);
  for (let index = 0; index < text.length; index += 1) {
    const code = text.charCodeAt(index);
    if (code < 0x20 || code > 0x7e) {
      throw new RangeError(`Character at index ${index} is not printable ASCII`);
    }
    bytes[index] = code;
  }
  return bytes;
}

/**
 * Bytes as ASCII text; `null` when any byte is outside printable ASCII. Never
 * throws, so it is safe on untrusted payloads.
 */
export function bytesToAscii(
  bytes: Uint8Array,
  offset: number,
  length: number,
): string | null {
  if (offset < 0 || length < 0 || offset + length > bytes.length) {
    return null;
  }
  let text = "";
  for (let index = offset; index < offset + length; index += 1) {
    const byte = bytes[index] as number;
    if (byte < 0x20 || byte > 0x7e) {
      return null;
    }
    text += String.fromCharCode(byte);
  }
  return text;
}

/**
 * Text as strict UTF-8 bytes. Throws `RangeError` on an unpaired surrogate:
 * the caller-bug equivalent of a port outside `u16`. `TextEncoder` is not
 * available in core, so this module owns the encoding.
 */
export function utf8ToBytes(text: string): Uint8Array {
  const bytes: number[] = [];
  for (let index = 0; index < text.length; index += 1) {
    let codePoint = text.charCodeAt(index);
    if (codePoint >= 0xd800 && codePoint <= 0xdbff) {
      const low = text.charCodeAt(index + 1);
      if (!(low >= 0xdc00 && low <= 0xdfff)) {
        throw new RangeError(`Unpaired high surrogate at index ${index}`);
      }
      codePoint = 0x10000 + ((codePoint - 0xd800) << 10) + (low - 0xdc00);
      index += 1;
    } else if (codePoint >= 0xdc00 && codePoint <= 0xdfff) {
      throw new RangeError(`Unpaired low surrogate at index ${index}`);
    }
    appendUtf8(bytes, codePoint);
  }
  return Uint8Array.from(bytes);
}

function appendUtf8(bytes: number[], codePoint: number): void {
  if (codePoint < 0x80) {
    bytes.push(codePoint);
  } else if (codePoint < 0x800) {
    bytes.push(0xc0 | (codePoint >> 6), 0x80 | (codePoint & 0x3f));
  } else if (codePoint < 0x10000) {
    bytes.push(
      0xe0 | (codePoint >> 12),
      0x80 | ((codePoint >> 6) & 0x3f),
      0x80 | (codePoint & 0x3f),
    );
  } else {
    bytes.push(
      0xf0 | (codePoint >> 18),
      0x80 | ((codePoint >> 12) & 0x3f),
      0x80 | ((codePoint >> 6) & 0x3f),
      0x80 | (codePoint & 0x3f),
    );
  }
}

/**
 * Strict UTF-8 text; `null` on bad lead or continuation bytes, overlong forms,
 * surrogates, values above U+10FFFF, or a sequence cut short. Never throws, so
 * it is safe on untrusted payloads.
 */
export function bytesToUtf8(
  bytes: Uint8Array,
  offset: number,
  length: number,
): string | null {
  if (offset < 0 || length < 0 || offset + length > bytes.length) {
    return null;
  }
  let text = "";
  let index = offset;
  const end = offset + length;
  while (index < end) {
    const lead = bytes[index] as number;
    index += 1;
    let codePoint: number;
    let trailing: number;
    if (lead < 0x80) {
      codePoint = lead;
      trailing = 0;
    } else if (lead >= 0xc2 && lead <= 0xdf) {
      codePoint = lead & 0x1f;
      trailing = 1;
    } else if (lead >= 0xe0 && lead <= 0xef) {
      codePoint = lead & 0x0f;
      trailing = 2;
    } else if (lead >= 0xf0 && lead <= 0xf4) {
      codePoint = lead & 0x07;
      trailing = 3;
    } else {
      return null;
    }
    if (index + trailing > end) {
      return null;
    }
    for (let step = 0; step < trailing; step += 1) {
      const byte = bytes[index] as number;
      if ((byte & 0xc0) !== 0x80) {
        return null;
      }
      codePoint = (codePoint << 6) | (byte & 0x3f);
      index += 1;
    }
    if (isIllFormed(codePoint, trailing)) {
      return null;
    }
    text += String.fromCodePoint(codePoint);
  }
  return text;
}

/** Overlong form, surrogate, or above U+10FFFF: none of them is valid UTF-8. */
function isIllFormed(codePoint: number, trailing: number): boolean {
  if (trailing === 2 && codePoint < 0x800) {
    return true;
  }
  if (trailing === 3 && codePoint < 0x10000) {
    return true;
  }
  if (codePoint >= 0xd800 && codePoint <= 0xdfff) {
    return true;
  }
  return codePoint > 0x10ffff;
}
