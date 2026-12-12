import { isIPv4 } from "node:net";

export interface Address {
  readonly ip: string;
  readonly port: number;
}

/** A whole number in `[min, max]` written in plain digits, or `null`. */
export function parseInteger(text: string, min: number, max: number): number | null {
  if (!/^\d+$/.test(text)) return null;
  const value = Number(text);
  return value >= min && value <= max ? value : null;
}

/** Parse `ip:port` with a dotted-quad IPv4 and a port a node can be reached on, or `null`. */
export function parseAddress(text: string): Address | null {
  const parts = text.split(":");
  if (parts.length !== 2) return null;

  const [ip = "", portText = ""] = parts;
  const port = parseInteger(portText, 1, 65_535);
  return isIPv4(ip) && port !== null ? { ip, port } : null;
}
