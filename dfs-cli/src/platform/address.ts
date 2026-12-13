import { isIPv4 } from "node:net";

import type { NodeAddress } from "dfs-core";

/** A whole number in `[min, max]` written in plain digits, or `null`. */
export function parseInteger(text: string, min: number, max: number): number | null {
  if (!/^\d+$/.test(text)) return null;
  const value = Number(text);
  return value >= min && value <= max ? value : null;
}

/** True for an IPv4 address a peer can dial: not this host, broadcast, multicast or reserved. */
function isReachable(ip: string): boolean {
  const first = Number(ip.slice(0, ip.indexOf(".")));
  return first > 0 && first < 224;
}

/** A dotted-quad IPv4 a peer can dial, or `null`; the form a node may advertise to others. */
export function parseIpv4(text: string): string | null {
  return isIPv4(text) && isReachable(text) ? text : null;
}

/** Parse `ip:port` with a dotted-quad IPv4 a peer can reach and a port a node can be reached on, or `null`. */
export function parseAddress(text: string): NodeAddress | null {
  const parts = text.split(":");
  if (parts.length !== 2) return null;

  const [ip = "", portText = ""] = parts;
  const port = parseInteger(portText, 1, 65_535);
  return isIPv4(ip) && isReachable(ip) && port !== null ? { ip, port } : null;
}
