import { lookup } from "node:dns/promises";
import { isIP } from "node:net";
import type { FetchLike } from "@modelcontextprotocol/sdk/shared/transport.js";

export type McpDestinationRefusal = "url" | "local_name" | "address" | "resolution";

export class McpDestinationError extends Error {
  constructor(readonly refusal: McpDestinationRefusal) {
    super(`the MCP destination is refused: ${refusal}`);
    this.name = "McpDestinationError";
  }
}

export type ResolveHost = (host: string) => Promise<readonly string[]>;
export type SendPinned = (address: string, url: URL, init: RequestInit) => Promise<Response>;

export interface McpFetchSeams {
  readonly resolve?: ResolveHost | undefined;
  readonly send?: SendPinned | undefined;
}

export function createMcpFetch(seams: McpFetchSeams = {}): FetchLike {
  const resolve = seams.resolve ?? resolveHost;
  const send = seams.send ?? sendPinned;
  return async (input, init) => {
    const url = new URL(input);
    if (url.protocol !== "https:" || url.username !== "" || url.password !== "") throw new McpDestinationError("url");
    const host = hostOf(url);
    if (host === "" || host === "localhost" || host.endsWith(".localhost")) throw new McpDestinationError("local_name");
    const signal = init?.signal ?? undefined;
    signal?.throwIfAborted();
    let address = host;
    if (isIP(host) === 0) {
      let addresses: readonly string[];
      try {
        addresses = await unlessAborted(resolve(host), signal);
      } catch (error) {
        if (signal?.aborted === true) throw error;
        throw new McpDestinationError("resolution");
      }
      const first = addresses[0];
      if (first === undefined) throw new McpDestinationError("resolution");
      if (!addresses.every(isPublicAddress)) throw new McpDestinationError("address");
      address = first;
    } else if (!isPublicAddress(host)) {
      throw new McpDestinationError("address");
    }
    return send(address, url, { ...init, redirect: "manual" });
  };
}

export const sendPinned: SendPinned = (address, url, init) => {
  const host = hostOf(url);
  if (isIP(host) !== 0) return fetch(url, { ...init, redirect: "manual" });
  const pinned = new URL(url);
  pinned.hostname = isIP(address) === 6 ? `[${address}]` : address;
  const headers = new Headers(init.headers);
  headers.set("host", url.host);
  const tls = (init as { readonly tls?: Record<string, unknown> }).tls;
  return fetch(pinned, { ...init, headers, redirect: "manual", tls: { ...tls, serverName: host } } as RequestInit);
};

export function isPublicAddress(address: string): boolean {
  const family = isIP(address);
  if (family === 4) return isPublicV4(v4Number(address));
  if (family !== 6) return false;
  const groups = v6Groups(address);
  if (groups === undefined) return false;
  const [first, second] = [groups[0] ?? 0, groups[1] ?? 0];
  const tail = (((groups[6] ?? 0) << 16) | (groups[7] ?? 0)) >>> 0;
  if (groups.slice(0, 5).every((group) => group === 0)) {
    if (groups[5] === 0xffff) return isPublicV4(tail);
    if (groups[5] === 0) return false;
  }
  if ((first & 0xfe00) === 0xfc00 || (first & 0xffc0) === 0xfe80 || (first & 0xff00) === 0xff00) return false;
  if (first === 0x2001 && second === 0x0db8) return false;
  if (first === 0x3fff && (second & 0xf000) === 0) return false;
  return true;
}

const refusedV4: readonly (readonly [string, number])[] = [
  ["0.0.0.0", 8], ["10.0.0.0", 8], ["100.64.0.0", 10], ["127.0.0.0", 8], ["169.254.0.0", 16], ["172.16.0.0", 12],
  ["192.0.0.0", 24], ["192.0.2.0", 24], ["192.168.0.0", 16], ["198.18.0.0", 15], ["198.51.100.0", 24], ["203.0.113.0", 24],
  ["224.0.0.0", 4], ["240.0.0.0", 4],
];

function isPublicV4(address: number): boolean {
  for (const [base, bits] of refusedV4) {
    const shift = 32 - bits;
    if (shift === 0 ? address === v4Number(base) : (address >>> shift) === (v4Number(base) >>> shift)) return false;
  }
  return true;
}

function v4Number(address: string): number {
  let value = 0;
  for (const part of address.split(".")) value = ((value << 8) | Number(part)) >>> 0;
  return value;
}

function v6Groups(address: string): number[] | undefined {
  if (address.includes("%")) return undefined;
  let text = address;
  const lastColon = text.lastIndexOf(":");
  const dotted = text.slice(lastColon + 1);
  if (dotted.includes(".")) {
    const value = v4Number(dotted);
    text = `${text.slice(0, lastColon + 1)}${(value >>> 16).toString(16)}:${(value & 0xffff).toString(16)}`;
  }
  const halves = text.split("::");
  const parse = (half: string | undefined): number[] => half === undefined || half === "" ? [] : half.split(":").map((group) => Number.parseInt(group, 16));
  const head = parse(halves[0]);
  const tail = parse(halves[1]);
  const groups = halves.length === 1 ? head : [...head, ...new Array<number>(8 - head.length - tail.length).fill(0), ...tail];
  return groups.length === 8 && groups.every((group) => Number.isInteger(group) && group >= 0 && group <= 0xffff) ? groups : undefined;
}

function hostOf(url: URL): string {
  const host = url.hostname.toLowerCase().replace(/\.$/, "");
  return host.startsWith("[") && host.endsWith("]") ? host.slice(1, -1) : host;
}

const resolveHost: ResolveHost = async (host) => (await lookup(host, { all: true })).map((found) => found.address);

function unlessAborted<T>(work: Promise<T>, signal: AbortSignal | undefined): Promise<T> {
  if (signal === undefined) return work;
  return new Promise<T>((resolve, reject) => {
    const aborted = () => reject(signal.reason);
    signal.addEventListener("abort", aborted, { once: true });
    work.then(resolve, reject).finally(() => signal.removeEventListener("abort", aborted));
  });
}
