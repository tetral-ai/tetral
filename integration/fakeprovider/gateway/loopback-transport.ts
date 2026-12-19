import { existsSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";

import { AskedURLHeader } from "../src/asked-url.ts";
import { createProviderTransport as createProductionTransport } from "../../../services/gateway/packages/provider-gateway/src/providers/transport.ts";
import type { ProviderTransport } from "../../../services/gateway/packages/provider-gateway/src/providers/transport.ts";

export type { ProviderTransport };

type FetchFunction = ProviderTransport["fetch"];

export const ProviderAddressFile = "provider-address";
export const ProviderAddressesFile = "provider-addresses";

export function createProviderTransport(options: { readonly ca?: string } = {}): ProviderTransport {
  const besides = join(dirname(Bun.main), ProviderAddressesFile);
  const receivers = existsSync(besides) ? JSON.parse(readFileSync(besides, "utf8")) as Record<string, string> : {};
  return throughLoopback(createProductionTransport(options), providerAddressBesideTheProgram(), receivers);
}

export function throughLoopback(transport: ProviderTransport, address: string, receivers: Readonly<Record<string, string>> = {}): ProviderTransport {
  const destinations = new Map([["", loopbackOrigin(address)], ...Object.entries(receivers).map(([asked, receiver]) => [asked, loopbackOrigin(receiver)] as const)]);
  const fetch: FetchFunction = Object.assign(async (input: Parameters<FetchFunction>[0], init?: Parameters<FetchFunction>[1]): Promise<Response> => {
    const request = input instanceof Request && init === undefined ? input : new Request(input, init);
    const asked = new URL(request.url);
    const destination = destinations.get(asked.origin) ?? destinations.get("") as URL;
    const headers = new Headers(request.headers);
    headers.set(AskedURLHeader, request.url);
    return transport.fetch(new Request(new URL(asked.pathname + asked.search, destination), {
      method: request.method,
      headers,
      ...(request.body === null ? {} : { body: request.body, duplex: "half" }),
      signal: request.signal,
      redirect: request.redirect,
    } as RequestInit));
  }, { preconnect: transport.fetch.preconnect });
  return { fetch, close: transport.close };
}

function loopbackOrigin(address: string): URL {
  const origin = new URL(address);
  if (origin.protocol !== "http:" || origin.hostname !== "127.0.0.1" || origin.port === "" || origin.pathname !== "/") {
    throw new TypeError("the fake provider address is not a loopback HTTP origin");
  }
  return origin;
}

function providerAddressBesideTheProgram(): string {
  return readFileSync(join(dirname(Bun.main), ProviderAddressFile), "utf8").trim();
}
