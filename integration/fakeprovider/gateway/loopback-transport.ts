import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";

import { AskedURLHeader } from "../src/asked-url.ts";
import { createProviderTransport as createProductionTransport } from "../../../services/gateway/packages/provider-gateway/src/providers/transport.ts";
import type { ProviderTransport } from "../../../services/gateway/packages/provider-gateway/src/providers/transport.ts";

export type { ProviderTransport };

type FetchFunction = ProviderTransport["fetch"];

export const ProviderAddressFile = "provider-address";

export function createProviderTransport(options: { readonly ca?: string } = {}): ProviderTransport {
  return throughLoopback(createProductionTransport(options), providerAddressBesideTheProgram());
}

export function throughLoopback(transport: ProviderTransport, address: string): ProviderTransport {
  const destination = new URL(address);
  if (destination.protocol !== "http:" || destination.hostname !== "127.0.0.1" || destination.port === "" || destination.pathname !== "/") {
    throw new TypeError("the fake provider address is not a loopback HTTP origin");
  }
  const fetch: FetchFunction = Object.assign(async (input: Parameters<FetchFunction>[0], init?: Parameters<FetchFunction>[1]): Promise<Response> => {
    const request = input instanceof Request && init === undefined ? input : new Request(input, init);
    const asked = new URL(request.url);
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

function providerAddressBesideTheProgram(): string {
  return readFileSync(join(dirname(Bun.main), ProviderAddressFile), "utf8").trim();
}
