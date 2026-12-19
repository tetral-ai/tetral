import { afterEach, beforeEach, expect, test } from "bun:test";

import { createProviderClientRegistry } from "../../../services/gateway/packages/provider-gateway/src/providers/clients.ts";
import type { ResolvedProviderCredential } from "../../../services/gateway/packages/provider-gateway/src/providers/credentials.ts";
import { createProviderTransport } from "../../../services/gateway/packages/provider-gateway/src/providers/transport.ts";
import type { ProviderTransport } from "../../../services/gateway/packages/provider-gateway/src/providers/transport.ts";
import { validProviderRequest } from "../../../services/gateway/packages/provider-gateway/test/unit/fixtures.ts";
import { throughLoopback } from "../gateway/loopback-transport.ts";
import { scriptedProvider } from "./support.ts";
import type { Scripted } from "./support.ts";

const asked = "https://api.anthropic.com/v1/messages";
const model = { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" };
const credential: ResolvedProviderCredential = { source: "platform", authType: "provider_api_key", providerId: "anthropic", supplyMode: "anthropic-api-key", platformKey: { keyId: "pfk_1", providerId: "anthropic", key: "test-anthropic-platform-key", weight: 1, priority: 0, cacheScope: "scope" } };
const hello = { kind: "reply", events: [{ type: "text", text: "Hello from the fake." }] } as const;

let fake: Scripted;
let transport: ProviderTransport;
beforeEach(async () => {
  fake = await scriptedProvider();
  transport = throughLoopback(createProviderTransport(), fake.url);
});
afterEach(async () => {
  await transport.close(new Date(Date.now() + 2_000));
  await fake.close();
});

async function reply(): Promise<string> {
  let text = "";
  for await (const event of createProviderClientRegistry({ fetch: transport.fetch }).stream({ request: validProviderRequest({ model }), credential })) {
    if (event.type === "text-delta") text += event.text.text;
  }
  return text;
}

test("a redirect to an address outside the provider's allowlist is refused before a second request is sent", async () => {
  await fake.expect({ id: "redirected", answer: { kind: "redirect", status: 307, location: "https://provider.invalid/v1/messages" } });
  await fake.expect({ id: "never", answer: hello });
  const refused = await reply().catch((error: unknown) => error);
  expect(refused).toBeInstanceOf(Error);
  expect((await fake.reached("redirected", "finished", 5_000)).status).toBe(200);
  const state = await fake.state();
  expect([state.arrivals.map((arrival) => arrival.url), state.unmet, state.violations]).toEqual([[asked], ["never"], []]);
});

test("the state asked for without bodies holds each request that arrived without its body, its headers and its reply, and all else as the whole state holds it", async () => {
  await fake.expect({ id: "answered", answer: hello });
  await fake.expect({ id: "never", answer: hello });
  expect(await reply()).toBe("Hello from the fake.");
  const whole = await fake.state();
  expect(whole.arrivals.map((arrival) => [arrival.body !== "", Object.keys(arrival.headers).length > 0, arrival.reply.includes("fake.")])).toEqual([[true, true, true]]);
  const light: unknown = await (await fetch(`${fake.url}/_control/state?without=bodies`)).json();
  expect(light).toEqual({ ...whole, arrivals: whole.arrivals.map(({ body: _, headers: __, reply: ___, ...arrival }) => arrival) });
});

test("the state asked for as a count only holds how many requests arrived and how many violations were recorded", async () => {
  const count = async (): Promise<unknown> => await (await fetch(`${fake.url}/_control/state?only=count`)).json();
  expect(await count()).toEqual({ arrived: 0, violations: 0 });
  await fake.expect({ id: "answered", answer: hello });
  expect(await reply()).toBe("Hello from the fake.");
  expect(await count()).toEqual({ arrived: 1, violations: 0 });
  expect(await reply().catch((error: unknown) => error)).toBeInstanceOf(Error);
  expect([await count(), (await fake.state()).violations.length]).toEqual([{ arrived: 2, violations: 1 }, 1]);
});

test("a redirect inside the allowlist is followed by a second request that arrives under the address it was redirected to", async () => {
  await fake.expect({ id: "redirected", answer: { kind: "redirect", status: 307, location: `${asked}?hop=2` } });
  await fake.expect({ id: "followed", answer: hello });
  expect(await reply()).toBe("Hello from the fake.");
  const state = await fake.state();
  expect(state.arrivals.map((arrival) => [arrival.expectation, arrival.url, arrival.method, arrival.credential, arrival.body === state.arrivals[0]?.body])).toEqual([
    ["redirected", asked, "POST", "test-anthropic-platform-key", true],
    ["followed", `${asked}?hop=2`, "POST", "test-anthropic-platform-key", true],
  ]);
});

test("a request keeps its method, headers and streamed body and names the address it was sent to", async () => {
  await fake.expect({ id: "sent", answer: hello });
  const body = new ReadableStream<Uint8Array>({ start(controller) { controller.enqueue(new TextEncoder().encode('{"model":"m","max_tokens":8,"stream":true,')); controller.enqueue(new TextEncoder().encode('"messages":[{"role":"user","content":"hi"}]}')); controller.close(); } });
  const answer = await transport.fetch(new Request(`${asked}?beta=true`, { method: "POST", headers: { "content-type": "application/json", "x-api-key": "test-key", "x-kept": "as sent" }, body, redirect: "manual", duplex: "half" } as RequestInit));
  expect(answer.status).toBe(200);
  expect(await answer.text()).toContain("message_stop");
  const arrival = (await fake.reached("sent", "finished", 5_000)).arrival;
  expect([arrival?.url, arrival?.method, arrival?.credential, arrival?.headers["x-kept"], arrival?.body]).toEqual([`${asked}?beta=true`, "POST", "test-key", "as sent", '{"model":"m","max_tokens":8,"stream":true,"messages":[{"role":"user","content":"hi"}]}']);
});

test("a request is sent by the production transport: it must redirect by hand, its cancellation reaches the provider, and closing ends the same transport", async () => {
  await expect(transport.fetch(asked, { method: "POST", body: "{}" })).rejects.toThrow("Provider transport requires allowlisted manual redirects");
  await fake.expect({ id: "stalled", answer: { kind: "reply", events: [{ type: "text", text: "one two three four" }], cut: { kind: "stall", after_chunks: 1 } } });
  const caller = new AbortController();
  const answer = await transport.fetch(new Request(asked, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ model: "m", max_tokens: 8, stream: true, messages: [{ role: "user", content: "hi" }] }), signal: caller.signal, redirect: "manual" }));
  const reader = answer.body!.getReader();
  expect((await reader.read()).done).toBe(false);
  caller.abort(new Error("the caller left"));
  await expect(reader.read()).rejects.toThrow("the caller left");
  expect((await fake.reached("stalled", "disconnected", 5_000)).status).toBe(200);
  const closing = Date.now();
  await transport.close(new Date(Date.now() + 2_000));
  expect(Date.now() - closing).toBeLessThan(1_000);
  await expect(transport.fetch(asked, { method: "POST", body: "{}", redirect: "manual" })).rejects.toThrow("Provider transport is closing");
  expect((await fake.state()).arrivals.length).toBe(1);
});

test("an address that is not a loopback HTTP origin is refused", () => {
  const production = createProviderTransport();
  for (const address of ["https://127.0.0.1:4000", "http://localhost:4000", "http://127.0.0.1", "http://127.0.0.1:4000/v1", "http://10.0.0.1:4000"]) {
    expect(() => throughLoopback(production, address)).toThrow("the fake provider address is not a loopback HTTP origin");
  }
  return production.close();
});
