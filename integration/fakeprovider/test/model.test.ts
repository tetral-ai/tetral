import { afterEach, beforeEach, expect, test } from "bun:test";

import { NormalizedProviderEventType } from "../../../services/gateway/packages/lowering/src/normalized-stream.ts";
import { createProviderClientRegistry } from "../../../services/gateway/packages/provider-gateway/src/providers/clients.ts";
import { createProviderTransport } from "../../../services/gateway/packages/provider-gateway/src/providers/transport.ts";
import { validProviderRequest } from "../../../services/gateway/packages/provider-gateway/test/unit/fixtures.ts";
import { throughLoopback } from "../gateway/loopback-transport.ts";
import type { Model } from "../src/model.ts";
import { scriptedProvider } from "./support.ts";
import type { Scripted } from "./support.ts";

let fake: Scripted;
beforeEach(async () => { fake = await scriptedProvider(); });
afterEach(async () => { await fake.close(); });

const tools = ["edit", "exec_command", "view_image", "write_stdin"];
const declared = (names: readonly string[]): unknown[] => names.map((name) => ({
  name, description: name, input_schema: { type: "object", properties: { cmd: { type: "string" } }, required: name === "exec_command" ? ["cmd"] : [] },
}));

const asked = (text: string, more: Record<string, unknown> = {}): RequestInit => ({
  method: "POST",
  headers: { "content-type": "application/json", "x-api-key": "key-of-the-messages-route" },
  body: JSON.stringify({
    model: "claude-opus-5-5", max_tokens: 4096, stream: true,
    system: [{ type: "text", text: "The computers: comp_00000000000000aa (user), comp_00000000000000bb (cloud)." }],
    tools: declared(tools),
    messages: [{ role: "user", content: [{ type: "text", text }] }],
    ...more,
  }),
});

const textOf = (stream: string): string => stream.split("\n")
  .filter((line) => line.startsWith("data:"))
  .map((line) => JSON.parse(line.slice(5)) as { delta?: { type?: string; text?: string } })
  .map((frame) => frame.delta?.type === "text_delta" ? frame.delta.text ?? "" : "")
  .join("");

const tell = async (model: Model): Promise<void> => {
  const answer = await fetch(`${fake.url}/_control/model`, { method: "POST", body: JSON.stringify(model) });
  expect(answer.status).toBe(200);
};

const decisions = async (seed: number, count: number): Promise<string[]> => {
  const provider = await scriptedProvider();
  try {
    const told = await fetch(`${provider.url}/_control/model`, { method: "POST", body: JSON.stringify({ seed, sessions: [{ marker: "session-one", tools }], max_tool_rounds: 4 }) });
    expect(told.status).toBe(200);
    for (let index = 0; index < count; index += 1) {
      const messages = Array.from({ length: 2 * index + 1 }, (_, at) => ({ role: at % 2 === 0 ? "user" : "assistant", content: [{ type: "text", text: `message ${at} of session-one` }] }));
      await (await fetch(`${provider.url}/v1/messages`, asked("unused", { messages }))).text();
    }
    const state = await provider.state();
    expect(state.violations).toEqual([]);
    return state.arrivals.map((arrival) => arrival.decision);
  } finally {
    await provider.close();
  }
};

test("the model answers a told Session's requests by its seed: one seed decides the same again, another seed otherwise, and calls name the computers the request shows", async () => {
  const first = await decisions(7, 12);
  expect(await decisions(7, 12)).toEqual(first);
  expect(await decisions(8, 12)).not.toEqual(first);
  expect(first.every((decision) => decision !== "")).toBe(true);
  const computers = first.join(" ").match(/comp_[0-9a-f]{16}/g) ?? [];
  expect(computers.length).toBeGreaterThan(0);
  expect(computers.every((computer) => computer === "comp_00000000000000aa" || computer === "comp_00000000000000bb")).toBe(true);
}, 30_000);

test("a request that declares other tools than the test told for its Session is a violation and is not answered", async () => {
  await tell({ seed: 1, sessions: [{ marker: "session-one", tools }], max_tool_rounds: 4 });
  const answer = await fetch(`${fake.url}/v1/messages`, asked("hello from session-one", { tools: declared(["exec_command", "view_image", "write_stdin"]) }));
  expect(answer.status).toBe(599);
  await answer.text();
  expect((await fake.state()).violations).toEqual(["a request of session-one declared the tools [exec_command, view_image, write_stdin]; want [edit, exec_command, view_image, write_stdin]"]);
});

test("a request that names none of the told Sessions is a violation", async () => {
  await tell({ seed: 1, sessions: [{ marker: "session-one", tools }], max_tool_rounds: 4 });
  const answer = await fetch(`${fake.url}/v1/messages`, asked("hello from nobody"));
  expect(answer.status).toBe(599);
  await answer.text();
  expect((await fake.state()).violations).toEqual(["a request to the model names 0 of the Sessions the test told of; want one"]);
});

test("a request that comes with another key than the test told for its Session is a violation, and one with that key is answered", async () => {
  await tell({ seed: 1, sessions: [{ marker: "session-one", tools, credential: "another-key" }], max_tool_rounds: 0 });
  const refused = await fetch(`${fake.url}/v1/messages`, asked("hello from session-one"));
  expect(refused.status).toBe(599);
  await refused.text();
  expect((await fake.state()).violations).toEqual(["a request of session-one came with a key that is not the one the test told of"]);
  await tell({ seed: 1, sessions: [{ marker: "session-one", tools, credential: "key-of-the-messages-route" }], max_tool_rounds: 0 });
  const answered = await fetch(`${fake.url}/v1/messages`, asked("hello from session-one"));
  expect(answered.status).toBe(200);
  await answered.text();
});

test("a request whose history leaves a call without its result, or holds a result of no call, is a violation; one whose calls each have their result is answered", async () => {
  await tell({ seed: 1, sessions: [{ marker: "session-one", tools }], max_tool_rounds: 0 });
  const said = { role: "user", content: [{ type: "text", text: "hello from session-one" }] };
  const called = { role: "assistant", content: [{ type: "tool_use", id: "call_a", name: "exec_command", input: {} }, { type: "tool_use", id: "call_b", name: "edit", input: {} }] };
  const result = (id: string): unknown => ({ type: "tool_result", tool_use_id: id, content: "Process with session ID 1000 has ended." });
  for (const [history, violation] of [
    [[said, called, { role: "user", content: [result("call_a")] }], "message 3 holds the results of [call_a] after the calls [call_a, call_b]"],
    [[said, called, { role: "assistant", content: [{ type: "text", text: "and then" }] }], "message 3 follows the calls call_a, call_b with no result between"],
    [[said, { role: "assistant", content: [{ type: "text", text: "nothing called" }] }, { role: "user", content: [result("call_z")] }], "message 3 holds the results of [call_z] after the calls []"],
  ] as const) {
    const refused = await fetch(`${fake.url}/v1/messages`, asked("unused", { messages: history }));
    expect(refused.status).toBe(599);
    await refused.text();
    expect((await fake.state()).violations.at(-1)).toBe(`a request of session-one holds a history no model takes: ${violation}`);
  }
  const paired = await fetch(`${fake.url}/v1/messages`, asked("unused", { messages: [said, called, { role: "user", content: [result("call_b"), result("call_a")] }] }));
  expect(paired.status).toBe(200);
  await paired.text();
});

test("a turn that has had its rounds of calls is finished with text, and with an object where the request asks for one", async () => {
  await tell({ seed: 3, sessions: [{ marker: "session-one", tools }], max_tool_rounds: 0 });
  expect(textOf(await (await fetch(`${fake.url}/v1/messages`, asked("hello from session-one"))).text())).toBe("Done for session-one after 1 messages.");
  const schema = { type: "object", properties: { verdict: { type: "string", enum: ["allow", "deny"] }, count: { type: "integer" } }, required: ["verdict", "count"] };
  const object = textOf(await (await fetch(`${fake.url}/v1/messages`, asked("again from session-one", { output_config: { format: { type: "json_schema", schema } } }))).text());
  expect(JSON.parse(object)).toEqual({ verdict: "allow", count: 1 });
  expect((await fake.state()).arrivals.map((arrival) => [arrival.session, arrival.decision])).toEqual([["session-one", "finish"], ["session-one", "finish object"]]);
});

test("a request limited once is answered 429 with no wait, and the same request asked again is not limited", async () => {
  await tell({ seed: 5, sessions: [{ marker: "session-one", tools }], max_tool_rounds: 4, rate_limit_percent: 100 });
  const limited = await fetch(`${fake.url}/v1/messages`, asked("hello from session-one"));
  expect([limited.status, limited.headers.get("retry-after")]).toEqual([429, "0"]);
  await limited.text();
  const again = await fetch(`${fake.url}/v1/messages`, asked("hello from session-one"));
  expect(again.status).toBe(200);
  await again.text();
  expect((await fake.state()).arrivals.map((arrival) => arrival.decision === "rate limit")).toEqual([true, false]);
});

test("a Session whose request was limited or cut is failed no further request until the model has finished its turn", async () => {
  await tell({ seed: 5, sessions: [{ marker: "session-one", tools }, { marker: "session-two", tools }], max_tool_rounds: 2, rate_limit_percent: 100 });
  const history = (marker: string, rounds: number): unknown[] => [
    { role: "user", content: [{ type: "text", text: `hello from ${marker}` }] },
    ...Array.from({ length: rounds }, (_, round) => [
      { role: "assistant", content: [{ type: "tool_use", id: `call_${round}`, name: "exec_command", input: {} }] },
      { role: "user", content: [{ type: "tool_result", tool_use_id: `call_${round}`, content: "done" }] },
    ]).flat(),
  ];
  const statusOf = async (marker: string, rounds: number, next: readonly unknown[] = []): Promise<number> => {
    const answer = await fetch(`${fake.url}/v1/messages`, asked("unused", { messages: [...history(marker, rounds), ...next] }));
    await answer.text();
    return answer.status;
  };
  expect(await statusOf("session-one", 0)).toBe(429);
  expect(await statusOf("session-one", 0)).toBe(200);
  expect(await statusOf("session-two", 0)).toBe(429);
  expect(await statusOf("session-one", 1)).toBe(200);
  expect(await statusOf("session-one", 2)).toBe(200);
  expect((await fake.state()).arrivals.map((arrival) => [arrival.session, arrival.decision.startsWith("finish") || arrival.decision === "rate limit" ? arrival.decision : "calls"])).toEqual([
    ["session-one", "rate limit"], ["session-one", "calls"], ["session-two", "rate limit"], ["session-one", "calls"], ["session-one", "finish"],
  ]);
  const nextTurn = [{ role: "assistant", content: [{ type: "text", text: "Done." }] }, { role: "user", content: [{ type: "text", text: "and again" }] }];
  expect(await statusOf("session-one", 2, nextTurn)).toBe(429);
});

test("the usage a reply states is the usage the production client reads", async () => {
  const transport = throughLoopback(createProviderTransport(), fake.url);
  try {
    const registry = createProviderClientRegistry({ fetch: transport.fetch });
    await fake.expect({ id: "stated", route: "anthropic-messages", answer: { kind: "reply", events: [{ type: "text", text: "Counted." }], usage: { input_tokens: 4321, output_tokens: 87 } } });
    const read: unknown[] = [];
    const credential = { source: "platform", authType: "provider_api_key", providerId: "anthropic", supplyMode: "anthropic-api-key", platformKey: { keyId: "pfk_1", providerId: "anthropic", key: "test-anthropic-platform-key", weight: 1, priority: 0, cacheScope: "scope" } } as const;
    for await (const event of registry.stream({ request: validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } }), credential })) {
      if (event.type === NormalizedProviderEventType.Finish) read.push([event.finish.usage?.inputTotalTokens, event.finish.usage?.outputTotalTokens]);
    }
    expect(read).toEqual([[4321, 87]]);
    await fake.expect({ id: "chat", route: "openai-chat", answer: { kind: "reply", events: [], usage: { input_tokens: 1, output_tokens: 1 } } }).then(() => { throw new Error("the Chat route took a stated usage"); }, (refused) => expect(String(refused)).toContain("states its usage only"));
  } finally {
    await transport.close(new Date(Date.now() + 2_000));
  }
}, 20_000);
