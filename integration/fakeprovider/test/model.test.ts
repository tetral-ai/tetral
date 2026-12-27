import { afterEach, beforeEach, expect, test } from "bun:test";

import { NormalizedProviderEventType } from "../../../services/gateway/packages/lowering/src/normalized-stream.ts";
import { ProviderContextRole } from "../../../services/gateway/packages/protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.ts";
import { createProviderClientRegistry } from "../../../services/gateway/packages/provider-gateway/src/providers/clients.ts";
import { createProviderTransport } from "../../../services/gateway/packages/provider-gateway/src/providers/transport.ts";
import { validProviderRequest } from "../../../services/gateway/packages/provider-gateway/test/unit/fixtures.ts";
import { throughLoopback } from "../gateway/loopback-transport.ts";
import { SubAgentTools } from "../src/model.ts";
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
    system: [{ type: "text", text: "The computers: comp_00000000000000aa (persistent machine), comp_00000000000000bb (ephemeral sandbox)." }],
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

const kindOf = (decision: string): string =>
  decision === "finish object" || decision === "rate limit" ? decision : decision.startsWith("finish") ? "finish" : decision.startsWith("cut ") ? "cut" : "calls";

const tell = async (model: Model): Promise<void> => {
  const answer = await fetch(`${fake.url}/_control/model`, { method: "POST", body: JSON.stringify(model) });
  expect(answer.status).toBe(200);
};

const decisions = async (seed: string, count: number): Promise<string[]> => {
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
  const first = await decisions("7", 12);
  expect(await decisions("7", 12)).toEqual(first);
  expect(await decisions("8", 12)).not.toEqual(first);
  expect(first.every((decision) => decision !== "")).toBe(true);
  const computers = first.join(" ").match(/comp_[0-9a-f]{16}/g) ?? [];
  expect(computers.length).toBeGreaterThan(0);
  expect(computers.every((computer) => computer === "comp_00000000000000aa" || computer === "comp_00000000000000bb")).toBe(true);
}, 30_000);

test("a request that declares other tools than the test told for its Session is a violation and is not answered", async () => {
  await tell({ seed: "1", sessions: [{ marker: "session-one", tools }], max_tool_rounds: 4 });
  const answer = await fetch(`${fake.url}/v1/messages`, asked("hello from session-one", { tools: declared(["exec_command", "view_image", "write_stdin"]) }));
  expect(answer.status).toBe(599);
  await answer.text();
  expect((await fake.state()).violations).toEqual(["a request of session-one declared the tools [exec_command, view_image, write_stdin]; want [edit, exec_command, view_image, write_stdin]"]);
});

test("a request that names none of the told Sessions is a violation", async () => {
  await tell({ seed: "1", sessions: [{ marker: "session-one", tools }], max_tool_rounds: 4 });
  const answer = await fetch(`${fake.url}/v1/messages`, asked("hello from nobody"));
  expect(answer.status).toBe(599);
  await answer.text();
  expect((await fake.state()).violations).toEqual(["a request to the model names 0 of the Sessions the test told of; want one"]);
});

test("a request that comes with another key than the test told for its Session is a violation, also where it meets an expectation with a decision, and one with that key is answered", async () => {
  const comes = (): Promise<Response> => fetch(`${fake.url}/v1/messages`, asked("hello from session-one"));
  const violation = "a request of session-one came with a key that is not the one the test told of";
  await tell({ seed: "1", sessions: [{ marker: "session-one", tools, credential: "another-key" }], max_tool_rounds: 0 });
  expect((await comes()).status).toBe(599);
  expect((await fake.state()).violations).toEqual([violation]);
  const expectation = { id: "told", contains: "hello from session-one", decision: "finish", answer: { kind: "reply", events: [{ type: "text", text: "Told by the test." }] } };
  expect((await fetch(`${fake.url}/_control/expectations`, { method: "POST", body: JSON.stringify(expectation) })).status).toBe(200);
  expect((await comes()).status).toBe(599);
  expect((await fake.state()).violations).toEqual([violation, violation]);
  await tell({ seed: "1", sessions: [{ marker: "session-one", tools, credential: "key-of-the-messages-route" }], max_tool_rounds: 0 });
  expect([textOf(await (await comes()).text()), (await comes()).status]).toEqual(["Told by the test.", 200]);
  expect((await fake.state()).arrivals.map((arrival) => `${arrival.expectation} ${arrival.session} ${arrival.decision}`).slice(2, 3)).toEqual(["told session-one finish"]);
});

test("a request whose history leaves a call without its result, or holds a result of no call, is a violation; one whose calls each have their result is answered", async () => {
  await tell({ seed: "1", sessions: [{ marker: "session-one", tools }], max_tool_rounds: 0 });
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

test("the model reads one history alike from the route of each of the seven providers, and holds each request to the key, address and model told for its Session", async () => {
  const transport = throughLoopback(createProviderTransport(), fake.url);
  try {
    const registry = createProviderClientRegistry({ fetch: transport.fetch });
    const context = [
      { role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER, content: [{ text: { text: "Work for wire-session." } }] },
      { role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT, content: [{ text: { text: "I look first." } }, { toolCall: { modelToolCallId: "call_wire_1", name: "exec_command", inputJson: JSON.stringify({ cmd: "ls" }) } }] },
      { role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT, content: [{ toolResult: { modelToolCallId: "call_wire_1", isError: false, text: "Process with session ID 7 has ended with exit code 0", parts: [] } }] },
    ];
    const tools = [{ name: "exec_command", description: "Run a command.", function: { inputSchemaJson: JSON.stringify({ type: "object", properties: { cmd: { type: "string" } }, required: ["cmd"] }), outputSchemaJson: undefined } }];
    const providers = [
      ["anthropic", "claude-opus-5-5", "claude-opus-5-5", "anthropic-api-key", "https://api.anthropic.com/v1/messages"],
      ["openai", "gpt-6.2-astra", "gpt-6.2-astra", "openai-api-key", "https://api.openai.com/v1/responses"],
      ["deepseek", "deepseek-flash", "deepseek-flash", "deepseek-api-key", "https://api.deepseek.com/chat/completions"],
      ["moonshotai", "kimi-k3.1-pro", "kimi-k3.1-pro", "moonshotai-api-key", "https://api.moonshot.cn/v1/chat/completions"],
      ["zai", "glm-5.4", "glm-5.4", "zai-api-key", "https://api.z.ai/api/paas/v4/chat/completions"],
      ["stepfun", "step-5", "step-5", "stepfun-api-key", "https://api.stepfun.com/v1/chat/completions"],
      ["minimax", "minimax-m4", "MiniMax-M4", "minimax-api-key", "https://api.minimax.cn/anthropic/v1/messages"],
    ] as const;
    const standard: Partial<Record<string, { readonly baseURL: string; readonly apiModelId: string }>> = {
      "moonshotai-api-key": { baseURL: "https://api.moonshot.cn/v1", apiModelId: "kimi-k3.1-pro" },
      "zai-api-key": { baseURL: "https://api.z.ai/api/paas/v4", apiModelId: "glm-5.4" },
    };
    const asks = async (providerId: (typeof providers)[number][0], modelId: string, supplyMode: (typeof providers)[number][3], key: string): Promise<void> => {
      const credential = { source: "session", authType: "provider_api_key", providerId, supplyMode, vaultId: "vlt_1", credentialId: `cred_${providerId}`, accessMode: "user_api_key", apiKey: key, ...(standard[supplyMode] === undefined ? {} : { endpoint: standard[supplyMode] }) } as const;
      try {
        for await (const _ of registry.stream({ request: validProviderRequest({ model: { providerId, modelId, variant: "" }, context, tools }), credential })) continue;
      } catch {
        return;
      }
    };
    for (const [providerId, modelId, apiModelId, supplyMode, url] of providers) {
      const key = `test-${providerId}-wire-key`;
      await tell({ seed: "7", max_tool_rounds: 4, sessions: [{ marker: "wire-session", tools: ["exec_command"], credential: key, model: apiModelId, url }] });
      await asks(providerId, modelId, supplyMode, key);
    }
    const alike = await fake.state();
    expect(alike.violations).toEqual([]);
    expect(alike.arrivals.map((arrival) => [arrival.url, arrival.credential])).toEqual(providers.map(([providerId, , , , url]) => [url, `test-${providerId}-wire-key`]));
    const decided = alike.arrivals.map((arrival) => arrival.decision);
    expect(decided[0]).not.toBe("");
    expect(decided).toEqual(providers.map(() => decided[0]!));

    await tell({ seed: "7", max_tool_rounds: 4, sessions: [{ marker: "wire-session", tools: ["exec_command"], credential: "test-openai-wire-key", url: "https://api.deepseek.com/" }] });
    await asks("openai", "gpt-6.2-astra", "openai-api-key", "test-openai-wire-key");
    await tell({ seed: "7", max_tool_rounds: 4, sessions: [{ marker: "wire-session", tools: ["exec_command"], credential: "test-zai-wire-key", model: "glm-5.2" }] });
    await asks("zai", "glm-5.4", "zai-api-key", "test-zai-wire-key");
    expect((await fake.state()).violations).toEqual([
      "a request of wire-session was sent to https://api.openai.com/v1/responses; want an address under https://api.deepseek.com/",
      "a request of wire-session asked the model glm-5.4; want glm-5.2",
    ]);
  } finally {
    await transport.close(new Date(Date.now() + 2_000));
  }
}, 20_000);

test("a turn that has had its rounds of calls is finished with text, and with an object where the request asks for one", async () => {
  await tell({ seed: "3", sessions: [{ marker: "session-one", tools }], max_tool_rounds: 0 });
  expect(textOf(await (await fetch(`${fake.url}/v1/messages`, asked("hello from session-one"))).text())).toBe("Done for session-one after 1 messages.");
  const schema = { type: "object", properties: { verdict: { type: "string", enum: ["allow", "deny"] }, count: { type: "integer" } }, required: ["verdict", "count"] };
  const object = textOf(await (await fetch(`${fake.url}/v1/messages`, asked("again from session-one", { output_config: { format: { type: "json_schema", schema } } }))).text());
  expect(JSON.parse(object)).toEqual({ verdict: "allow", count: 1 });
  expect((await fake.state()).arrivals.map((arrival) => [arrival.session, kindOf(arrival.decision)])).toEqual([["session-one", "finish"], ["session-one", "finish object"]]);
});

test("a request limited once is answered 429 with no wait, and the same request asked again is not limited", async () => {
  await tell({ seed: "5", sessions: [{ marker: "session-one", tools }], max_tool_rounds: 4, rate_limit_percent: 100 });
  const limited = await fetch(`${fake.url}/v1/messages`, asked("hello from session-one"));
  expect([limited.status, limited.headers.get("retry-after")]).toEqual([429, "0"]);
  await limited.text();
  const again = await fetch(`${fake.url}/v1/messages`, asked("hello from session-one"));
  expect(again.status).toBe(200);
  await again.text();
  expect((await fake.state()).arrivals.map((arrival) => arrival.decision === "rate limit")).toEqual([true, false]);
});

test("a Session whose request was limited or cut is failed no further request until the model has finished its turn", async () => {
  await tell({ seed: "5", sessions: [{ marker: "session-one", tools }, { marker: "session-two", tools }], max_tool_rounds: 2, rate_limit_percent: 100 });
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
  expect((await fake.state()).arrivals.map((arrival) => [arrival.session, kindOf(arrival.decision)])).toEqual([
    ["session-one", "rate limit"], ["session-one", "calls"], ["session-two", "rate limit"], ["session-one", "calls"], ["session-one", "finish"],
  ]);
  const nextTurn = [{ role: "assistant", content: [{ type: "text", text: "Done." }] }, { role: "user", content: [{ type: "text", text: "and again" }] }];
  expect(await statusOf("session-one", 2, nextTurn)).toBe(429);
});

const everyTool = [...tools, ...SubAgentTools];
const opensAChild = { name: "spawn_agent", description: "spawn_agent", input_schema: { type: "object", properties: { task_name: { type: "string" }, prompt: { type: "string" }, fork_turns: { type: "string" } }, required: ["task_name", "prompt"] } };
const declaredByALead = (): unknown[] => [...declared(everyTool.filter((name) => name !== "spawn_agent")), opensAChild];
const said = (text: string): unknown => ({ role: "user", content: [{ type: "text", text }] });
const called = (id: string, name: string, input: Record<string, unknown>): unknown => ({ role: "assistant", content: [{ type: "tool_use", id, name, input }] });
const resulted = (id: string, content: string, failed = false): unknown => ({ role: "user", content: [{ type: "tool_result", tool_use_id: id, content, ...(failed ? { is_error: true } : {}) }] });

const decided = async (model: Model, requests: readonly RequestInit[]): Promise<{ readonly decisions: string[]; readonly violations: readonly string[]; readonly threads: string[] }> => {
  const provider = await scriptedProvider();
  try {
    const told = await fetch(`${provider.url}/_control/model`, { method: "POST", body: JSON.stringify(model) });
    expect(told.status).toBe(200);
    for (const request of requests) await (await fetch(`${provider.url}/v1/messages`, request)).text();
    const state = await provider.state();
    return { decisions: state.arrivals.map((arrival) => arrival.decision), violations: state.violations, threads: state.arrivals.map((arrival) => arrival.thread) };
  } finally {
    await provider.close();
  }
};

test("a sub-agent's request is decided as its own thread's: it takes none of its parent's decisions, and a failure of the one thread spends nothing of the other", async () => {
  const model: Model = { seed: "11", sessions: [{ marker: "session-one", tools, sub_agents: true }], max_tool_rounds: 4, rate_limit_percent: 100 };
  const ofTheLead = asked("message 1 of session-one", { tools: declaredByALead() });
  const ofAChild = (task: string): RequestInit => asked(`[[thread ${task}]] do a part of the work of session-one`);
  const limited = await decided(model, [ofTheLead, ofAChild("kid-1-0"), ofAChild("kid-1-1"), ofTheLead, ofAChild("kid-1-0")]);
  expect(limited.violations).toEqual([]);
  expect(limited.threads).toEqual(["main", "kid-1-0", "kid-1-1", "main", "kid-1-0"]);
  expect(limited.decisions.map(kindOf)).toEqual(["rate limit", "rate limit", "rate limit", "calls", "calls"]);
  const free = await decided({ ...model, rate_limit_percent: 0, max_tool_rounds: 9 }, Array.from({ length: 12 }, (_, at) => [
    asked("unused", { messages: Array.from({ length: 2 * at + 1 }, (_, n) => n % 2 === 0 ? said(`[[thread kid-1-0]] part ${n} of session-one`) : { role: "assistant", content: [{ type: "text", text: "on it" }] }) }),
    asked("unused", { messages: Array.from({ length: 2 * at + 1 }, (_, n) => n % 2 === 0 ? said(`[[thread kid-1-1]] part ${n} of session-one`) : { role: "assistant", content: [{ type: "text", text: "on it" }] }) }),
  ]).flat());
  expect(free.violations).toEqual([]);
  const of = (thread: string): string[] => free.decisions.filter((_, at) => free.threads[at] === thread).map((decision) => decision.replaceAll(thread, "the child"));
  expect(of("kid-1-0").length).toBe(12);
  expect(of("kid-1-0")).not.toEqual(of("kid-1-1"));
}, 30_000);

test("the main thread of a Session with sub-agents must declare the seven sub-agent tools and a child none of them; a Session is named by its whole marker", async () => {
  const model: Model = { seed: "1", sessions: [{ marker: "session-1", tools, sub_agents: true }, { marker: "session-10", tools }], max_tool_rounds: 0 };
  const result = await decided(model, [
    asked("message 1 of session-1", { tools: declaredByALead() }),
    asked("message 1 of session-1"),
    asked("[[thread kid-1-0]] do a part of the work of session-1"),
    asked("[[thread kid-1-0]] do a part of the work of session-1", { tools: declaredByALead() }),
    asked("message 1 of session-1", { tools: [...declared(everyTool.filter((name) => name !== "spawn_agent")), { ...opensAChild, input_schema: { type: "object", properties: { task_name: { type: "string" } }, required: ["task_name"] } }] }),
    asked("message 1 of session-10"),
    asked("message 1 of session-10", { tools: declaredByALead() }),
  ]);
  expect(result.decisions.map((decision) => decision === "" ? "refused" : kindOf(decision))).toEqual(["finish", "refused", "finish", "refused", "refused", "finish", "refused"]);
  expect(result.violations).toEqual([
    `a request of session-1 declared the tools [${[...tools].sort().join(", ")}]; want [${[...everyTool].sort().join(", ")}]`,
    `a request of the thread kid-1-0 of session-1 declared the tools [${[...everyTool].sort().join(", ")}]; want [${[...tools].sort().join(", ")}]`,
    "a request of session-1 declared spawn_agent with the required inputs [task_name]; want [prompt, task_name]",
    `a request of session-10 declared the tools [${[...everyTool].sort().join(", ")}]; want [${[...tools].sort().join(", ")}]`,
  ]);
});

test("a lead calls each of the seven sub-agent tools, opens four or five children in one reply, aims at the children its results show, and opens and writes to none in a turn that mail or the end of a command began", async () => {
  const history = (messages: number): unknown[] => [
    said("message 1 of session-one"),
    { role: "assistant", content: [
      { type: "tool_use", id: "c1", name: "spawn_agent", input: { task_name: "kid-open", prompt: "p" } },
      { type: "tool_use", id: "c2", name: "spawn_agent", input: { task_name: "kid-closed", prompt: "p" } },
      { type: "tool_use", id: "c3", name: "spawn_agent", input: { task_name: "kid-refused", prompt: "p" } },
    ] },
    { role: "user", content: [
      { type: "tool_result", tool_use_id: "c1", content: "task_name: kid-open\nsession_thread_id: thr_1\nstatus: delivered" },
      { type: "tool_result", tool_use_id: "c2", content: "task_name: kid-closed\nsession_thread_id: thr_2\nstatus: delivered" },
      { type: "tool_result", tool_use_id: "c3", content: "Sub-agent limit reached", is_error: true },
    ] },
    called("c4", "close_agent", { task_name: "kid-closed" }),
    resulted("c4", "task_name: kid-closed\nsession_thread_id: thr_2\nstatus: closed_for_runtime"),
    { role: "assistant", content: [{ type: "text", text: "Done." }] },
    ...Array.from({ length: messages }, (_, n) => n % 2 === 0 ? said(`message ${n + 2} of session-one`) : { role: "assistant", content: [{ type: "text", text: "Done." }] }),
  ];
  const model: Model = { seed: "3", sessions: [{ marker: "session-one", tools, sub_agents: true }], max_tool_rounds: 4 };
  const asks = (messages: unknown[]): RequestInit => asked("unused", { tools: declaredByALead(), messages });
  const told = await decided(model, Array.from({ length: 150 }, (_, at) => asks(history(2 * at + 1))));
  expect(told.violations).toEqual([]);
  const made = told.decisions.join(" + ");
  for (const tool of SubAgentTools) expect(made).toContain(tool);
  const aims = [...made.matchAll(/(send_message|wait_agent|interrupt_agent|close_agent|resume_agent) ([a-z-]+)/g)].map((match) => `${match[1]} ${match[2]}`);
  const aimed = (tool: string, task: string): number => aims.filter((aim) => aim === `${tool} ${task}`).length;
  expect(aimed("resume_agent", "kid-closed")).toBeGreaterThan(aimed("resume_agent", "kid-open") + aimed("resume_agent", "nobody"));
  for (const tool of ["send_message", "wait_agent", "interrupt_agent", "close_agent"]) {
    expect(aimed(tool, "kid-open")).toBeGreaterThan(aimed(tool, "kid-closed") + aimed(tool, "nobody"));
  }
  expect(made).not.toContain("kid-refused");
  expect(told.decisions.filter((decision) => /^(spawn_agent [^+]+ \+ ){3,4}spawn_agent [^+]+$/.test(decision.replace(/, after .*$/, ""))).length).toBeGreaterThan(0);
  expect(told.decisions.filter((decision) => decision.includes("exec_command") && decision.includes("edit") && decision.includes("view_image") && decision.includes("spawn_agent")).length).toBeGreaterThan(0);

  for (const notStartedByADeveloper of [
    "Message Type: FINAL_ANSWER\nTask name: main\nSender: kid-open\nPayload:\nDone for session-one after 3 messages.",
    "Process with session ID 1000 has ended.\nWall time: 2 seconds\nProcess exited with code 0\nStdout:\nended serve session-one-3-0\n",
  ]) {
    const began = await decided(model, Array.from({ length: 150 }, (_, at) => asks([...history(2 * at + 1), { role: "assistant", content: [{ type: "text", text: "Done." }] }, said(notStartedByADeveloper), said("The previous response stopped before it was complete.")])));
    expect(began.violations).toEqual([]);
    const quiet = began.decisions.join(" + ");
    for (const tool of ["spawn_agent", "send_message", "resume_agent", "interrupt_agent"]) expect(quiet).not.toContain(tool);
    for (const tool of ["list_agents", "wait_agent", "close_agent"]) expect(quiet).toContain(tool);
  }
}, 60_000);

test("replies come in each shape of thoughts and words before their calls, some with four to six calls, and a child calls no sub-agent tool but the one that opens a child", async () => {
  const model: Model = { seed: "5", sessions: [{ marker: "session-one", tools }], max_tool_rounds: 9 };
  const told = await decided(model, Array.from({ length: 200 }, (_, at) => asked("unused", {
    messages: Array.from({ length: 2 * at + 1 }, (_, n) => n % 2 === 0 ? said(`[[thread kid-1-0]] part ${n} of session-one`) : { role: "assistant", content: [{ type: "text", text: "on it" }] }),
  })));
  expect(told.violations).toEqual([]);
  const shapes = new Set(told.decisions.map((decision) => decision.startsWith("finish") ? decision : decision.match(/, after .*$/)?.[0] ?? ", after nothing"));
  expect([...shapes].sort()).toEqual([", after a thought", ", after a thought and words", ", after a thought, words and a thought", ", after nothing", ", after two thoughts", "finish", "finish after a thought"]);
  const counts = told.decisions.filter((decision) => !decision.startsWith("finish")).map((decision) => decision.split(" + ").length);
  expect(Math.max(...counts)).toBeGreaterThanOrEqual(4);
  expect(Math.max(...counts)).toBeLessThanOrEqual(6);
  expect(counts.filter((count) => count <= 3).length).toBeGreaterThan(counts.filter((count) => count >= 4).length);
  const made = told.decisions.join(" + ");
  expect(made).toContain("spawn_agent");
  for (const tool of SubAgentTools.filter((name) => name !== "spawn_agent")) expect(made).not.toContain(tool);
  for (const shape of ["with no input", "escalated"]) expect(made).toContain(shape);

  await tell({ ...model, seed: "6" });
  const order: string[][] = [];
  for (let at = 0; at < 40; at += 1) {
    const stream = await (await fetch(`${fake.url}/v1/messages`, asked(`message ${at} of session-one`, { messages: Array.from({ length: 2 * at + 1 }, (_, n) => n % 2 === 0 ? said(`message ${n} of session-one`) : { role: "assistant", content: [{ type: "text", text: "on it" }] }) }))).text();
    order.push(stream.split("\n").filter((line) => line.startsWith("data:")).map((line) => JSON.parse(line.slice(5)) as { type?: string; content_block?: { type?: string } })
      .filter((frame) => frame.type === "content_block_start").map((frame) => frame.content_block?.type ?? ""));
  }
  const sent = new Set(order.map((blocks) => blocks.join(" ").replace(/( tool_use)+$/, " tool_use")));
  for (const shape of ["thinking tool_use", "thinking thinking tool_use", "thinking text tool_use", "thinking text thinking tool_use", "thinking text", "text", "tool_use"]) expect([...sent]).toContain(shape);
}, 60_000);

test("a process that runs is written to until a reply has written to it, by the one thread of a Session without sub-agents, and its command comes with the texts a shell takes", async () => {
  const runs = (messages: number, written: boolean): unknown[] => [
    said("message 1 of session-one"),
    called("c1", "exec_command", { cmd: "serve a" }),
    resulted("c1", "Wall time: 1 seconds\nProcess running with session ID 1000\nStdout:\nup\n"),
    called("c2", "exec_command", { cmd: "serve b" }),
    resulted("c2", "Wall time: 1 seconds\nProcess running with session ID 1001\nStdout:\nup\n"),
    ...(written ? [called("c3", "write_stdin", { session_id: 1000, chars: "" }), resulted("c3", "Wall time: 1 seconds\nProcess running with session ID 1000\nStdout:\n")] : []),
    { role: "assistant", content: [{ type: "text", text: "Done." }] },
    ...Array.from({ length: messages }, (_, n) => n % 2 === 0 ? said(`message ${n + 2} of session-one`) : { role: "assistant", content: [{ type: "text", text: "Done." }] }),
  ];
  const model: Model = { seed: "9", sessions: [{ marker: "session-one", tools }], max_tool_rounds: 4 };
  const writes = (decisions: readonly string[], process: number): number => decisions.join(" + ").split(`write_stdin to the running process ${process}`).length - 1;
  const fresh = await decided(model, Array.from({ length: 120 }, (_, at) => asked("unused", { messages: runs(2 * at + 1, false) })));
  expect(fresh.violations).toEqual([]);
  expect(writes(fresh.decisions, 1000)).toBeGreaterThan(0);
  expect(writes(fresh.decisions, 1001)).toBeGreaterThan(0);
  const afterAWrite = await decided(model, Array.from({ length: 120 }, (_, at) => asked("unused", { messages: runs(2 * at + 1, true) })));
  expect([writes(afterAWrite.decisions, 1000), writes(afterAWrite.decisions, 1001) > 0]).toEqual([0, true]);
  const ofALead = await decided({ ...model, sessions: [{ marker: "session-one", tools, sub_agents: true }] }, Array.from({ length: 120 }, (_, at) => asked("unused", { tools: declaredByALead(), messages: runs(2 * at + 1, false) })));
  expect([ofALead.violations, writes(ofALead.decisions, 1000) + writes(ofALead.decisions, 1001)]).toEqual([[], 0]);

  await tell({ ...model, seed: "10", max_tool_rounds: 9 });
  let commands = "";
  let inputs = "";
  for (let at = 0; at < 80; at += 1) {
    const stream = await (await fetch(`${fake.url}/v1/messages`, asked("unused", { messages: runs(2 * at + 1, false) }))).text();
    const typed = stream.split("\n").filter((line) => line.startsWith("data:")).map((line) => JSON.parse(line.slice(5)) as { index?: number; delta?: { type?: string; partial_json?: string } })
      .reduce((by, frame) => frame.delta?.type === "input_json_delta" ? by.set(frame.index ?? 0, (by.get(frame.index ?? 0) ?? "") + (frame.delta.partial_json ?? "")) : by, new Map<number, string>());
    for (const input of typed.values()) {
      inputs += ` ${input === "" ? "{}" : input}`;
      commands += `\n${String((JSON.parse(input === "" ? "{}" : input) as { cmd?: string }).cmd ?? "")}`;
    }
  }
  for (const text of ["&& echo \"<a> & <b>\" > out.txt", "\necho the second line", "<<'EOF'\nline one\nline two & <three>\nEOF", "# 构建 ✓ naïve"]) expect(commands).toContain(text);
  expect(inputs).toContain(" {}");
  expect(inputs).toContain("\"new_string\":\"\"");
  expect(inputs).toContain("\"sandbox_permissions\":\"require_escalated\"");
}, 60_000);

test("the usage a reply states is the usage the production client reads", async () => {
  const transport = throughLoopback(createProviderTransport(), fake.url);
  try {
    const registry = createProviderClientRegistry({ fetch: transport.fetch });
    await fake.expect({ id: "stated", route: "anthropic-messages", answer: { kind: "reply", events: [{ type: "text", text: "Counted." }], usage: { input_tokens: 4321, output_tokens: 87 } } });
    await fake.expect({ id: "cached", route: "anthropic-messages", answer: { kind: "reply", events: [{ type: "text", text: "Counted." }], usage: { input_tokens: 1000, output_tokens: 9, cached_input_tokens: 3000, cache_creation_input_tokens: 70 } } });
    await fake.expect({ id: "responses", route: "openai-responses", answer: { kind: "reply", events: [{ type: "text", text: "Counted." }], usage: { input_tokens: 2000, output_tokens: 11, cached_input_tokens: 5000 } } });
    const read: unknown[] = [];
    const anthropic = { source: "platform", authType: "provider_api_key", providerId: "anthropic", supplyMode: "anthropic-api-key", platformKey: { keyId: "pfk_1", providerId: "anthropic", key: "test-anthropic-platform-key", weight: 1, priority: 0, cacheScope: "scope" } } as const;
    const openai = { source: "session", authType: "provider_api_key", vaultId: "vlt_1", accessMode: "user_api_key", providerId: "openai", supplyMode: "openai-api-key", credentialId: "cred_openai", apiKey: "test-openai-session-key" } as const;
    for (const [model, credential] of [
      [{ providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" }, anthropic],
      [{ providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" }, anthropic],
      [{ providerId: "openai", modelId: "gpt-6.2-astra", variant: "" }, openai],
    ] as const) {
      for await (const event of registry.stream({ request: validProviderRequest({ model }), credential })) {
        if (event.type === NormalizedProviderEventType.Finish) read.push([event.finish.usage?.inputTotalTokens, event.finish.usage?.inputUncachedTokens, event.finish.usage?.inputCacheReadTokens, event.finish.usage?.inputCacheWriteTokens, event.finish.usage?.outputTotalTokens]);
      }
    }
    expect(read).toEqual([[4321, 4321, 0, 0, 87], [4070, 1000, 3000, 70, 9], [7000, 2000, 5000, undefined, 11]]);
    await fake.expect({ id: "written", route: "openai-responses", answer: { kind: "reply", events: [], usage: { input_tokens: 1, output_tokens: 1, cache_creation_input_tokens: 1 } } }).then(() => { throw new Error("the Responses route took the tokens of a cache creation"); }, (refused) => expect(String(refused)).toContain("states the tokens of a cache creation only"));
    await fake.expect({ id: "chat", route: "openai-chat", answer: { kind: "reply", events: [], usage: { input_tokens: 1, output_tokens: 1 } } }).then(() => { throw new Error("the Chat route took a stated usage"); }, (refused) => expect(String(refused)).toContain("states its usage only"));
  } finally {
    await transport.close(new Date(Date.now() + 2_000));
  }
}, 20_000);

test("a request that ends with the prompt for a summary is answered with a text that names its Session and its thread, whatever tools it declares, and a Session told a usage of its own states that in place of the model's", async () => {
  await tell({ seed: "1", max_tool_rounds: 0, usage: { input_tokens: 1200, output_tokens: 34 }, sessions: [{ marker: "session-one", tools }, { marker: "session-two", tools, usage: { input_tokens: 13900, output_tokens: 20 } }] });
  const noted = { role: "assistant", content: [{ type: "text", text: "noted" }] };
  const sent = async (more: Record<string, unknown>): Promise<string> => await (await fetch(`${fake.url}/v1/messages`, asked("unused", more))).text();
  const stated = (stream: string): number[] => [...new Set([...stream.matchAll(/"input_tokens":(\d+)/g)].map((found) => Number(found[1])))];

  const first = await sent({ tools: [], messages: [said("the work of session-two"), noted, said("You MUST summarize the conversation above into a checkpoint.")] });
  const later = await sent({ messages: [said("[[thread kid]] a part of session-two"), noted, { role: "user", content: [{ type: "text", text: "more" }, { type: "text", text: "Update the existing checkpoint in the conversation above into one consolidated summary." }] }] });
  expect([textOf(first), textOf(later)]).toEqual(["## Objective\nThe work of session-two.", "## Objective\nThe work of [[thread kid]] of session-two."]);

  const quoted = await sent({ messages: [said("session-two asks: You MUST summarize the conversation above")] });
  const other = await sent({ messages: [said("the work of session-one")] });
  expect([stated(quoted), stated(other)]).toEqual([[13900], [1200]]);
  const state = await fake.state();
  expect(state.violations).toEqual([]);
  expect(state.arrivals.map((arrival) => kindOf(arrival.decision) === "finish" ? "finish" : arrival.decision)).toEqual(["summarize", "summarize", "finish", "finish"]);
});

test("a Session told a pairs_every of three runs, as every third script its history shows while none runs, one that stays and yields, and answers its result with a script of one step that names no yield time", async () => {
  const scripted = [...tools, "execute", "wait"];
  const model: Model = { seed: "11", max_tool_rounds: 9, sessions: [{ marker: "session-one", tools: scripted, pairs_every: 3,
    scripts: ["tools.exec_command({ cmd: \"ls {mark}\", computer_id: \"{computer}\" })", "tools.edit({ path: \"{mark}\" })"] }] };
  const ran = (count: number): unknown[] => Array.from({ length: count }, (_, at) => [
    called(`c${at}`, "execute", { code: "text(1);" }), resulted(`c${at}`, "Script completed\nWall time 0.1 seconds\nOutput:\n1"),
  ]).flat();
  const reply = async (messages: unknown[]): Promise<{ name: string | undefined; input: { code?: string; yield_time_ms?: number } }[]> => {
    const stream = await (await fetch(`${fake.url}/v1/messages`, asked("unused", { tools: declared(scripted), messages }))).text();
    const frames = stream.split("\n").filter((line) => line.startsWith("data:"))
      .map((line) => JSON.parse(line.slice(5)) as { index?: number; content_block?: { type?: string; name?: string }; delta?: { type?: string; partial_json?: string } });
    return frames.filter((frame) => frame.content_block?.type === "tool_use").map((opened) => ({
      name: opened.content_block?.name,
      input: JSON.parse(frames.filter((frame) => frame.index === opened.index && frame.delta?.type === "input_json_delta").map((frame) => frame.delta?.partial_json ?? "").join("") || "{}") as { code?: string; yield_time_ms?: number },
    }));
  };
  await tell(model);
  const stays: string[] = [];
  const others: string[] = [];
  for (let at = 0; at < 40; at += 1) {
    for (const count of [2, 5, 3]) {
      for (const call of await reply([said(`message ${at} of session-one`), ...ran(count)])) {
        (count === 3 ? others : stays).push(`${call.name} ${call.input.yield_time_ms} ${call.input.code?.split("\n").slice(-2).join("|")}`);
      }
    }
  }
  expect(stays.length).toBeGreaterThan(30);
  expect([...new Set(stays.map((stay) => stay.replace(/session-one-[0-9]+(-again[0-9]+)?/, "session-one-N")))]).toEqual([
    "execute 200 text(\"session-one-N lingers for the script after it\");|await new Promise((done) => setTimeout(done, 600000));",
  ]);
  expect(others.some((other) => other.includes("lingers for the script after it"))).toBe(false);
  const beside: string[] = [];
  for (let at = 0; at < 40; at += 1) {
    const calls = await reply([said(`message ${at} of session-one`), ...ran(2),
      called("stays", "execute", { code: "text(\"session-one-5 lingers for the script after it\");", yield_time_ms: 200 }), resulted("stays", "Script running with cell ID 3\nWall time 0.2 seconds\nOutput:\n")]);
    beside.push(...calls.map((call) => `${call.name} ${call.input.yield_time_ms} ${call.input.code?.split("\n").slice(-2).join("|").replace(/session-one-[0-9]+(-again[0-9]+)?-0/g, "session-one-N-0")}`));
  }
  expect(beside.length).toBeGreaterThan(15);
  expect([...new Set(beside)]).toEqual([
    "execute undefined await attempt(\"session-one-N-0\", () => tools.exec_command({ cmd: \"ls session-one-N-0\", computer_id: \"comp_00000000000000aa\" }));|text(said.join(\"\\n\"));",
  ]);
  expect((await fake.state()).violations).toEqual([]);
});

test("a Session told with scripts is answered with execute and wait alone: a script calls what the test told under its own mark on a computer of the request, some scripts are out of bounds on purpose, and a script the request shows running is waited for until the request shows its end", async () => {
  const scripted = [...tools, "execute", "wait"];
  const model: Model = { seed: "11", sessions: [{ marker: "session-one", tools: scripted, scripts: ["tools.exec_command({ cmd: \"ls {mark}\", computer_id: \"{computer}\" })"] }], max_tool_rounds: 9 };
  const later = (messages: number): unknown[] => Array.from({ length: messages }, (_, n) => n % 2 === 0 ? { role: "assistant", content: [{ type: "text", text: "Done." }] } : said(`message ${n + 2} of session-one`));
  await tell(model);
  const codes: string[] = [];
  const cells: unknown[] = [];
  const names = new Set<string>();
  for (let at = 0; at < 160; at += 1) {
    const stream = await (await fetch(`${fake.url}/v1/messages`, asked("unused", { tools: declared(scripted), messages: [said("message 1 of session-one"), ...later(2 * at)] }))).text();
    const frames = stream.split("\n").filter((line) => line.startsWith("data:"))
      .map((line) => JSON.parse(line.slice(5)) as { index?: number; content_block?: { type?: string; name?: string }; delta?: { type?: string; partial_json?: string } });
    for (const opened of frames.filter((frame) => frame.content_block?.type === "tool_use")) {
      const input = JSON.parse(frames.filter((frame) => frame.index === opened.index && frame.delta?.type === "input_json_delta").map((frame) => frame.delta?.partial_json ?? "").join("") || "{}") as { code?: string; cell_id?: unknown };
      names.add(opened.content_block?.name ?? "");
      if (opened.content_block?.name === "execute") codes.push(input.code ?? "");
      else cells.push(input.cell_id);
    }
  }
  expect((await fake.state()).violations).toEqual([]);
  expect([...names].sort()).toEqual(["execute", "wait"]);
  expect([...new Set(cells)]).toEqual(["4242"]);
  const calls = codes.flatMap((code) => [...code.matchAll(/await attempt\("(session-one-[0-9]+-[0-9]+)", \(\) => tools\.exec_command\(\{ cmd: "ls ([^"]+)", computer_id: "(comp_[0-9a-f]{16})" \}\)\);/g)]);
  expect(calls.length).toBeGreaterThan(40);
  expect(calls.every((call) => call[1] === call[2] && (call[3] === "comp_00000000000000aa" || call[3] === "comp_00000000000000bb"))).toBe(true);
  expect(new Set(calls.map((call) => call[1])).size).toBe(calls.length);
  expect(codes.join("\n")).not.toMatch(/\{mark\}|\{computer\}/);
  for (const text of ["tools.custom.missing({ of: \"session-one-", "tools.exec_command({ cmd: \"ls session-one-", "image(\"data:image/png;base64,AAAA\")", "store(\"kept\", \"session-one-", "load(\"kept\")", "throw new Error(\"thrown by session-one-",
    "yield_control();", "setTimeout(done, 600000)", "text(\"so far session-one-", "text(said.join(\"\\n\"));"]) {
    expect(codes.some((code) => code.includes(text))).toBe(true);
  }
  expect(codes.some((code) => code.startsWith("text(\"broken by session-one-") && code.endsWith("\";"))).toBe(true);

  const running = (messages: number, ...ended: unknown[]): RequestInit => asked("unused", { tools: declared(scripted), messages: [
    said("message 1 of session-one"), called("c1", "execute", { code: "text(1);" }), resulted("c1", "Script running with cell ID 7\nWall time 0.3 seconds\nOutput:\n"), ...ended, ...later(messages),
  ] });
  const about = (decisions: readonly string[]): string[] => [...new Set(decisions.filter((decision) => decision.includes("the script 7")).map((decision) => decision.split(", after ")[0]!))].sort();
  const stillRuns = await decided(model, Array.from({ length: 80 }, (_, at) => running(2 * at + 1)));
  expect([stillRuns.violations, about(stillRuns.decisions)]).toEqual([[], ["wait for the script 7, for a long time", "wait for the script 7, for a short time", "wait that ends the script 7"]]);
  expect(stillRuns.decisions.some((decision) => decision.startsWith("execute of a script of "))).toBe(true);
  for (const ended of [
    [called("c2", "wait", { cell_id: "7" }), resulted("c2", "Script completed\nWall time 0.1 seconds\nOutput:\n")],
    [said("Script with cell ID 7 is no longer running.\nThe script was stopped because the turn ended.")],
    [said("Script with cell ID 7 completed\nWall time 0.1 seconds\nOutput:\n")],
  ]) {
    const over = await decided(model, Array.from({ length: 80 }, (_, at) => running(2 * at + 1, ...ended)));
    expect([over.violations, about(over.decisions)]).toEqual([[], []]);
  }
  const again = await decided(model, Array.from({ length: 80 }, (_, at) => running(2 * at + 1,
    called("c2", "wait", { cell_id: "7", yield_time_ms: 200 }), resulted("c2", "Script running with cell ID 7\nWall time 0.2 seconds\nOutput:\n"))));
  expect(about(again.decisions).length).toBe(3);
  const patient = await decided({ ...model, sessions: [{ ...model.sessions[0]!, patient: true }] },
    Array.from({ length: 80 }, (_, at) => asked("unused", { tools: declared(scripted), messages: [said("message 1 of session-one"), ...later(2 * at)] })));
  const ran = patient.decisions.map((decision) => decision.split(", after ")[0]!).filter((decision) => decision.startsWith("execute of a script of "));
  expect(ran.length).toBeGreaterThan(40);
  expect(ran.every((decision) => decision.includes(" that lingers") !== decision.endsWith(", with no yield time"))).toBe(true);
}, 60_000);
