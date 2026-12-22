import { afterEach, beforeEach, expect, test } from "bun:test";

import { scriptedProvider } from "./support.ts";
import type { Scripted } from "./support.ts";

let fake: Scripted;
beforeEach(async () => { fake = await scriptedProvider(); });
afterEach(async () => { await fake.close(); });

const messages = (text: string): RequestInit => ({
  method: "POST",
  headers: { "content-type": "application/json", "x-api-key": "key-of-the-messages-route" },
  body: JSON.stringify({ model: "claude-opus-5-5", max_tokens: 64, stream: true, messages: [{ role: "user", content: [{ type: "text", text }] }] }),
});

test("a request that no expectation matches is answered as a failure, recorded, and fails every later wait at once", async () => {
  await fake.expect({ id: "other", contains: "something else", answer: { kind: "reply", events: [{ type: "text", text: "never sent" }] } });
  const answer = await fetch(`${fake.url}/v1/messages`, messages("nobody scripted this"));
  expect(answer.status).toBe(599);
  await answer.text();
  const started = Date.now();
  expect((await fake.reached("other", "arrived", 5_000)).status).toBe(409);
  expect(Date.now() - started).toBeLessThan(1_000);
  const state = await fake.state();
  expect(state.violations).toEqual(["request 1, of the thread main, (POST ) arrived with no expectation left that it matches"]);
  expect(state.unmet).toEqual(["other"]);
});

test("an expectation is met only by a request on its route, under its credential and for its model", async () => {
  await fake.expect({ id: "another route", route: "openai-chat", answer: { kind: "reply", events: [{ type: "text", text: "for the chat route" }] } });
  await fake.expect({ id: "another credential", route: "anthropic-messages", credential: "another key", answer: { kind: "reply", events: [{ type: "text", text: "for another key" }] } });
  await fake.expect({ id: "a sibling model", route: "anthropic-messages", credential: "key-of-the-messages-route", model: "claude-haiku-5-5", answer: { kind: "reply", events: [{ type: "text", text: "for a sibling" }] } });
  await fake.expect({ id: "this request", route: "anthropic-messages", credential: "key-of-the-messages-route", model: "claude-opus-5-5", answer: { kind: "reply", events: [{ type: "text", text: "matched" }] } });
  expect(await (await fetch(`${fake.url}/v1/messages`, messages("which expectation"))).text()).toContain("matched");
  const state = await fake.state();
  expect([state.arrivals.map((arrival) => [arrival.expectation, arrival.route, arrival.credential]), state.unmet, state.violations]).toEqual([
    [["this request", "anthropic-messages", "key-of-the-messages-route"]], ["another route", "another credential", "a sibling model"], [],
  ]);
});

test("a wait for a request that never arrives ends at its limit as a failure", async () => {
  await fake.expect({ id: "awaited", answer: { kind: "reply", events: [{ type: "text", text: "never sent" }] } });
  const started = Date.now();
  expect((await fake.reached("awaited", "arrived", 200)).status).toBe(408);
  expect(Date.now() - started).toBeGreaterThanOrEqual(190);
});

test("two held requests are answered apart, each when the test releases it, and an expectation is met once", async () => {
  await fake.expect({ id: "first", contains: "question one", held: true, answer: { kind: "reply", events: [{ type: "text", text: "answer one" }] } });
  await fake.expect({ id: "the second / of two", contains: "question two", held: true, answer: { kind: "reply", events: [{ type: "text", text: "answer two" }] } });
  const one = fetch(`${fake.url}/v1/messages`, messages("question one")).then((answer) => answer.text());
  const two = fetch(`${fake.url}/v1/messages`, messages("question two")).then((answer) => answer.text());
  expect((await fake.reached("first", "arrived", 5_000)).arrival?.credential).toBe("key-of-the-messages-route");
  expect((await fake.reached("the second / of two", "arrived", 5_000)).status).toBe(200);
  await fake.release("the second / of two");
  expect(await two).toContain("answer ");
  expect((await fake.reached("the second / of two", "finished", 5_000)).status).toBe(200);
  expect((await fake.reached("first", "finished", 200)).status).toBe(408);
  await fake.release("first");
  const first = await one;
  expect(first).toContain("one");
  expect(first).not.toContain("two");
  const again = await fetch(`${fake.url}/v1/messages`, messages("question one"));
  expect(again.status).toBe(599);
  await again.text();
});

test("a caller that goes away while its request is held is seen as gone and is never answered", async () => {
  await fake.expect({ id: "held", held: true, answer: { kind: "reply", events: [{ type: "text", text: "never sent" }] } });
  const caller = new AbortController();
  const asked = fetch(`${fake.url}/v1/messages`, { ...messages("hold this"), signal: caller.signal }).catch((error: unknown) => String(error));
  expect((await fake.reached("held", "arrived", 5_000)).arrival?.disconnected).toBe(false);
  caller.abort();
  expect(await asked).toContain("abort");
  const gone = await fake.reached("held", "disconnected", 5_000);
  expect([gone.status, gone.arrival?.finished]).toEqual([200, false]);
});

test("a reply stalled after its first part keeps its caller waiting, lets another request be answered, and sees the caller go away", async () => {
  await fake.expect({ id: "stalled", contains: "stall this", answer: { kind: "reply", events: [{ type: "text", text: "one two three four" }], cut: { kind: "stall", after_chunks: 1 } } });
  await fake.expect({ id: "whole", contains: "answer this", answer: { kind: "reply", events: [{ type: "text", text: "a whole answer" }] } });
  const caller = new AbortController();
  const stalled = await fetch(`${fake.url}/v1/messages`, { ...messages("stall this"), signal: caller.signal });
  const reader = stalled.body!.getReader();
  let received = "";
  while (!received.includes("text_delta")) received += new TextDecoder().decode((await reader.read()).value);
  expect(received).not.toContain("message_stop");
  const whole = await (await fetch(`${fake.url}/v1/messages`, messages("answer this"))).text();
  expect(whole).toContain("message_stop");
  expect((await fake.reached("stalled", "finished", 200)).status).toBe(408);
  caller.abort();
  expect((await fake.reached("stalled", "disconnected", 5_000)).status).toBe(200);
});

test("a reply cut by a disconnect ends without the frame that closes the message", async () => {
  await fake.expect({ id: "cut", answer: { kind: "reply", events: [{ type: "text", text: "one two three four" }], cut: { kind: "disconnect", after_chunks: 1 } } });
  const answer = await fetch(`${fake.url}/v1/messages`, messages("cut this"));
  const text = await answer.text().catch((error: unknown) => `failed: ${String(error)}`);
  expect(text).not.toContain("message_stop");
  const cut = await fake.reached("cut", "finished", 5_000);
  expect([cut.status, cut.arrival?.disconnected]).toEqual([200, false]);
});

test("a scripted failure is answered with its status and headers in the envelope of the route it arrived on", async () => {
  const routes = [
    ["anthropic-messages", "/v1/messages", { type: "error", error: { type: "rate_limit_error", message: "slow down" }, request_id: "req_1" }],
    ["openai-responses", "/v1/responses", { error: { message: "slow down", type: "rate_limit_error", param: null, code: null } }],
    ["openai-chat", "/chat/completions", { error: { message: "slow down", type: "rate_limit_error", param: null, code: null } }],
  ] as const;
  const seen: unknown[] = [];
  for (const [route, path] of routes) {
    await fake.expect({ id: route, route, answer: { kind: "error", status: 429, message: "slow down", headers: { "retry-after": "7" } } });
    const answer = await fetch(`${fake.url}${path}`, { method: "POST", headers: { "content-type": "application/json", authorization: "Bearer key" }, body: JSON.stringify({ model: "m", stream: true, max_tokens: 8, messages: [{ role: "user", content: "hi" }], input: "hi" }) });
    seen.push([route, answer.status, answer.headers.get("retry-after"), await answer.json()]);
  }
  expect(seen).toEqual(routes.map(([route, , envelope]) => [route, 429, "7", envelope]));
});

test("an expectation of a thread is met by the request whose last named prompt is that thread's, whatever its copied history holds or a text about a script that ended lists", async () => {
  const spawned = (task: string): unknown => ({ type: "tool_use", id: `toolu_${task}`, name: "spawn_agent", input: { task_name: task, prompt: `[[thread ${task}]] do your part` } });
  const told = (task: string): unknown => ({ type: "tool_result", tool_use_id: `toolu_${task}`, content: [{ type: "text", text: `task_name: ${task}\nstatus: delivered` }] });
  const copied = [
    { role: "user", content: [{ type: "text", text: "split the work" }] },
    { role: "assistant", content: [spawned("digger")] },
    { role: "user", content: [told("digger")] },
  ];
  const asked = (path: string, body: unknown): Promise<string> =>
    fetch(`${fake.url}${path}`, { method: "POST", headers: { "content-type": "application/json", "x-api-key": "key" }, body: JSON.stringify(body) }).then((answer) => answer.text());
  for (const thread of ["digger", "filler", "main", "main again", "copier", "sorter", "packer"]) {
    await fake.expect({ id: thread, thread: thread.split(" ")[0]!, contains: "split the work", answer: { kind: "reply", events: [{ type: "text", text: `for ${thread}` }] } });
  }
  const messages = (extra: unknown[]): unknown => ({ model: "claude-opus-5-5", max_tokens: 64, stream: true, messages: [...copied, ...extra] });
  await asked("/v1/messages", messages([{ role: "user", content: [{ type: "text", text: "[[thread filler]] do your part" }] }]));
  const ended = "Script with cell ID 1 is no longer running.\nThe script stopped before it finished.\nTool calls made by this script:\n1. spawn_agent {\"prompt\":\"[[thread filler]] do your part\"}: completed";
  await asked("/v1/messages", messages([{ role: "assistant", content: [spawned("filler")] }, { role: "user", content: [told("filler"), { type: "text", text: ended }] }]));
  const whole = [{ type: "text", text: "Script with cell ID 1 failed\nWall time 0.1 seconds\nOutput:\n" }, { type: "text", text: ended.slice(ended.indexOf("Tool calls")) }];
  await asked("/v1/messages", messages([{ role: "user", content: whole }]));
  await asked("/v1/messages", messages([{ role: "user", content: [...whole, { type: "text", text: "[[thread copier]] do your part" }] }]));
  await asked("/v1/messages", { model: "claude-opus-5-5", max_tokens: 64, stream: true, messages: [copied[0], { role: "user", content: [{ type: "text", text: "[[thread digger]] do your part" }, { type: "text", text: "and hurry" }] }] });
  await asked("/v1/responses", { model: "gpt-6.2-astra", stream: true, input: [{ role: "user", content: [{ type: "input_text", text: "split the work" }] }, { role: "user", content: [{ type: "input_text", text: "[[thread sorter]] do your part" }] }] });
  await asked("/chat/completions", { model: "m", stream: true, messages: [{ role: "user", content: "split the work" }, { role: "user", content: "[[thread packer]] do your part" }] });
  const state = await fake.state();
  expect([state.arrivals.map((arrival) => [arrival.expectation, arrival.thread]), state.unmet, state.violations]).toEqual([
    [["filler", "filler"], ["main", "main"], ["main again", "main"], ["copier", "copier"], ["digger", "digger"], ["sorter", "sorter"], ["packer", "packer"]], [], [],
  ]);
});
