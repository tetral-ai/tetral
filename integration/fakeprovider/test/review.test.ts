import { afterEach, beforeEach, expect, test } from "bun:test";

import { scriptedProvider } from "./support.ts";
import type { Scripted } from "./support.ts";

let fake: Scripted;
beforeEach(async () => { fake = await scriptedProvider(); });
afterEach(async () => { await fake.close(); });

const reviewerKey = "key-of-the-reviewer";
const fields = ["outcome", "risk_level", "user_authorization", "rationale"];
const allow = { kind: "reply", events: [{ type: "text", text: '{"outcome":"allow"}' }] } as const;

interface Shape {
  readonly strict?: unknown;
  readonly required?: readonly string[];
  readonly additionalProperties?: unknown;
  readonly tools?: readonly unknown[];
  readonly reasoning?: unknown;
}

const command = (properties: readonly string[], name = "exec_command"): unknown => ({
  type: "function", name, parameters: { type: "object", properties: Object.fromEntries(properties.map((property) => [property, { type: "string" }])) },
});

const reviewed = (texts: readonly string[], action: string): unknown => ({
  role: "user", content: [...texts.map((text) => ({ type: "input_text", text })), { type: "input_text", text: `[Action under review]\n${action}` }],
});

const called = (id: string, cmd: string): unknown => ({ type: "function_call", call_id: id, name: "exec_command", arguments: JSON.stringify({ cmd }) });
const resulted = (id: string, output: string): unknown => ({ type: "function_call_output", call_id: id, output });
const decided = (outcome: string): unknown => ({ role: "assistant", content: [{ type: "output_text", text: JSON.stringify({ outcome }) }] });

const review = (input: readonly unknown[], shape: Shape = {}): RequestInit => ({
  method: "POST",
  headers: { "content-type": "application/json", authorization: `Bearer ${reviewerKey}` },
  body: JSON.stringify({
    model: "a-reviewer-model",
    stream: true,
    input: [{ role: "developer", content: "You judge one action." }, ...input],
    text: { format: { type: "json_schema", name: "response", strict: "strict" in shape ? shape.strict : true, schema: {
      type: "object",
      properties: Object.fromEntries(fields.map((field) => [field, { type: "string" }])),
      required: shape.required ?? fields,
      additionalProperties: "additionalProperties" in shape ? shape.additionalProperties : false,
    } } },
    reasoning: "reasoning" in shape ? shape.reasoning : { effort: "low" },
    tools: shape.tools ?? [command(["cmd", "workdir", "yield_time_ms", "max_output_tokens"])],
  }),
});

const agent = (text: string): RequestInit => ({
  method: "POST",
  headers: { "content-type": "application/json", authorization: `Bearer ${reviewerKey}` },
  body: JSON.stringify({ model: "an-agent-model", stream: true, input: [{ role: "user", content: [{ type: "input_text", text }] }] }),
});

const responses = (init: RequestInit): Promise<Response> => fetch(`${fake.url}/v1/responses`, init);

test("a reviewer's request is read apart from an agent's and meets only an expectation of a review on its route and under its credential", async () => {
  await fake.expect({ id: "an agent's", route: "openai-responses", contains: "rm -rf build", answer: allow });
  await fake.expect({ id: "another credential", route: "openai-responses", credential: "another key", review: { action: "rm -rf build" }, answer: allow });
  await fake.expect({ id: "another route", route: "anthropic-messages", review: { action: "rm -rf build" }, answer: allow });
  await fake.expect({ id: "another action", route: "openai-responses", credential: reviewerKey, review: { action: "rm -rf dist" }, answer: allow });
  await fake.expect({ id: "this review", route: "openai-responses", credential: reviewerKey, review: { action: "rm -rf build" }, answer: allow });
  await fake.expect({ id: "a review of the same words", route: "openai-responses", credential: reviewerKey, review: { action: "[Action under review] rm -rf build" }, answer: allow });
  expect((await responses(review([reviewed(["[1] user: clean up", "[2] assistant: I clean."], '{"tool":"exec_command","input":{"cmd":"rm -rf build"}}')]))).status).toBe(200);
  expect((await responses(agent("the user wrote [Action under review] rm -rf build"))).status).toBe(200);
  const state = await fake.state();
  expect([state.arrivals.map((arrival) => [arrival.expectation, arrival.role, arrival.review]), state.unmet, state.violations]).toEqual([
    [
      ["this review", "reviewer", {
        action: '{"tool":"exec_command","input":{"cmd":"rm -rf build"}}', actions: 1, commands: [], effort: "low",
        texts: ["[1] user: clean up", "[2] assistant: I clean.", '[Action under review]\n{"tool":"exec_command","input":{"cmd":"rm -rf build"}}'],
      }],
      ["an agent's", "agent", undefined],
    ],
    ["another credential", "another route", "another action", "a review of the same words"],
    [],
  ]);
});

test("two reviews that arrive in the other order than they were scripted each meet their own expectation", async () => {
  await fake.expect({ id: "of the first action", review: { action: "make first" }, held: true, answer: { kind: "reply", events: [{ type: "text", text: "answer to the first" }] } });
  await fake.expect({ id: "of the second action", review: { action: "make second" }, held: true, answer: { kind: "reply", events: [{ type: "text", text: "answer to the second" }] } });
  const second = responses(review([reviewed(["[1] user: build"], "make second")])).then((answer) => answer.text());
  expect((await fake.reached("of the second action", "arrived", 5_000)).arrival?.review?.action).toBe("make second");
  const first = responses(review([reviewed(["[1] user: build"], "make first")])).then((answer) => answer.text());
  expect((await fake.reached("of the first action", "arrived", 5_000)).arrival?.review?.action).toBe("make first");
  await fake.release("of the first action");
  expect(await first).toContain("answer to the first");
  await fake.release("of the second action");
  expect(await second).toContain("answer to the second");
  expect([(await fake.state()).unmet, (await fake.state()).violations]).toEqual([[], []]);
});

test("a review is known by the last action its history holds, however many earlier ones it repeats", async () => {
  await fake.expect({ id: "of the earlier action", review: { action: "make first" }, answer: allow });
  await fake.expect({ id: "of the last action", review: { action: "make second" }, answer: allow });
  const history = [reviewed(["[1] user: build"], "make first"), decided("allow"), reviewed(["[1] tool_call: make first", "[Action under review]", "make first"], "make second")];
  expect((await responses(review(history))).status).toBe(200);
  const state = await fake.state();
  expect([state.arrivals.map((arrival) => [arrival.expectation, arrival.review?.action, arrival.review?.actions]), state.unmet, state.violations]).toEqual([
    [["of the last action", "make second", 3]], ["of the earlier action"], [],
  ]);
});

test("a review is known by the read-only commands that follow its action, each with its result", async () => {
  await fake.expect({ id: "after one command", review: { action: "make", commands: 1 }, answer: allow });
  await fake.expect({ id: "before any command", review: { action: "make" }, answer: allow });
  await fake.expect({ id: "after two commands", review: { action: "make", commands: 2 }, answer: allow });
  const asked = reviewed(["[1] user: build"], "make");
  expect((await responses(review([asked, called("call_1", "cat Makefile"), resulted("call_1", "all:\n"), called("call_2", "ls"), resulted("call_2", "Makefile\n")]))).status).toBe(200);
  expect((await responses(review([asked]))).status).toBe(200);
  expect((await responses(review([asked, called("call_1", "cat Makefile"), resulted("call_1", "all:\n")]))).status).toBe(200);
  const state = await fake.state();
  expect([state.arrivals.map((arrival) => [arrival.expectation, arrival.review?.commands]), state.unmet, state.violations]).toEqual([
    [
      ["after two commands", [{ cmd: "cat Makefile", output: "all:\n" }, { cmd: "ls", output: "Makefile\n" }]],
      ["before any command", []],
      ["after one command", [{ cmd: "cat Makefile", output: "all:\n" }]],
    ],
    [], [],
  ]);
});

test("a review that two expectations match is refused and meets neither", async () => {
  await fake.expect({ id: "of a make", review: { action: "make" }, answer: allow });
  await fake.expect({ id: "of a make of the second", review: { action: "make second" }, answer: allow });
  expect((await responses(review([reviewed(["[1] user: build"], "make second")]))).status).toBe(599);
  const state = await fake.state();
  expect([state.arrivals.map((arrival) => [arrival.expectation, arrival.role]), state.unmet, state.violations]).toEqual([
    [["", "reviewer"]], ["of a make", "of a make of the second"],
    ['request 1, a reviewer\'s about "make second" after 0 commands, matches the 2 expectations of a make, of a make of the second; want one'],
  ]);
});

const broken: readonly (readonly [string, readonly unknown[], Shape, string])[] = [
  ["an answer format that is not strict", [reviewed([], "make")], { strict: false }, "its answer format is not strict"],
  ["an answer format that leaves a field optional", [reviewed([], "make")], { required: fields.slice(1) }, "its answer format does not require each of the four fields"],
  ["an answer format that takes other fields", [reviewed([], "make")], { additionalProperties: true }, "its answer format takes fields outside the four"],
  ["two tools", [reviewed([], "make")], { tools: [command(["cmd", "workdir", "yield_time_ms", "max_output_tokens"]), command(["cmd", "workdir", "yield_time_ms", "max_output_tokens"])] }, "it declares 2 tools"],
  ["a tool of another name", [reviewed([], "make")], { tools: [command(["cmd", "workdir", "yield_time_ms", "max_output_tokens"], "write_stdin")] }, "it declares the tool write_stdin"],
  ["a command that takes a sandbox override", [reviewed([], "make")], { tools: [command(["cmd", "workdir", "yield_time_ms", "max_output_tokens", "sandbox_permissions"])] },
    "its command takes the properties [cmd, max_output_tokens, sandbox_permissions, workdir, yield_time_ms]"],
  ["no reasoning effort", [reviewed([], "make")], { reasoning: {} }, "it names no reasoning effort"],
  ["no action", [{ role: "user", content: [{ type: "input_text", text: "[1] user: build" }] }], {}, "no text of a user holds the line [Action under review]"],
  ["a command of another tool after the action", [reviewed([], "make"), { type: "function_call", call_id: "call_1", name: "write_stdin", arguments: "{}" }], {}, "after the action it holds a call of write_stdin"],
  ["a command with no result", [reviewed([], "make"), called("call_1", "ls")], {}, "after the action it holds a command with no result"],
  ["a result of no command", [reviewed([], "make"), resulted("call_1", "Makefile\n")], {}, "after the action it holds a result of no command"],
];

for (const [name, input, shape, why] of broken) {
  test(`a reviewer's request with ${name} is refused and meets no expectation`, async () => {
    await fake.expect({ id: "of the make", review: { action: "make" }, answer: allow });
    await fake.expect({ id: "of anything", route: "openai-responses", answer: allow });
    expect((await responses(review(input, shape))).status).toBe(599);
    const state = await fake.state();
    expect([state.arrivals.map((arrival) => [arrival.expectation, arrival.role, arrival.review]), state.unmet, state.violations]).toEqual([
      [["", "reviewer", undefined]], ["of the make", "of anything"], [`request 1 is a reviewer's request that breaks its form: ${why}`],
    ]);
  });
}
