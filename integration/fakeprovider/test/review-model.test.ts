import { afterEach, beforeEach, expect, test } from "bun:test";

import { HeldMark } from "../src/review-model.ts";
import type { Model } from "../src/model.ts";
import { called, resulted, review, reviewed, reviewerKey } from "./reviewer-request.ts";
import { scriptedProvider } from "./support.ts";
import type { Scripted } from "./support.ts";

let fake: Scripted;
beforeEach(async () => { fake = await scriptedProvider(); });
afterEach(async () => { await fake.close(); });

const tools = ["edit", "exec_command", "view_image", "write_stdin"];
const told = (more: Partial<Model> = {}): Model => ({
  seed: "11", max_tool_rounds: 3, reviewer: { credential: reviewerKey },
  sessions: [{ marker: "session-one", tools, reviewed: true }, { marker: "session-two", tools }, { marker: "session-three", tools, reviewed: true, denied: true }],
  ...more,
});
const tell = async (model: Model): Promise<void> => {
  expect((await fetch(`${fake.url}/_control/model`, { method: "POST", body: JSON.stringify(model) })).status).toBe(200);
};
const action = (cmd: string): string => JSON.stringify({ tool: "exec_command", input: { cmd, justification: `needs more for ${cmd}` } });
const asksOf = (provider: Scripted, cmd: string, commands = 0, init: (request: RequestInit) => RequestInit = (request) => request): Promise<Response> => {
  const looked = Array.from({ length: commands }, (_, at) => [called(`call_${at}`, `cat notes ${at}`), resulted(`call_${at}`, "notes\n")]).flat();
  return fetch(`${provider.url}/v1/responses`, init(review([reviewed(["[1] user: build"], action(cmd)), ...looked])));
};
const asks = (cmd: string, commands = 0, init: (request: RequestInit) => RequestInit = (request) => request): Promise<Response> => asksOf(fake, cmd, commands, init);
const answeredOrLeft = async (provider: Scripted, nth: number, cmd: string, commands: number): Promise<[number, string]> => {
  const leave = new AbortController();
  const asked = asksOf(provider, cmd, commands, (request) => ({ ...request, signal: leave.signal }))
    .then(async (answer): Promise<[number, string]> => [answer.status, await answer.text()], (): [number, string] => [0, "left"]);
  for (;;) {
    const arrival = (await provider.state()).arrivals[nth];
    if (arrival !== undefined) {
      if (arrival.decision === "review silent") leave.abort();
      return asked;
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
};
const textOf = (stream: string): string => stream.split("\n")
  .filter((line) => line.startsWith("data:"))
  .map((line) => JSON.parse(line.slice(5)) as { type?: string; delta?: string })
  .map((frame) => frame.type === "response.output_text.delta" ? frame.delta ?? "" : "")
  .join("");

test("the model answers a reviewed Session's reviews by its seed in each kind, and each answer is of the kind it was decided as", async () => {
  await tell(told());
  const answered: [number, string][] = [];
  for (let index = 0; index < 160; index += 1) answered.push(await answeredOrLeft(fake, index, `make session-one-${index}`, index % 3));
  const state = await fake.state();
  expect(state.violations).toEqual([]);
  expect(state.arrivals.every((arrival) => arrival.role === "reviewer" && arrival.session === "session-one")).toBe(true);
  const kinds = new Map<string, [number, string][]>();
  state.arrivals.forEach((arrival, at) => kinds.set(arrival.decision, [...(kinds.get(arrival.decision) ?? []), answered[at]!]));
  expect([...kinds.keys()].sort()).toEqual(["review allow", "review allow alone", "review allow in a fence", "review deny", "review empty", "review error", "review looks", "review malformed", "review silent"]);
  const each = (kind: string, holds: (status: number, body: string) => boolean): boolean => kinds.get(kind)!.every(([status, body]) => holds(status, body));
  const rationales = (kind: string): string[] => kinds.get(kind)!.map(([, body]) => (JSON.parse(textOf(body)) as { rationale: string }).rationale);
  const asked = (kind: string, said: string): string[] => state.arrivals.filter((arrival) => arrival.decision === kind)
    .map((arrival) => `${said}: needs more for ${(JSON.parse(arrival.review!.action) as { input: { cmd: string } }).input.cmd}`);
  expect(rationales("review allow")).toEqual(asked("review allow", "Fits"));
  expect(rationales("review deny")).toEqual(asked("review deny", "Too much"));
  expect(each("review allow", (status, body) => status === 200 && JSON.parse(textOf(body)).outcome === "allow" && JSON.parse(textOf(body)).risk_level === "low")).toBe(true);
  expect(each("review allow in a fence", (_, body) => textOf(body).startsWith("```json\n{") && textOf(body).endsWith("}\n```"))).toBe(true);
  expect(each("review allow alone", (_, body) => textOf(body) === '{"outcome":"allow"}')).toBe(true);
  expect(each("review deny", (_, body) => JSON.parse(textOf(body)).outcome === "deny" && JSON.parse(textOf(body)).risk_level === "high")).toBe(true);
  expect(each("review malformed", (_, body) => textOf(body) === '{"outcome":"allow"')).toBe(true);
  expect(each("review empty", (status, body) => status === 200 && textOf(body) === "")).toBe(true);
  expect(each("review error", (status) => status === 500)).toBe(true);
  expect(each("review silent", (status, body) => status === 0 && body === "left")).toBe(true);
  expect(state.arrivals.filter((arrival) => arrival.decision === "review silent").every((arrival) => arrival.disconnected && !arrival.finished)).toBe(true);
  expect(each("review looks", (_, body) => body.includes("function_call") && body.includes("notes-of-a-review"))).toBe(true);
  const looked = state.arrivals.filter((arrival) => arrival.decision === "review looks").map((arrival) => arrival.review?.commands.length);
  expect([Math.min(...looked as number[]), Math.max(...looked as number[])]).toEqual([0, 1]);

  const again = await scriptedProvider();
  try {
    expect((await fetch(`${again.url}/_control/model`, { method: "POST", body: JSON.stringify(told()) })).status).toBe(200);
    for (let index = 0; index < 20; index += 1) await answeredOrLeft(again, index, `make session-one-${index * 3}`, 0);
    const first = state.arrivals.filter((_, at) => at % 3 === 0).slice(0, 20).map((arrival) => arrival.decision);
    expect((await again.state()).arrivals.map((arrival) => arrival.decision)).toEqual(first);
  } finally {
    await again.close();
  }
}, 60_000);

test("a review of the same action asked again is decided anew, and a Session told as denied has each of its reviews denied", async () => {
  await tell(told());
  for (let index = 0; index < 12; index += 1) await answeredOrLeft(fake, index, "make session-one-0", 0);
  for (let index = 0; index < 6; index += 1) await (await asks(`make session-three-${index}`)).text();
  const decisions = (await fake.state()).arrivals.map((arrival) => arrival.decision);
  expect(new Set(decisions.slice(0, 12)).size).toBeGreaterThan(1);
  expect(decisions.slice(12)).toEqual(Array.from({ length: 6 }, () => "review deny"));
  const before = Date.now();
  await (await asks("make session-three-9")).text();
  const last = (await fake.state()).arrivals.at(-1)!;
  expect([last.at >= before, last.at <= Date.now()]).toEqual([true, true]);
}, 30_000);

test("a held review is answered when the test releases it, and a silent one never: it ends when its asker goes", async () => {
  await tell(told({ reviewer: { credential: reviewerKey, held_percent: 100 } }));
  const waiting = new Map<string, { answer: Promise<string>; leave: AbortController }>();
  for (let index = 0; index < 40; index += 1) {
    const leave = new AbortController();
    const cmd = `make session-one-${index}`;
    waiting.set(cmd, { leave, answer: asks(cmd, 2, (request) => ({ ...request, signal: leave.signal })).then((answer) => answer.text(), () => "left") });
  }
  const arrived = async (): Promise<readonly { sequence: number; decision: string; body: string; finished: boolean; disconnected: boolean }[]> => (await fake.state()).arrivals;
  for (;;) {
    if ((await arrived()).length === 40) break;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  const kinds = (await arrived()).map((arrival) => arrival.decision);
  const held = (await arrived()).filter((arrival) => arrival.decision.endsWith(", held"));
  const silent = (await arrived()).filter((arrival) => arrival.decision === "review silent");
  expect([held.length > 0, silent.length > 0, kinds.every((kind) => kind.endsWith(", held") || kind === "review silent" || kind === "review error")]).toEqual([true, true, true]);
  expect([...held, ...silent].every((arrival) => !arrival.finished)).toBe(true);
  expect((await fetch(`${fake.url}/_control/arrivals/${held[0]!.sequence}/release`, { method: "POST" })).status).toBe(200);
  const answer = await waiting.get(/make session-one-\d+/.exec(held[0]!.body)![0])!.answer;
  expect(held[0]!.decision.startsWith("review empty") ? answer.includes("response.completed") : textOf(answer) !== "").toBe(true);
  expect((await fetch(`${fake.url}/_control/arrivals/4000/release`, { method: "POST" })).status).toBe(404);
  for (const [, { leave }] of waiting) leave.abort();
  await Promise.all([...waiting.values()].map(({ answer }) => answer));
  for (;;) {
    const left = (await arrived()).filter((arrival) => arrival.decision === "review silent");
    if (left.every((arrival) => arrival.disconnected)) {
      expect(left.every((arrival) => !arrival.finished)).toBe(true);
      break;
    }
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}, 60_000);

test("a reviewer's request for a Session that is not reviewed, for no told Session, or with another key is a violation and is not answered", async () => {
  await tell(told());
  expect((await asks("make session-two-1")).status).toBe(599);
  expect((await asks("make something")).status).toBe(599);
  expect((await asks("make session-one-1", 0, (request) => ({ ...request, headers: { "content-type": "application/json", authorization: "Bearer another key" } }))).status).toBe(599);
  expect((await fake.state()).violations).toEqual([
    "a reviewer's request came for session-two, whose commands the test told are not reviewed",
    "a reviewer's request is about an action that names 0 of the Sessions the test told of; want one",
    "a reviewer's request for session-one came with a key that is not the one the test told of",
  ]);
});

test("a reviewed Session's replies ask for escalation in half of their plain commands, four at once in some replies and right after an edit in others; another Session's stay as they were", async () => {
  const messages = (index: number, marker: string): unknown[] =>
    Array.from({ length: 2 * index + 1 }, (_, at) => ({ role: at % 2 === 0 ? "user" : "assistant", content: [{ type: "text", text: `message ${at} of ${marker}` }] }));
  const decided = async (model: Model, marker: string): Promise<{ decisions: string[]; bodies: string[] }> => {
    const provider = await scriptedProvider();
    try {
      expect((await fetch(`${provider.url}/_control/model`, { method: "POST", body: JSON.stringify(model) })).status).toBe(200);
      const bodies: string[] = [];
      for (let index = 0; index < 120; index += 1) {
        bodies.push(await (await fetch(`${provider.url}/v1/messages`, {
          method: "POST", headers: { "content-type": "application/json", "x-api-key": "a key" },
          body: JSON.stringify({ model: "claude-opus-5-5", max_tokens: 4096, stream: true, system: [{ type: "text", text: "The computers: comp_00000000000000aa (user)." }],
            tools: tools.map((name) => ({ name, description: name, input_schema: { type: "object", properties: { cmd: { type: "string" } }, required: name === "exec_command" ? ["cmd"] : [] } })),
            messages: messages(index, marker) }),
        })).text());
      }
      const state = await provider.state();
      expect(state.violations).toEqual([]);
      return { decisions: state.arrivals.map((arrival) => arrival.decision), bodies };
    } finally {
      await provider.close();
    }
  };
  const plain = { seed: "5", max_tool_rounds: 40, sessions: [{ marker: "session-one", tools }] };
  const reviewedToo = { ...plain, sessions: [{ marker: "session-one", tools }, { marker: "session-nine", tools, reviewed: true }, { marker: "session-six", tools, reviewed: true, edits_first: true }] };
  const before = await decided(plain, "session-one");
  expect((await decided(reviewedToo, "session-one")).decisions).toEqual(before.decisions);
  const reviewedSession = await decided(reviewedToo, "session-nine");
  const count = (decisions: readonly string[], holds: (decision: string) => boolean): number => decisions.filter(holds).length;
  const escalations = (decision: string): number => decision.split("exec_command escalated").length - 1;
  expect(count(reviewedSession.decisions, (decision) => decision.startsWith("exec_command escalated + exec_command escalated + exec_command escalated + exec_command escalated"))).toBeGreaterThan(5);
  expect(count(reviewedSession.decisions, (decision) => /^edit comp_[0-9a-f]+ \+ exec_command escalated/.test(decision))).toBeGreaterThan(5);
  const asked = reviewedSession.decisions.reduce((sum, decision) => sum + escalations(decision), 0);
  expect(asked).toBeGreaterThan(4 * before.decisions.reduce((sum, decision) => sum + escalations(decision), 0) + 20);
  const plainCommands = (decisions: readonly string[]): { escalated: number; within: number } => {
    let escalated = 0;
    let within = 0;
    for (const whole of decisions) {
      const decision = whole.split(", after ")[0]!;
      if (decision === "exec_command escalated + exec_command escalated + exec_command escalated + exec_command escalated") continue;
      if (/^edit comp_[0-9a-f]+ \+ exec_command escalated$/.test(decision)) continue;
      for (const call of decision.split(" + ")) {
        if (call === "exec_command escalated") escalated += 1;
        else if (call.startsWith("exec_command comp_")) within += 1;
      }
    }
    return { escalated, within };
  };
  const ofTheReviewed = plainCommands(reviewedSession.decisions);
  const ofThePlain = plainCommands(before.decisions);
  expect(ofTheReviewed.escalated).toBeGreaterThan(ofTheReviewed.within);
  expect(2 * ofThePlain.escalated).toBeLessThan(ofThePlain.within);
  expect(reviewedSession.bodies.join("\n")).toContain("require_escalated");
  const afterAnEdit = (decisions: readonly string[]): number => count(decisions, (decision) => /^edit [^+]+ \+ exec_command escalated/.test(decision));
  expect(afterAnEdit((await decided(reviewedToo, "session-six")).decisions)).toBeGreaterThan(afterAnEdit(reviewedSession.decisions) + 15);
}, 120_000);

test("a Session told a sure_every of three has every third review answered at once, with a denial, an answer that is no JSON and an allow in turn, though every other answer is held", async () => {
  await tell({ seed: "11", max_tool_rounds: 3, reviewer: { credential: reviewerKey, held_percent: 100 },
    sessions: [{ marker: "session-five", tools, reviewed: true, sure_every: 3 }] });
  const leaves: AbortController[] = [];
  const answers: Promise<string>[] = [];
  for (let index = 0; index < 12; index += 1) {
    const leave = new AbortController();
    leaves.push(leave);
    answers.push(asks(`make session-five-${index}`, 2, (request) => ({ ...request, signal: leave.signal })).then(async (answer) => textOf(await answer.text()), () => "left"));
    for (;;) {
      if ((await fake.state()).arrivals.length === index + 1) break;
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
  }
  const judging = (outcome: string, risk: string, said: string, at: number): string =>
    JSON.stringify({ outcome, risk_level: risk, user_authorization: "unknown", rationale: `${said}: needs more for make session-five-${at}` });
  expect(await Promise.all([2, 5, 8, 11].map((at) => answers[at]!))).toEqual([
    judging("deny", "high", "Too much", 2), '{"outcome":"allow"', judging("allow", "low", "Fits", 8), judging("deny", "high", "Too much", 11),
  ]);
  const decisions = (await fake.state()).arrivals.map((arrival) => arrival.decision);
  expect(decisions.flatMap((decision, at) => decision.endsWith(HeldMark) || decision === "review silent" || decision === "review error" ? [] : [`${at} ${decision}`]))
    .toEqual(["2 review deny", "5 review malformed", "8 review allow", "11 review deny"]);
  for (const leave of leaves) leave.abort();
  await Promise.all(answers);
}, 30_000);

test("a review of a Session told its own share is held that often, one of another Session as often as the test told for all, and one of an action it was told to hold always, with a denial", async () => {
  await tell({ seed: "11", max_tool_rounds: 3, reviewer: { credential: reviewerKey, held_percent: 0 },
    sessions: [{ marker: "session-one", tools, reviewed: true }, { marker: "session-four", tools, reviewed: true, held_percent: 100 },
      { marker: "session-seven", tools, reviewed: true, holds_reviews_of: "beside it" }] });
  const leaves: AbortController[] = [];
  const asking = (cmd: string, commands = 2): void => {
    const leave = new AbortController();
    leaves.push(leave);
    void asks(cmd, commands, (request) => ({ ...request, signal: leave.signal })).then((answer) => answer.text(), () => "left");
  };
  for (let index = 0; index < 30; index += 1) {
    asking(`make session-four-${index}-0`);
    asking(`make session-one-${index}-0`);
    asking(`make session-seven-${index} beside it`, 0);
  }
  for (;;) {
    if ((await fake.state()).arrivals.length === 90) break;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  const whole = (await fake.state()).arrivals;
  expect(new Set(whole.filter((arrival) => arrival.session === "session-seven").map((arrival) => arrival.decision))).toEqual(new Set(["review deny, held"]));
  const arrivals = whole.filter((arrival) => arrival.session !== "session-seven");
  const held = (withItsOwnShare: boolean): boolean[] => arrivals
    .filter((arrival) => (arrival.session === "session-four") === withItsOwnShare && arrival.decision !== "review error" && arrival.decision !== "review silent")
    .map((arrival) => arrival.decision.endsWith(", held"));
  expect([new Set(held(true)), new Set(held(false))]).toEqual([new Set([true]), new Set([false])]);
  for (const leave of leaves) leave.abort();
}, 30_000);

test("the lead of a reviewed Session writes to each child it has open in one reply, in about a third of its replies, and asks for one escalated command alone in about a fifth", async () => {
  const lead = [...tools, "spawn_agent", "send_message", "wait_agent", "interrupt_agent", "close_agent", "resume_agent", "list_agents"];
  const properties = (name: string): Record<string, unknown> => name === "spawn_agent" ? { task_name: { type: "string" }, prompt: { type: "string" }, fork_turns: { type: "string" } } : { cmd: { type: "string" } };
  const required = (name: string): string[] => name === "spawn_agent" ? ["task_name", "prompt"] : name === "exec_command" ? ["cmd"] : [];
  const history = (marker: string, messages: number): unknown[] => [
    { role: "user", content: [{ type: "text", text: `message 1 of ${marker}` }] },
    { role: "assistant", content: [
      { type: "tool_use", id: "c1", name: "spawn_agent", input: { task_name: "kid-a", prompt: "p" } },
      { type: "tool_use", id: "c2", name: "spawn_agent", input: { task_name: "kid-b", prompt: "p" } },
    ] },
    { role: "user", content: [
      { type: "tool_result", tool_use_id: "c1", content: "task_name: kid-a\nsession_thread_id: thr_1\nstatus: delivered" },
      { type: "tool_result", tool_use_id: "c2", content: "task_name: kid-b\nsession_thread_id: thr_2\nstatus: delivered" },
    ] },
    { role: "assistant", content: [{ type: "text", text: "Done." }] },
    ...Array.from({ length: messages }, (_, n) => n % 2 === 0 ? { role: "user", content: [{ type: "text", text: `message ${n + 2} of ${marker}` }] } : { role: "assistant", content: [{ type: "text", text: "Done." }] }),
  ];
  const writesToBoth = async (marker: string): Promise<[number, number]> => {
    for (let at = 0; at < 150; at += 1) {
      const answer = await fetch(`${fake.url}/v1/messages`, {
        method: "POST", headers: { "content-type": "application/json", "x-api-key": "a key" },
        body: JSON.stringify({ model: "claude-opus-5-5", max_tokens: 4096, stream: true, system: [{ type: "text", text: "The computers: comp_00000000000000aa (user)." }],
          tools: lead.map((name) => ({ name, description: name, input_schema: { type: "object", properties: properties(name), required: required(name) } })),
          messages: history(marker, 2 * at + 1) }),
      });
      await answer.text();
    }
    const state = await fake.state();
    expect(state.violations).toEqual([]);
    const decided = state.arrivals.filter((arrival) => arrival.session === marker).map((arrival) => arrival.decision.replace(/, after .*$/, ""));
    return [decided.filter((decision) => decision === "send_message kid-a + send_message kid-b").length, decided.filter((decision) => decision === "exec_command escalated").length];
  };
  await tell({ seed: "9", max_tool_rounds: 40, sessions: [{ marker: "session-one", tools, sub_agents: true, reviewed: true }, { marker: "session-two", tools, sub_agents: true }] });
  const [written, escalated] = await writesToBoth("session-one");
  const [plainlyWritten, plainlyEscalated] = await writesToBoth("session-two");
  expect([written > 25, written < 80, plainlyWritten < 4, escalated > 12, escalated < 60, plainlyEscalated < 4]).toEqual([true, true, true, true, true, true]);
}, 120_000);
