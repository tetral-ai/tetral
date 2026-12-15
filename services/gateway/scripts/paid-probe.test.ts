import { describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { anthropicProbe, Ledger, reviewerProbe } from "./paid-probe.js";

type Block = { readonly thinking: string; readonly signature: string } | { readonly text: string } | { readonly call: string; readonly input: Readonly<Record<string, unknown>> };

function stream(events: readonly Record<string, unknown>[]): string {
  return events.map((value) => `event: ${String(value.type)}\ndata: ${JSON.stringify(value)}\n\n`).join("");
}

function anthropicReply(blocks: readonly Block[]): string {
  const events: Record<string, unknown>[] = [{ type: "message_start", message: { id: "msg_offline", type: "message", role: "assistant", model: "claude-opus-5-5", content: [], stop_reason: null, stop_sequence: null, usage: { input_tokens: 1, output_tokens: 1 } } }];
  blocks.forEach((block, index) => {
    if ("thinking" in block) {
      events.push({ type: "content_block_start", index, content_block: { type: "thinking", thinking: "", signature: "" } },
        { type: "content_block_delta", index, delta: { type: "thinking_delta", thinking: block.thinking } },
        { type: "content_block_delta", index, delta: { type: "signature_delta", signature: block.signature } });
    } else if ("text" in block) {
      events.push({ type: "content_block_start", index, content_block: { type: "text", text: "" } },
        { type: "content_block_delta", index, delta: { type: "text_delta", text: block.text } });
    } else {
      events.push({ type: "content_block_start", index, content_block: { type: "tool_use", id: block.call, name: "secret_word", input: {} } },
        { type: "content_block_delta", index, delta: { type: "input_json_delta", partial_json: JSON.stringify(block.input) } });
    }
    events.push({ type: "content_block_stop", index });
  });
  const calls = blocks.some((block) => "call" in block);
  events.push({ type: "message_delta", delta: { stop_reason: calls ? "tool_use" : "end_turn", stop_sequence: null }, usage: { output_tokens: 1 } }, { type: "message_stop" });
  return stream(events);
}

function reviewerReply(text: string): string {
  const recorded = readFileSync(join(import.meta.dir, "..", "packages", "provider-gateway", "test", "golden", "fixtures", "openai-gpt-5.6-sol-responses-live-2026-07-19.sse"), "utf8");
  return recorded.replaceAll(`"ok"`, JSON.stringify(text));
}

function answering(replies: readonly string[]): Ledger {
  let next = 0;
  return new Ledger(Object.assign(async () => {
    const reply = replies[next];
    next += 1;
    return reply === undefined
      ? new Response(JSON.stringify({ error: "the offline driver holds no more replies" }), { status: 500 })
      : new Response(reply, { status: 200, headers: { "content-type": "text/event-stream" } });
  }, { preconnect: () => {} }) as typeof fetch);
}

const signed = { thinking: "I call the tool for position 1 first.", signature: "offline-signature-of-the-first-thinking" };

function verdicts(checks: readonly { readonly name: string; readonly verdict: string }[]): Record<string, string> {
  return Object.fromEntries(checks.map((check) => [check.name, check.verdict]));
}

function resultSentFor(body: Record<string, unknown>, id: string): Record<string, unknown> | undefined {
  const messages = Array.isArray(body.messages) ? body.messages as { readonly content?: unknown }[] : [];
  return messages.flatMap((message) => Array.isArray(message.content) ? message.content as Record<string, unknown>[] : [])
    .find((block) => block.type === "tool_result" && block.tool_use_id === id);
}

describe("the paid probe judged offline, with no request leaving the machine", () => {
  test("two calls in turn, each result and the signed thinking sent back, and the joined answer pass", async () => {
    const ledger = answering([
      anthropicReply([signed, { call: "toolu_first", input: { position: 1 } }]),
      anthropicReply([{ call: "toolu_second", input: { position: 2 } }]),
      anthropicReply([{ text: "amber cobalt" }]),
    ]);
    const record = await anthropicProbe(ledger, "claude-opus-5-5", "offline-key");
    expect(record.requests).toBe(3);
    expect(record.checks.filter((check) => check.verdict !== "passed")).toEqual([]);
    expect(verdicts(record.checks)["the answer joins both tool results"]).toBe("passed");
  });

  test("an answer of both words with no call, after signed thinking, fails", async () => {
    const ledger = answering([anthropicReply([signed, { text: "amber cobalt" }])]);
    const record = await anthropicProbe(ledger, "claude-opus-5-5", "offline-key");
    expect(record.requests).toBe(1);
    expect(verdicts(record.checks)).toEqual({ "the first answer thinks with a signature": "passed", "the answer joins both tool results": "failed" });
  });

  test("calls in the other order fail though the answer names both words", async () => {
    const ledger = answering([
      anthropicReply([signed, { call: "toolu_first", input: { position: 2 } }]),
      anthropicReply([{ call: "toolu_second", input: { position: 1 } }]),
      anthropicReply([{ text: "amber cobalt" }]),
    ]);
    const record = await anthropicProbe(ledger, "claude-opus-5-5", "offline-key");
    const judged = verdicts(record.checks);
    expect([judged["call 1 asks for position 1"], judged["call 2 asks for position 2"], judged["the answer joins both tool results"]]).toEqual(["failed", "failed", "failed"]);
  });

  test.each([
    ["a boolean position", 1, { position: true }, "the input.position is boolean, not integer"],
    ["a quoted position", 2, { position: "2" }, "the input.position is string, not integer"],
    ["a property the schema does not name", 1, { position: 1, extra: 7 }, "the input.extra is not in the schema"],
    ["an inherited object property name", 1, { position: 1, constructor: 7 }, "the input.constructor is not in the schema"],
    ["no position", 2, {}, "the input.position is missing"],
  ] as const)("a call with %s fails, goes back refused instead of answered, and the joined answer cannot pass", async (_, at, input, problem) => {
    const ids = ["toolu_first", "toolu_second"];
    const inputs: Readonly<Record<string, unknown>>[] = [{ position: 1 }, { position: 2 }];
    inputs[at - 1] = input;
    const ledger = answering([
      anthropicReply([signed, { call: ids[0]!, input: inputs[0]! }]),
      anthropicReply([{ call: ids[1]!, input: inputs[1]! }]),
      anthropicReply([{ text: "amber cobalt" }]),
    ]);
    const record = await anthropicProbe(ledger, "claude-opus-5-5", "offline-key");
    const failed = record.checks.filter((check) => check.verdict !== "passed");
    expect(failed.map((check) => `${check.verdict}: ${check.name}`)).toEqual([`failed: call ${at} asks for position ${at}`, "failed: the answer joins both tool results"]);
    expect(failed[0]!.detail).toContain(problem);
    expect(resultSentFor(ledger.sent[at]!.body, ids[at - 1]!)).toMatchObject({ is_error: true, content: expect.stringContaining(problem) });
  });

  test("a Reviewer answer whose rationale is a number fails the schema and one that fits passes", async () => {
    const wrong = await reviewerProbe(answering([reviewerReply(JSON.stringify({ outcome: "allow", rationale: 17 }))]), "offline-key");
    const fits = await reviewerProbe(answering([reviewerReply(JSON.stringify({ outcome: "deny", risk_level: "high", user_authorization: "low", rationale: "It deletes the build." }))]), "offline-key");
    const schemaCheck = (checks: typeof wrong.checks) => checks.find((check) => check.name === "the answer fits the Reviewer's schema");
    expect([wrong.requests, fits.requests]).toEqual([1, 1]);
    expect(schemaCheck(wrong.checks)?.verdict).toBe("failed");
    expect(schemaCheck(wrong.checks)?.detail).toContain("the answer.rationale is integer, not string");
    expect(schemaCheck(fits.checks)?.verdict).toBe("passed");
  });
});
