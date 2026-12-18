import { expect, test } from "bun:test";

import { scriptedProvider } from "./support.ts";

const ask = (url: string, stream: boolean): Promise<Response> => fetch(`${url}/v1/chat/completions`, {
  method: "POST",
  headers: { "content-type": "application/json", authorization: "Bearer test-chat-key" },
  body: JSON.stringify({ model: "step-5", stream, messages: [{ role: "user", content: "hello chat" }] }),
});

test("the Chat route streams reasoning_content in the order the reply gave its thoughts, words and calls", async () => {
  const fake = await scriptedProvider();
  try {
    await fake.expect({
      id: "chat-stream-reasoning",
      route: "openai-chat",
      credential: "test-chat-key",
      answer: {
        kind: "reply",
        events: [
          { type: "reasoning", text: "first thought " },
          { type: "text", text: "the answer" },
          { type: "reasoning", text: "second thought" },
          { type: "tool_call", name: "Read", arguments: { path: "/tmp/a", lines: 3 } },
        ],
      },
    });
    const answer = await ask(fake.url, true);
    expect(answer.status).toBe(200);
    const lines = (await answer.text()).split("\n").filter((line) => line.startsWith("data:"));
    const frames = lines
      .map((line) => line.slice(5).trim())
      .filter((payload) => payload !== "[DONE]" && payload !== "")
      .map((payload) => JSON.parse(payload) as { choices?: Array<{ delta?: Record<string, unknown> }> });
    const deltas = frames.flatMap((frame) => frame.choices ?? []).map((choice) => choice.delta ?? {});
    let reasoning = "";
    let text = "";
    let argumentsJson = "";
    const order: string[] = [];
    for (const delta of deltas) {
      if (typeof delta.reasoning_content === "string") {
        reasoning += delta.reasoning_content;
        order.push("reasoning");
      }
      if (typeof delta.content === "string" && delta.content !== "") {
        text += delta.content;
        order.push("text");
      }
      const calls = delta.tool_calls as Array<{ function?: { name?: string; arguments?: string } }> | undefined;
      if (calls !== undefined) {
        order.push("tool_call");
        for (const call of calls) {
          if (call.function?.arguments !== undefined) argumentsJson += call.function.arguments;
        }
      }
    }
    expect(reasoning).toBe("first thought second thought");
    expect(text).toBe("the answer");
    expect(JSON.parse(argumentsJson)).toEqual({ path: "/tmp/a", lines: 3 });
    expect([...new Set(order)]).toEqual(["reasoning", "text", "tool_call"]);
    expect(order.indexOf("reasoning")).toBeLessThan(order.indexOf("text"));
    expect(order.lastIndexOf("reasoning")).toBeLessThan(order.indexOf("tool_call"));
    expect(await fake.state()).toMatchObject({ unmet: [], violations: [] });
  } finally {
    await fake.close();
  }
}, 20_000);

test("the Chat route returns reasoning_content on a non-streaming reply", async () => {
  const fake = await scriptedProvider();
  try {
    await fake.expect({
      id: "chat-json-reasoning",
      route: "openai-chat",
      credential: "test-chat-key",
      answer: {
        kind: "reply",
        events: [
          { type: "reasoning", text: "weighing" },
          { type: "text", text: "Hello from the fake." },
        ],
      },
    });
    const answer = await ask(fake.url, false);
    expect(answer.status).toBe(200);
    const body = await answer.json() as { choices: Array<{ message: Record<string, unknown> }> };
    expect(body.choices[0]?.message.reasoning_content).toBe("weighing");
    expect(body.choices[0]?.message.content).toBe("Hello from the fake.");
    expect(await fake.state()).toMatchObject({ unmet: [], violations: [] });
  } finally {
    await fake.close();
  }
}, 20_000);

const chatFrames = async (answer: Response): Promise<{ readonly frames: string[]; readonly broken: boolean }> => {
  const reader = answer.body!.getReader();
  let text = "";
  let broken = false;
  try {
    for (;;) {
      const part = await reader.read();
      if (part.done) break;
      text += new TextDecoder().decode(part.value);
    }
  } catch {
    broken = true;
  }
  const frames = text.split("\n").filter((line) => line.startsWith("data:")).map((line) => line.slice(5).trim()).map((payload) => {
    if (payload === "[DONE]") return "done";
    const delta = (JSON.parse(payload) as { choices?: Array<{ delta?: Record<string, unknown> }> }).choices?.[0]?.delta ?? {};
    if (typeof delta.reasoning_content === "string") return `thought ${delta.reasoning_content.trim()}`;
    if (typeof delta.content === "string" && delta.content !== "") return `word ${delta.content.trim()}`;
    return delta.role === undefined ? "end" : "role";
  });
  return { frames, broken };
};

test("a Chat reply with reasoning cut after two words delivers its thoughts and those two words, as the Messages route counts a cut", async () => {
  const fake = await scriptedProvider();
  try {
    await fake.expect({
      id: "chat-cut-reasoning",
      route: "openai-chat",
      credential: "test-chat-key",
      answer: { kind: "reply", events: [{ type: "reasoning", text: "first second" }, { type: "text", text: "one two three" }], cut: { kind: "disconnect", after_chunks: 2 } },
    });
    const answer = await ask(fake.url, true);
    expect(answer.status).toBe(200);
    expect(await chatFrames(answer)).toEqual({ frames: ["role", "thought first", "thought second", "word one", "word two"], broken: true });
  } finally {
    await fake.close();
  }
}, 20_000);

test("a stalled Chat reply with reasoning delivers what came before the stall, and another reply is answered meanwhile", async () => {
  const fake = await scriptedProvider();
  try {
    await fake.expect({
      id: "chat-stalled-reasoning",
      route: "openai-chat",
      credential: "test-chat-key",
      contains: "hello chat",
      answer: { kind: "reply", events: [{ type: "reasoning", text: "thinking" }, { type: "text", text: "one two" }], cut: { kind: "stall", after_chunks: 1 } },
    });
    await fake.expect({ id: "chat-beside", route: "openai-chat", credential: "test-chat-key", contains: "beside", answer: { kind: "reply", events: [{ type: "text", text: "beside words" }] } });
    const within = <T>(promise: Promise<T>, what: string): Promise<T> => Promise.race([promise, Bun.sleep(5_000).then(() => { throw new Error(`${what} within 5 s`); })]);
    const stalled = await within(ask(fake.url, true), "no headers of the stalled reply");
    const reader = stalled.body!.getReader();
    let before = "";
    while (!before.includes("one")) before += new TextDecoder().decode((await within(reader.read(), "no frames before the stall")).value);
    expect(before).toContain("\"reasoning_content\":\"thinking\"");
    const beside = await within(fetch(`${fake.url}/v1/chat/completions`, {
      method: "POST",
      headers: { "content-type": "application/json", authorization: "Bearer test-chat-key" },
      body: JSON.stringify({ model: "step-5", stream: true, messages: [{ role: "user", content: "beside" }] }),
    }).then(chatFrames), "no answer to the other reply");
    expect(beside.frames).toEqual(["role", "word beside", "word words", "end", "done"]);
    await reader.cancel();
  } finally {
    await fake.close();
  }
}, 20_000);
