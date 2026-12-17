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
