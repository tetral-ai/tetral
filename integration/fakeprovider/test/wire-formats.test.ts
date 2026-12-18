import { expect, test } from "bun:test";

import { NormalizedProviderEventType } from "../../../services/gateway/packages/lowering/src/normalized-stream.ts";
import { createProviderClientRegistry } from "../../../services/gateway/packages/provider-gateway/src/providers/clients.ts";
import type { ResolvedProviderCredential } from "../../../services/gateway/packages/provider-gateway/src/providers/credentials.ts";
import { createProviderTransport } from "../../../services/gateway/packages/provider-gateway/src/providers/transport.ts";
import { validProviderRequest } from "../../../services/gateway/packages/provider-gateway/test/unit/fixtures.ts";
import { throughLoopback } from "../gateway/loopback-transport.ts";
import { scriptedProvider } from "./support.ts";

const session = { source: "session", authType: "provider_api_key", vaultId: "vlt_1", accessMode: "user_api_key" } as const;

const routes: readonly {
  readonly route: "anthropic-messages" | "openai-responses" | "openai-chat";
  readonly url: string;
  readonly model: { readonly providerId: string; readonly modelId: string; readonly variant: string };
  readonly credential: ResolvedProviderCredential;
  readonly key: string;
  readonly reasoning: string;
}[] = [
  {
    route: "anthropic-messages",
    url: "https://api.anthropic.com/v1/messages",
    model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" },
    credential: { source: "platform", authType: "provider_api_key", providerId: "anthropic", supplyMode: "anthropic-api-key", platformKey: { keyId: "pfk_1", providerId: "anthropic", key: "test-anthropic-platform-key", weight: 1, priority: 0, cacheScope: "scope" } },
    key: "test-anthropic-platform-key",
    reasoning: "weighing",
  },
  {
    route: "openai-responses",
    url: "https://api.openai.com/v1/responses",
    model: { providerId: "openai", modelId: "gpt-6.2-astra", variant: "" },
    credential: { ...session, providerId: "openai", supplyMode: "openai-api-key", credentialId: "cred_openai", apiKey: "test-openai-session-key" },
    key: "test-openai-session-key",
    reasoning: "weighing",
  },
  {
    route: "openai-responses",
    url: "https://chatgpt.com/backend-api/codex/responses",
    model: { providerId: "openai", modelId: "gpt-6.2-astra", variant: "" },
    credential: { source: "session", authType: "provider_oauth", providerId: "openai", supplyMode: "openai-chatgpt-oauth", vaultId: "vlt_1", credentialId: "cred_openai_oauth", accessMode: "oauth", accessToken: "test-openai-oauth-access", refreshToken: "test-openai-oauth-refresh", expiresAt: "2999-01-01T00:00:00.000Z", accountId: "acct_1" },
    key: "test-openai-oauth-access",
    reasoning: "weighing",
  },
  {
    route: "openai-chat",
    url: "https://api.deepseek.com/chat/completions",
    model: { providerId: "deepseek", modelId: "deepseek-flash", variant: "" },
    credential: { ...session, providerId: "deepseek", supplyMode: "deepseek-api-key", credentialId: "cred_deepseek", apiKey: "test-deepseek-session-key" },
    key: "test-deepseek-session-key",
    reasoning: "weighing",
  },
  {
    route: "openai-chat",
    url: "https://api.stepfun.com/v1/chat/completions",
    model: { providerId: "stepfun", modelId: "step-5", variant: "" },
    credential: { ...session, providerId: "stepfun", supplyMode: "stepfun-api-key", credentialId: "cred_stepfun", apiKey: "test-stepfun-session-key" },
    key: "test-stepfun-session-key",
    reasoning: "weighing",
  },
  {
    route: "anthropic-messages",
    url: "https://api.minimax.cn/anthropic/v1/messages",
    model: { providerId: "minimax", modelId: "minimax-m4", variant: "" },
    credential: { ...session, providerId: "minimax", supplyMode: "minimax-coding-api-key", credentialId: "cred_minimax", apiKey: "test-minimax-session-key" },
    key: "test-minimax-session-key",
    reasoning: "weighing",
  },
];

test("the production client reads each wire format's reply through the production transport, under the address and credential of its route", async () => {
  const fake = await scriptedProvider();
  const transport = throughLoopback(createProviderTransport(), fake.url);
  try {
    const registry = createProviderClientRegistry({ fetch: transport.fetch });
    const read: unknown[] = [];
    for (const [index, { route, model, credential }] of routes.entries()) {
      await fake.expect({ id: `request-${index}`, route, answer: { kind: "reply", events: [{ type: "reasoning", text: "weighing" }, { type: "text", text: "Hello from the fake." }] } });
      let reasoning = "", text = "", finishes = 0;
      for await (const event of registry.stream({ request: validProviderRequest({ model }), credential })) {
        if (event.type === NormalizedProviderEventType.ReasoningDelta) reasoning += event.reasoning.text;
        if (event.type === NormalizedProviderEventType.TextDelta) text += event.text.text;
        if (event.type === NormalizedProviderEventType.Finish) finishes += 1;
      }
      const arrival = (await fake.reached(`request-${index}`, "finished", 5_000)).arrival;
      read.push([arrival?.url, arrival?.method, arrival?.credential, reasoning, text, finishes]);
    }
    expect(read).toEqual(routes.map(({ url, key, reasoning }) => [url, "POST", key, reasoning, "Hello from the fake.", 1]));
    expect(await fake.state()).toMatchObject({ unmet: [], violations: [] });
  } finally {
    await transport.close(new Date(Date.now() + 2_000));
    await fake.close();
  }
}, 20_000);

test("the production client reads a scripted tool call from each wire format, with the tool's name and the arguments as they were scripted", async () => {
  const fake = await scriptedProvider();
  const transport = throughLoopback(createProviderTransport(), fake.url);
  try {
    const registry = createProviderClientRegistry({ fetch: transport.fetch });
    const read: unknown[] = [];
    for (const [index, { route, model, credential }] of routes.entries()) {
      await fake.expect({ id: `request-${index}`, route, answer: { kind: "reply", events: [{ type: "text", text: "Reading." }, { type: "tool_call", name: "Read", arguments: { path: "/tmp/a b", lines: 3 } }] } });
      const calls: unknown[] = [];
      let text = "";
      for await (const event of registry.stream({ request: validProviderRequest({ model }), credential })) {
        if (event.type === NormalizedProviderEventType.TextDelta) text += event.text.text;
        if (event.type === NormalizedProviderEventType.ToolCall) calls.push([event.toolCall.name, JSON.parse(event.toolCall.inputJson), event.toolCall.id !== ""]);
      }
      read.push([text, calls]);
    }
    expect(read).toEqual(routes.map(() => ["Reading.", [["Read", { path: "/tmp/a b", lines: 3 }, true]]]));
    expect(await fake.state()).toMatchObject({ unmet: [], violations: [] });
  } finally {
    await transport.close(new Date(Date.now() + 2_000));
    await fake.close();
  }
}, 20_000);

test("a reply that pauses after its tool call has sent the whole call and nothing after it, goes on when released, and ends the client's read as a failure when cut", async () => {
  const fake = await scriptedProvider();
  const transport = throughLoopback(createProviderTransport(), fake.url);
  try {
    const registry = createProviderClientRegistry({ fetch: transport.fetch });
    const paused = routes.filter(({ route }) => route !== "openai-chat");
    const read: unknown[] = [];
    for (const [index, { route, model, credential }] of paused.entries()) {
      for (const end of ["release", "cut"] as const) {
        const id = `paused-${index}-${end}`;
        await fake.expect({ id, route, answer: { kind: "reply", events: [{ type: "tool_call", name: "Read", arguments: { path: "/tmp/a" } }, { type: "text", text: "after the call" }], pause_after_tool_calls: 1 } });
        const stream = registry.stream({ request: validProviderRequest({ model }), credential })[Symbol.asyncIterator]();
        let text = "";
        for (;;) {
          const next = await stream.next();
          if (next.done === true) throw new Error("the paused stream ended before its tool call");
          if (next.value.type === NormalizedProviderEventType.TextDelta) text += next.value.text.text;
          if (next.value.type === NormalizedProviderEventType.ToolCall) break;
        }
        const whilePaused = [text, (await fake.reached(id, "finished", 300)).status];
        await (end === "release" ? fake.release(id) : fake.cut(id));
        let ended = "ended";
        try {
          for (;;) {
            const next = await stream.next();
            if (next.done === true) break;
            if (next.value.type === NormalizedProviderEventType.TextDelta) text += next.value.text.text;
          }
        } catch {
          ended = "failed";
        }
        read.push([whilePaused, ended, text, (await fake.reached(id, "finished", 5_000)).status]);
      }
    }
    expect(read).toEqual(paused.flatMap(() => [[["", 408], "ended", "after the call", 200], [["", 408], "failed", "", 200]]));
    await fake.expect({ id: "chat", route: "openai-chat", answer: { kind: "reply", events: [], pause_after_tool_calls: 1 } }).then(() => { throw new Error("the Chat route took a pause"); }, (refused) => expect(String(refused)).toContain("marks the call's end"));
    expect(await fake.state()).toMatchObject({ unmet: [], violations: [] });
  } finally {
    await transport.close(new Date(Date.now() + 2_000));
    await fake.close();
  }
}, 30_000);
