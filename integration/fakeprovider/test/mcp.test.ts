import { afterEach, beforeEach, expect, test } from "bun:test";

import { mcpThroughLoopback } from "../gateway/mcp-loopback-fetch.ts";
import { McpEndpoints, McpIssuers, measuredJsonBytes, type McpRecord, type McpScript } from "../src/mcp.ts";
import { scriptedProvider } from "./support.ts";
import type { Scripted } from "./support.ts";
import { McpSDKClient } from "../../../services/gateway/packages/mcp-connector/src/client.ts";
import { adapterByEndpoint } from "../../../services/gateway/packages/mcp-connector/src/adapters/registry.ts";
import type { McpCallProgress } from "../../../services/gateway/packages/mcp-connector/src/service.ts";

let fake: Scripted;
let client: McpSDKClient;
let addresses: Record<string, string>;

const control = (path: string, init?: RequestInit): Promise<Response> => fetch(`${fake.url}/_control/mcp${path}`, init);
const send = async (method: string, path: string, body?: unknown): Promise<unknown> => {
  const answer = await control(path, { method, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
  const parsed = await answer.json() as unknown;
  if (answer.status !== 200) throw new Error(`${method} ${path} answered ${answer.status}: ${JSON.stringify(parsed)}`);
  return parsed;
};
const script = (server: "github" | "slack", value: McpScript): Promise<unknown> => send("POST", `/${server}/results`, value);
const record = async (server: "github" | "slack"): Promise<McpRecord[]> => (await send("GET", `/${server}/record`) as { requests: McpRecord[] }).requests;
const identity = (mcpServerName: "github" | "slack") => ({ workspaceId: "wksp_fake", sessionId: "sesn_fake", mcpServerName });
const call = async (mcpServerName: "github" | "slack", toolName: string, options?: { readonly progress?: McpCallProgress; readonly timeoutMs?: number }) => {
  const { refreshTriggered: _, ...result } = await client.callTool({ ...identity(mcpServerName), sessionThreadId: "thrd_fake", toolName, input: { query: "tetral" } }, options);
  return result;
};
const tool = (name: string) => ({ name, description: `The tool ${name}.`, inputSchema: { type: "object", properties: { query: { type: "string" } } } });

beforeEach(async () => {
  fake = await scriptedProvider();
  addresses = await (await control("/addresses")).json() as Record<string, string>;
  client = new McpSDKClient({
    serverResolver: { async resolve(input) {
      const adapter = adapterByEndpoint(McpEndpoints[input.mcpServerName as "github" | "slack"])!;
      return { configuredName: input.mcpServerName, endpoint: adapter.endpoint, adapter, agentKey: "" };
    } },
    credentialResolver: {
      async resolve(input) { return { ok: true, mode: "bearer", token: `token-of-${input.mcpServerName}`, tokenHash: "hash", vaultId: "vlt_fake", credentialId: "cred_fake" }; },
      async refresh() { throw new Error("a static token is never refreshed"); },
    },
    fetch: mcpThroughLoopback(() => JSON.stringify(addresses)),
  });
  await send("PUT", "/github/tools", { tools: [tool("search")] });
  await send("PUT", "/slack/tools", { tools: [tool("post")] });
});

afterEach(async () => {
  await client.closeAll();
  await fake.close();
});

test("the addresses name a loopback listener for each catalogue endpoint and its issuer", () => {
  expect(Object.keys(addresses)).toEqual(["https://api.githubcopilot.com/mcp/", "https://mcp.slack.com/mcp", "https://mcp.exa.ai/mcp", "https://github.com/login/oauth/access_token", "https://slack.com/api/oauth.v2.access"]);
  for (const address of Object.values(addresses)) expect(address).toMatch(/^http:\/\/127\.0\.0\.1:[0-9]+$/);
  expect(addresses[McpIssuers.github]).toBe(addresses[McpEndpoints.github]!);
});

test("the issuer of a fake MCP server renews a refresh token it gave and refuses another, and its record holds both", async () => {
  const through = mcpThroughLoopback(() => JSON.stringify(addresses));
  const renew = async (refresh: string): Promise<unknown[]> => {
    const answer = await through(McpIssuers.github, { method: "POST", headers: { "content-type": "application/x-www-form-urlencoded" }, body: new URLSearchParams({ grant_type: "refresh_token", refresh_token: refresh, client_id: "tetral-test" }) });
    return [answer.status, await answer.json()];
  };
  expect(await renew("refresh-of-scripts-1")).toEqual([200, { access_token: "token-of-scripts-1", refresh_token: "refresh-of-scripts-1", token_type: "Bearer", expires_in: 3600 }]);
  expect(await renew("another-refresh")).toEqual([400, { error: "invalid_grant" }]);
  expect((await record("github")).map((made) => [made.method, (made.params as Record<string, unknown>).refresh_token, made.http_status])).toEqual([["oauth/token", "refresh-of-scripts-1", 200], ["oauth/token", "another-refresh", 400]]);
});

test("an SDK client over the loopback lists the tools set, with titles, schemas, hints and the server title, and the record holds each request", async () => {
  const cyclic = { type: "object", $defs: { node: { type: "object", properties: { child: { $ref: "#/$defs/node" } } } }, properties: { root: { $ref: "#/$defs/node" } } };
  await send("PUT", "/github/tools", {
    server_title: "GitHub",
    tools: [
      { name: "create_issue", title: "Create issue", description: "Create an issue.", inputSchema: { type: "object" }, outputSchema: { type: "object", properties: { number: { type: "integer" } } }, annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: true, openWorldHint: true } },
      ...Array.from({ length: 119 }, (_, index) => tool(`tool_${index}`)),
    ],
  });
  await send("PUT", "/slack/tools", { tools: [{ name: "tree", description: "A cyclic schema.", inputSchema: cyclic }, ...Array.from({ length: 99 }, (_, index) => tool(`slack_${index}`))] });

  const github = await client.listTools(identity("github"));
  const slack = await client.listTools(identity("slack"));

  expect([github.serverTitle, github.tools.length, github.tools[0], slack.serverTitle, slack.tools.length, slack.tools[0]]).toEqual([
    "GitHub", 120,
    { name: "create_issue", title: "Create issue", description: "Create an issue.", inputSchema: { type: "object" }, outputSchema: { type: "object", properties: { number: { type: "integer" } } }, readOnlyHint: false, destructiveHint: false, idempotentHint: true, openWorldHint: true },
    "", 100,
    { name: "tree", title: "", description: "A cyclic schema.", inputSchema: cyclic },
  ]);
  const requests = await record("github");
  expect(requests.filter((request) => request.http_method === "POST").map((request) => [request.method, request.asked_url, request.credential, request.session])).toEqual([
    ["initialize", McpEndpoints.github, "token-of-github", "github-session-1"],
    ["notifications/initialized", McpEndpoints.github, "token-of-github", "github-session-1"],
    ["tools/list", McpEndpoints.github, "token-of-github", "github-session-1"],
  ]);
  expect(requests[0]?.headers["x-mcp-toolsets"]).toBe("default,actions");
});

test("scripted results come back whole: text, images and a PDF of exact sizes with their digests recorded, isError, and a result of an exact JSON size", async () => {
  await script("github", { id: "text", tool: "search", answer: { kind: "result", result: { content: [{ type: "text", text: "found" }], structuredContent: { hits: 1 } } } });
  await script("github", { id: "media", tool: "search", answer: { kind: "result", result: { content: [
    { type: "image", mimeType: "image/png", generate: { width: 3, height: 5 } },
    { type: "image", mimeType: "image/png", generate: { width: 8001, height: 2, bytes: 4096 } },
    { type: "resource", resource: { uri: "file:///report.pdf", mimeType: "application/pdf", generate: { bytes: 1000, prefix: "%PDF-1.4\n" } } },
  ] } } });
  await script("github", { id: "failed", tool: "search", answer: { kind: "result", result: { content: [{ type: "text", text: "denied" }], isError: true } } });
  await script("github", { id: "sized", tool: "search", answer: { kind: "result", result: { content: [{ type: "text", text: "pad:" }, { type: "image", mimeType: "image/png", generate: { width: 1, height: 1 } }], isError: false }, json_bytes: 262_144 } });

  expect(await call("github", "search")).toEqual({ content: [{ type: "text", text: "found" }], structuredContent: { hits: 1 } });
  const media = await call("github", "search");
  const [first, second, pdf] = media.content as unknown as [{ data: string }, { data: string }, { resource: { blob: string; uri: string; mimeType: string } }];
  const header = (data: string) => { const bytes = Buffer.from(data, "base64"); return [bytes.subarray(1, 4).toString(), bytes.readUInt32BE(16), bytes.readUInt32BE(20), bytes.length]; };
  expect([header(first.data).slice(0, 3), header(second.data), Buffer.from(pdf.resource.blob, "base64").length, Buffer.from(pdf.resource.blob, "base64").subarray(0, 5).toString(), pdf.resource.uri]).toEqual([
    ["PNG", 3, 5], ["PNG", 8001, 2, 4096], 1000, "%PDF-", "file:///report.pdf",
  ]);
  const digest = (encoded: string) => `sha256:${new Bun.CryptoHasher("sha256").update(Buffer.from(encoded, "base64")).digest("hex")}`;
  expect((await record("github")).filter((made) => made.script === "media").map((made) => made.media)).toEqual([
    [`image/png ${digest(first.data)}`, `image/png ${digest(second.data)}`, `application/pdf ${digest(pdf.resource.blob)}`],
  ]);
  expect(await call("github", "search")).toEqual({ content: [{ type: "text", text: "denied" }], isError: true });
  const sized = await call("github", "search");
  expect([measuredJsonBytes(sized as Record<string, unknown>), (sized.content as unknown as { text?: string }[])[0]?.text?.startsWith("pad:aaa")]).toEqual([262_144, true]);
  expect((await fake.state()).unmet).toEqual([]);
});

test("a held call waits for its release, and the arrival route reports it", async () => {
  await script("slack", { id: "held", tool: "post", held: true, answer: { kind: "result", result: { content: [{ type: "text", text: "posted" }] } } });
  const running = call("slack", "post");
  const arrived = await control("/slack/results/held/arrival?reached=arrived&within_ms=5000");
  expect([arrived.status, ((await arrived.json()) as McpRecord).method]).toEqual([200, "tools/call"]);
  expect((await control("/slack/results/held/arrival?reached=finished&within_ms=0")).status).toBe(408);
  await send("POST", "/slack/results/held/release");
  expect(await running).toEqual({ content: [{ type: "text", text: "posted" }] });
  const finished = await control("/slack/results/held/arrival?reached=finished&within_ms=5000");
  expect([finished.status, ((await finished.json()) as McpRecord).answered]).toEqual([200, true]);
});

test("a call closed without an answer was sent, a call never answered times out, and a refused server was never reached", async () => {
  await script("github", { id: "closed", tool: "search", answer: { kind: "close" } });
  const closed: McpCallProgress = { sent: false };
  await expect(call("github", "search", { progress: closed })).rejects.toMatchObject({ code: "mcp_connection_failed", message: "The MCP connection closed before the tool answered." });
  expect(closed).toEqual({ sent: true });

  await script("github", { id: "silent", tool: "search", held: true, answer: { kind: "result", result: { content: [] } } });
  const silent: McpCallProgress = { sent: false };
  await expect(call("github", "search", { progress: silent, timeoutMs: 300 })).rejects.toMatchObject({ code: "mcp_timeout" });
  expect(silent).toEqual({ sent: true });
  expect((await control("/github/results/silent/arrival?reached=disconnected&within_ms=5000")).status).toBe(200);

  await send("POST", "/slack/refuse");
  const refused: McpCallProgress = { sent: false };
  await expect(call("slack", "post", { progress: refused })).rejects.toMatchObject({ code: "mcp_connection_failed", message: "The MCP server could not be reached." });
  expect(refused).toEqual({ sent: false });
  expect(await send("POST", "/slack/accept")).toEqual({ address: addresses[McpEndpoints.slack] });
  await script("slack", { id: "again", tool: "post", answer: { kind: "result", result: { content: [{ type: "text", text: "back" }] } } });
  expect(await call("slack", "post")).toEqual({ content: [{ type: "text", text: "back" }] });
});

test("a call and a list answered with an HTTP status alone are recorded with it, and the list answers again once its failures are taken", async () => {
  await script("github", { id: "broken", tool: "search", answer: { kind: "status", status: 500 } });
  const broken: McpCallProgress = { sent: false };
  await expect(call("github", "search", { progress: broken })).rejects.toMatchObject({ code: 500 });
  expect(broken).toEqual({ sent: true });
  expect((await record("github")).filter((made) => made.method === "tools/call").map((made) => [made.script, made.answered, made.http_status])).toEqual([["broken", true, 500]]);

  await send("POST", "/slack/lists/fail", { status: 500, times: 1 });
  const unlisted: McpCallProgress = { sent: false };
  await expect(call("slack", "post", { progress: unlisted })).rejects.toMatchObject({ code: "mcp_connection_failed", message: "The MCP server's tool list could not be read." });
  expect(unlisted).toEqual({ sent: false });
  expect((await record("slack")).filter((made) => made.method === "tools/list" || made.method === "tools/call").map((made) => [made.method, made.http_status])).toEqual([["tools/list", 500]]);
  await script("slack", { id: "again", tool: "post", answer: { kind: "result", result: { content: [{ type: "text", text: "listed" }] } } });
  expect(await call("slack", "post")).toEqual({ content: [{ type: "text", text: "listed" }] });
  expect((await control("/github/lists/fail", { method: "POST", body: JSON.stringify({ status: 200, times: 1 }) })).status).toBe(400);
  await send("POST", "/github/lists/fail", { status: 503, times: 2 });
  expect((await fake.state()).unmet).toEqual(["mcp github a tools/list to answer with 503", "mcp github a tools/list to answer with 503"]);
});

test("a tool added without a notification stays unseen until list_changed, which the client re-lists on", async () => {
  expect((await client.listTools(identity("github"))).tools.map((entry) => entry.name)).toEqual(["search"]);
  expect(await send("GET", "/github/streams?at_least=1&within_ms=5000")).toEqual({ open: 1 });
  await send("PUT", "/github/tools", { tools: [tool("search"), tool("added")] });
  expect((await client.listTools(identity("github"))).tools.map((entry) => entry.name)).toEqual(["search"]);

  expect(await send("POST", "/github/list-changed")).toEqual({ streams: 1 });
  const lists = async () => (await record("github")).filter((request) => request.method === "tools/list").length;
  const deadline = Date.now() + 5_000;
  while (await lists() < 2 && Date.now() < deadline) await Bun.sleep(5);
  expect(await lists()).toBe(2);
  expect((await client.listTools(identity("github"))).tools.map((entry) => entry.name)).toEqual(["search", "added"]);
});

test("a list set with a page size comes back over pages, and a held page answers once released as it was when asked, telling first that the list changed when asked to", async () => {
  const hinted = (name: string, readOnlyHint: boolean) => ({ ...tool(name), annotations: { readOnlyHint } });
  await send("PUT", "/github/tools", { tools: [hinted("search", false), tool("gone")], page_size: 1 });
  await send("POST", "/github/lists/hold", { cursor: "1", tell_changed: true });
  const listing = client.listTools(identity("github"));
  const lists = async () => (await record("github")).filter((request) => request.method === "tools/list").map((request) => `${(request.params as { cursor?: string } | undefined)?.cursor ?? ""} ${request.answered}`);
  const deadline = Date.now() + 5_000;
  while (!(await lists()).includes("1 false") && Date.now() < deadline) await Bun.sleep(5);
  expect(await lists()).toEqual([" true", "1 false"]);
  await send("PUT", "/github/tools", { tools: [hinted("search", true)], page_size: 1 });
  expect(await send("POST", "/github/lists/release")).toEqual({ released: 1 });
  expect((await listing).tools.map((entry) => [entry.name, entry.readOnlyHint])).toEqual([["search", true]]);
  expect(await lists()).toEqual([" true", "1 true", " true"]);
  await expect(call("github", "gone")).rejects.toThrow("tool not available");
  expect((await record("github")).filter((request) => request.method === "tools/call")).toEqual([]);
});

test("a call with no result scripted for it is a violation, and a result never called is unmet", async () => {
  await script("slack", { id: "unused", tool: "other", answer: { kind: "result", result: { content: [] } } });
  await client.listTools(identity("slack"));
  await expect(call("slack", "post")).rejects.toBeDefined();
  const sequence = (await record("slack")).find((request) => request.method === "tools/call")?.sequence;
  const state = await fake.state();
  expect([state.violations, state.unmet]).toEqual([[`the fake MCP server slack received call ${sequence} of the tool "post" with no result left for it`], ["mcp slack unused"]]);
});

test("a result for every call answers each call no other result is left for, held until that call is released, and is never unmet", async () => {
  await send("PUT", "/github/tools", { tools: [tool("search")] });
  await script("github", { id: "first", tool: "search", answer: { kind: "result", result: { content: [{ type: "text", text: "the first" }] } } });
  await script("github", { id: "each", tool: "search", every: true, held: true, answer: { kind: "result", result: { content: [{ type: "text", text: "another" }] } } });
  expect((await call("github", "search")).content).toEqual([{ type: "text", text: "the first" }]);
  const second = call("github", "search");
  const third = call("github", "search");
  let waiting: McpRecord[] = [];
  for (let tries = 0; tries < 200 && waiting.length < 2; tries += 1) {
    await Bun.sleep(10);
    waiting = (await record("github")).filter((made) => made.method === "tools/call" && !made.answered);
  }
  expect(waiting.map((made) => made.script)).toEqual(["each", "each"]);
  await send("POST", `/github/calls/${waiting[1]!.sequence}/release`);
  expect((await third).content).toEqual([{ type: "text", text: "another" }]);
  expect((await record("github")).filter((made) => made.method === "tools/call").map((made) => made.answered)).toEqual([true, false, true]);
  await send("POST", `/github/calls/${waiting[0]!.sequence}/release`);
  expect((await second).content).toEqual([{ type: "text", text: "another" }]);
  expect((await control("/github/calls/999/release", { method: "POST" })).status).toBe(404);
  const state = await fake.state();
  expect(state.unmet).toEqual([]);
  expect(state.violations).toEqual([]);
});

test("a result that cannot be made is refused", async () => {
  const refused = async (value: unknown) => { const answer = await control("/github/results", { method: "POST", body: JSON.stringify(value) }); return [answer.status, ((await answer.json()) as { error: string }).error]; };
  expect(await refused({ id: "small", tool: "search", answer: { kind: "result", result: { content: [{ type: "image", mimeType: "image/png", generate: { width: 1, height: 1, bytes: 10 } }] } } })).toEqual([400, "a 1x1 PNG is at least 67 bytes, and a padded one at least 79; 10 cannot be made"]);
  expect(await refused({ id: "json", tool: "search", answer: { kind: "result", result: { content: [{ type: "text", text: "long" }] }, json_bytes: 5 } })).toEqual([400, "the result is already 43 bytes of JSON, more than json_bytes 5"]);
  expect(await refused({ id: "", tool: "search", answer: { kind: "close" } })).toEqual([400, "a result needs an ID no other result of its server has"]);
});
