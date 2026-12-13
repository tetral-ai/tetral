import { expect, test } from "bun:test";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import type { Tool } from "@modelcontextprotocol/sdk/types.js";
import { McpSDKClient, streamableHTTPTransportOptions } from "../../src/client.js";
import type { McpSDKClientOptions } from "../../src/client.js";
import type { McpCallProgress } from "../../src/service.js";
import { McpHTTPProtocolFixture, fixtureTools, until, loopback } from "../fixtures/mcp-http-protocol.js";
import { fixtureServerResolver } from "../fixtures/registered-server.js";

const identity = { workspaceId: "wksp_cache", sessionId: "sesn_cache", mcpServerName: "github" };
const call = { ...identity, sessionThreadId: "thrd_cache", input: { nonce: "cache-control" } };

function component(peer: McpHTTPProtocolFixture, options: Partial<McpSDKClientOptions> = {}): McpSDKClient {
  return new McpSDKClient({fetch:loopback,
    serverResolver: fixtureServerResolver,
    credentialResolver: { async resolve() { return { ok: true, mode: "bearer", token: "cache-token", tokenHash: "cache-token", vaultId: "v", credentialId: "c" }; }, async refresh() { throw new Error("Unexpected refresh"); } },
    createTransport: (input) => new StreamableHTTPClientTransport(peer.url, streamableHTTPTransportOptions(input)),
    ...options,
  });
}

async function withPeer(run: (peer: McpHTTPProtocolFixture, client: McpSDKClient) => Promise<void>, notifications = false, options: Partial<McpSDKClientOptions> = {}): Promise<void> {
  const peer = new McpHTTPProtocolFixture("github");
  peer.notificationsEnabled = notifications;
  const client = component(peer, options);
  try {
    await run(peer, client);
  } finally {
    await client.closeAll();
    await peer.close();
  }
}

const names = (listing: { readonly tools: readonly { readonly name: string }[] }) => listing.tools.map((tool) => tool.name);

test("answers a second listing from the cache and re-lists on refresh", async () => {
  await withPeer(async (peer, client) => {
    expect(names(await client.listTools(identity))).toEqual(["read_echo"]);
    peer.tools = fixtureTools("v2");
    expect(names(await client.listTools(identity))).toEqual(["read_echo"]);
    expect(peer.counts).toMatchObject({ initialize: 1, list: 1 });
    expect(names(await client.listTools({ ...identity, refresh: true }))).toEqual(["read_echo", "read_extra"]);
    expect(names(await client.listTools(identity))).toEqual(["read_echo", "read_extra"]);
    expect(peer.counts).toMatchObject({ initialize: 1, list: 2 });
  });
});

test("re-lists on list_changed and answers the replaced listing", async () => {
  await withPeer(async (peer, client) => {
    expect(names(await client.listTools(identity))).toEqual(["read_echo"]);
    await peer.waitForNotificationStream();
    peer.tools = fixtureTools("v2");
    await peer.notify();
    await until(() => peer.counts.list === 2);
    expect(names(await client.listTools(identity))).toEqual(["read_echo", "read_extra"]);
    expect(peer.counts).toMatchObject({ initialize: 1, list: 2, notifications: 1 });
  }, true);
});

test("re-lists once for a tool missing from the cache and calls it when the server now has it", async () => {
  await withPeer(async (peer, client) => {
    await client.listTools(identity);
    peer.tools = fixtureTools("v2");
    await expect(client.callTool({ ...call, toolName: "read_extra" })).resolves.toMatchObject({ structuredContent: { ok: true, source: "github-fixture", nonce: "cache-control" } });
    expect(peer.counts).toMatchObject({ initialize: 1, list: 2, call: 1 });
    expect(peer.requests.map((request) => request.method)).toEqual(["initialize", "tools/list", "tools/list", "tools/call"]);
  });
});

test("sends nothing for a tool still missing after one re-list and answers tool not available", async () => {
  await withPeer(async (peer, client) => {
    await client.listTools(identity);
    const progress: McpCallProgress = { sent: false };
    await expect(client.callTool({ ...call, toolName: "absent_tool" }, { progress })).rejects.toMatchObject({ code: "mcp_invalid_input", message: "tool not available" });
    expect(progress).toEqual({ sent: false });
    expect(peer.counts).toMatchObject({ initialize: 1, list: 2, call: 0 });
  });
});

test("keeps the server title, tool title, output schema and hints the server declares", async () => {
  await withPeer(async (peer, client) => {
    peer.serverTitle = "GitHub MCP";
    const [echo] = fixtureTools();
    peer.tools = [
      { ...echo!, title: "Echo", annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: false } },
      { name: "annotated_title", description: "Uses the annotation title.", inputSchema: { type: "object" }, annotations: { title: "From annotations" } },
    ] as Tool[];
    expect(await client.listTools(identity)).toEqual({
      serverTitle: "GitHub MCP",
      tools: [
        { name: "read_echo", title: "Echo", description: "Echo the supplied nonce.", inputSchema: echo!.inputSchema, outputSchema: echo!.outputSchema, readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: false },
        { name: "annotated_title", title: "From annotations", description: "Uses the annotation title.", inputSchema: { type: "object" } },
      ],
    });
  });
});

test("keeps one cache entry for each resolved agent", async () => {
  await withPeer(async (peer, client) => {
    await client.listTools(identity);
    await client.listTools({ ...identity, agentName: "reviewer" });
    await client.listTools({ ...identity, agentName: "reviewer" });
    await client.listTools(identity);
    expect(peer.counts).toMatchObject({ initialize: 2, list: 2 });
    expect(client.connectionCount()).toBe(2);
    await expect(client.listTools({ ...identity, agentName: "stranger" })).rejects.toMatchObject({ name: "McpAgentNotListedError" });
    expect(peer.counts).toMatchObject({ initialize: 2, list: 2 });
  });
});

test("reports a call whose connection closes after the server accepted it as sent", async () => {
  await withPeer(async (peer, client) => {
    await client.listTools(identity);
    peer.closeCallAfterAccept = true;
    const progress: McpCallProgress = { sent: false };
    await expect(client.callTool({ ...call, toolName: "read_echo" }, { progress })).rejects.toMatchObject({ code: "mcp_connection_failed", message: "The MCP connection closed before the tool answered." });
    expect(progress).toEqual({ sent: true });
    expect(peer.counts.call).toBe(1);
  });
});

test("reports a call to a server that refuses connections as not sent", async () => {
  const peer = new McpHTTPProtocolFixture("github");
  const url = peer.url;
  await peer.close();
  const client = component(peer, { createTransport: (input) => new StreamableHTTPClientTransport(url, streamableHTTPTransportOptions(input)) });
  try {
    const progress: McpCallProgress = { sent: false };
    await expect(client.callTool({ ...call, toolName: "read_echo" }, { progress })).rejects.toMatchObject({ code: "mcp_connection_failed", message: "The MCP server could not be reached." });
    expect(progress).toEqual({ sent: false });
  } finally {
    await client.closeAll();
  }
});

test("reports the step an overall timeout interrupted", async () => {
  await withPeer(async (peer, client) => {
    const heldList = peer.hold("tools/list");
    const listing: McpCallProgress = { sent: false };
    const beforeSend = client.callTool({ ...call, toolName: "read_echo" }, { progress: listing, timeoutMs: 300 });
    await heldList.entered;
    await expect(beforeSend).rejects.toMatchObject({ code: "mcp_timeout" });
    expect(listing).toEqual({ sent: false });
    heldList.release();

    await client.listTools(identity);
    const heldCall = peer.hold("tools/call");
    const calling: McpCallProgress = { sent: false };
    const afterSend = client.callTool({ ...call, toolName: "read_echo" }, { progress: calling, timeoutMs: 300 });
    await heldCall.entered;
    await expect(afterSend).rejects.toMatchObject({ code: "mcp_timeout" });
    expect(calling).toEqual({ sent: true });
    heldCall.release();
  });
});
