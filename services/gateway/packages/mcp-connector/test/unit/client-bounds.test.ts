import { expect, test } from "bun:test";
import { MCP_CALLS_FULL_MESSAGE, MCP_CONNECTIONS_FULL_MESSAGE, McpSDKClient } from "../../src/client.js";
import type { SDKClientLike } from "../../src/client.js";
import type { McpCredentialResolver } from "../../src/credential.js";
import type { McpCallProgress } from "../../src/service.js";
import { fixtureServerResolver } from "../fixtures/registered-server.js";

class HeldSDKClient implements SDKClientLike {
  onerror: ((error: Error) => void) | undefined;
  connects = 0;
  calls = 0;
  closes = 0;
  held: Promise<void> | undefined;

  async connect() {
    this.connects += 1;
  }

  async listTools() {
    return { tools: [{ name: "create_issue", description: "Create an issue.", inputSchema: { type: "object" as const } }] };
  }

  async callTool() {
    this.calls += 1;
    if (this.held !== undefined) await this.held;
    return { content: [{ type: "text" as const, text: "ok" }] };
  }

  async close() {
    this.closes += 1;
  }
}

const oneToken: McpCredentialResolver = {
  async resolve() {
    return { ok: true as const, mode: "bearer" as const, token: "token-a", tokenHash: "token-a", vaultId: "vlt_1", credentialId: "cred_1" };
  },
  async refresh() {
    return { ok: true as const, mode: "bearer" as const, token: "token-a", tokenHash: "token-a", vaultId: "vlt_1", credentialId: "cred_1" };
  },
};

function held(): { readonly promise: Promise<void>; release(): void } {
  let release!: () => void;
  const promise = new Promise<void>((resolve) => { release = resolve; });
  return { promise, release };
}

async function until(reached: () => boolean): Promise<void> {
  for (let turn = 0; turn < 10_000; turn += 1) {
    if (reached()) return;
    await Promise.resolve();
  }
  throw new Error("the condition was not reached");
}

function bounded(limits: { readonly maxCalls?: number; readonly maxConnections?: number }) {
  const sdks = new Map<string, HeldSDKClient>();
  const timers: ReturnType<typeof setTimeout>[] = [];
  const client = new McpSDKClient({
    ...limits, serverResolver: fixtureServerResolver, credentialResolver: oneToken, createTransport: (input) => input,
    createClient: (identity) => {
      const sdk = new HeldSDKClient();
      sdks.set(identity.sessionId, sdk);
      return sdk;
    },
    setTimer: () => { const timer = setTimeout(() => undefined, 0); timers.push(timer); return timer; },
    clearTimer: () => undefined,
  });
  const call = (sessionId: string, progress: McpCallProgress = { sent: false }) =>
    client.callTool({ workspaceId: "wksp_1", sessionId, mcpServerName: "github", sessionThreadId: "thrd_1", toolName: "create_issue", input: {} }, { progress });
  return { client, sdks, call };
}

test("at its limit of running tool calls the client refuses one more without sending it, still lists tools, and takes a call again when one ends", async () => {
  const { client, sdks, call } = bounded({ maxCalls: 2 });
  await call("sesn_1");
  const sdk = sdks.get("sesn_1")!;
  const gate = held();
  sdk.held = gate.promise;
  const running = [call("sesn_1"), call("sesn_1")];
  await until(() => sdk.calls === 3);
  expect(client.callCount()).toBe(2);

  const progress: McpCallProgress = { sent: false };
  await expect(call("sesn_1", progress)).rejects.toMatchObject({ code: "mcp_connection_failed", message: MCP_CALLS_FULL_MESSAGE, retryStatus: "retrying" });
  await expect(call("sesn_2", progress)).rejects.toMatchObject({ message: MCP_CALLS_FULL_MESSAGE });
  expect(progress.sent).toBe(false);
  expect(sdk.calls).toBe(3);
  expect(sdks.has("sesn_2")).toBe(false);
  expect(client.callCount()).toBe(2);
  expect((await client.listTools({ workspaceId: "wksp_1", sessionId: "sesn_1", mcpServerName: "github" })).tools.map((tool) => tool.name)).toEqual(["create_issue"]);

  gate.release();
  await Promise.all(running);
  expect(client.callCount()).toBe(0);
  sdk.held = undefined;
  await call("sesn_2");
  expect(sdks.get("sesn_2")!.calls).toBe(1);
  await client.closeAll();
});

test("at its limit of connections the client closes the one unused longest for a new one and refuses when every one is in use", async () => {
  const { client, sdks, call } = bounded({ maxConnections: 2 });
  await call("sesn_1");
  await call("sesn_2");
  await call("sesn_1");
  expect(client.connectionCount()).toBe(2);

  await call("sesn_3");
  expect(client.connectionCount()).toBe(2);
  expect([sdks.get("sesn_1")!.closes, sdks.get("sesn_2")!.closes, sdks.get("sesn_3")!.closes]).toEqual([0, 1, 0]);

  const gate = held();
  sdks.get("sesn_1")!.held = gate.promise;
  sdks.get("sesn_3")!.held = gate.promise;
  const running = [call("sesn_1"), call("sesn_3")];
  await until(() => sdks.get("sesn_1")!.calls === 3 && sdks.get("sesn_3")!.calls === 2);
  const progress: McpCallProgress = { sent: false };
  await expect(call("sesn_4", progress)).rejects.toMatchObject({ code: "mcp_connection_failed", message: MCP_CONNECTIONS_FULL_MESSAGE, retryStatus: "retrying" });
  expect(progress.sent).toBe(false);
  expect(sdks.has("sesn_4")).toBe(false);
  expect(client.connectionCount()).toBe(2);
  expect([sdks.get("sesn_1")!.closes, sdks.get("sesn_3")!.closes]).toEqual([0, 0]);

  gate.release();
  await Promise.all(running);
  await call("sesn_4");
  expect(sdks.get("sesn_4")!.calls).toBe(1);
  expect(client.connectionCount()).toBe(2);
  expect(sdks.get("sesn_1")!.closes + sdks.get("sesn_3")!.closes).toBe(1);
  expect(sdks.get("sesn_1")!.closes).toBe(1);
  await client.closeAll();
});
