import { fixtureServerResolver } from "../fixtures/registered-server.js";
import { expect, test } from "bun:test";
import { randomBytes } from "node:crypto";
import { McpSDKClient } from "../../src/client.js";
import type { Transport } from "@modelcontextprotocol/sdk/shared/transport.js";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { SQLMcpCredentialResolver } from "../../src/credential.js";
import { MCP_OAUTH_RESPONSE_MAX_BYTES } from "../../src/credential-update-path.js";
import { createMcpFetch, sendPinned } from "../../src/http-fetch.js";
import type { McpCredentialSQL } from "../../src/credential.js";
import type { McpOAuthRefreshCompletedEvent } from "../../src/credential-update-path.js";
import { recordMcpOAuthRefreshCompleted } from "../../src/logger.js";
import { McpConnectorMetricsRegistry } from "../../src/metrics.js";

const databaseURL = process.env.TETRAL_TEST_DATABASE_URL;

test("concurrent SDK calls share one durable OAuth rotation and terminal failure preserves it", async () => {
  const store = await refreshStore("https://github.example.invalid/oauth/token");
  const { admin, app, keyHex, now, initialAuth, initialEncrypted, publicAuth } = store;
  let issuerRequests = 0;
  let issuerFailure = false;
  const events: McpOAuthRefreshCompletedEvent[] = [];
  const metrics = new McpConnectorMetricsRegistry();
  const fetchFn = async (_input: Parameters<typeof fetch>[0], init?: Parameters<typeof fetch>[1]): ReturnType<typeof fetch> => {
    issuerRequests += 1;
    expect(new Headers(init?.headers).get("accept")).toBe("application/json");
    if (issuerFailure) return new Response(JSON.stringify({ error: "RAW_ISSUER_ERROR_CANARY" }), { status: 503 });
    return Response.json({ access_token: "ACCESS_TOKEN_CANARY_ROTATED", refresh_token: "REFRESH_TOKEN_CANARY_ROTATED", expires_in: 3600 });
  };
  try {
    const resolver = new SQLMcpCredentialResolver(
      app as unknown as McpCredentialSQL, keyHex, () => now, fetchFn, undefined, undefined,
      (event) => {
        events.push(event);
        recordMcpOAuthRefreshCompleted(undefined, (outcome) => metrics.recordRefreshAttempt(outcome), event);
      },
    );
    const transportTokens: string[] = [];
    const client = mcpClient(resolver, (token) => transportTokens.push(token));
    const results = await Promise.all([call(client, "thrd_a"), call(client, "thrd_b")]);
    expect(issuerRequests).toBe(1);
    expect(results.every((result) => result.content?.[0]?.type === "text")).toBe(true);
    expect(results.filter((result) => result.refreshTriggered === true)).toHaveLength(1);
    expect(transportTokens).toEqual(["ACCESS_TOKEN_CANARY_ROTATED"]);
    expect(client.connectionCount()).toBe(1);
    expect(events.map((event) => event.outcome).sort()).toEqual(["concurrent_winner_reused", "refreshed"]);
    expect(events.find((event) => event.outcome === "refreshed")).toMatchObject({
      durableWrite: "committed", refreshAttemptMetric: "success", httpStatusClass: "2xx",
    });
    expect(JSON.stringify(events)).not.toContain("TOKEN_CANARY");
    expect(metrics.render()).toContain('mcpconnector_refresh_attempts_total{outcome="success"} 1');
    expect(metrics.render()).toContain('mcpconnector_refresh_attempts_total{outcome="failed"} 0');
    const rotatedRows = await admin<{ auth_public_json: string; encrypted_auth: Uint8Array; expires_at: string }[]>`
      SELECT auth_public_json, encrypted_auth, expires_at FROM credentials WHERE id = 'cred_refresh'`;
    const rotated = JSON.parse(new TextDecoder().decode(
      await decryptAES256GCM(rotatedRows[0]!.encrypted_auth, keyHex),
    )) as { readonly access_token?: string; readonly expires_at?: string; readonly refresh?: { readonly refresh_token?: string } };
    expect(rotated).toMatchObject({
      access_token: "ACCESS_TOKEN_CANARY_ROTATED",
      expires_at: "2026-08-10T13:00:00.000Z",
      refresh: { refresh_token: "REFRESH_TOKEN_CANARY_ROTATED" },
    });
    expect(rotatedRows[0]!.expires_at).toBe("2026-08-10T13:00:00.000Z");
    expect(rotatedRows[0]!.auth_public_json).not.toContain("ACCESS_TOKEN_CANARY_ROTATED");
    expect(rotatedRows[0]!.auth_public_json).not.toContain("REFRESH_TOKEN_CANARY_ROTATED");
    await client.closeAll();

    await admin`UPDATE credentials SET auth_public_json = ${publicAuth}, encrypted_auth = ${initialEncrypted},
      expires_at = ${initialAuth.expires_at} WHERE workspace_id = 'wksp_refresh' AND id = 'cred_refresh'`;
    issuerFailure = true;
    issuerRequests = 0;
    events.length = 0;
    const failingClient = mcpClient(resolver, () => undefined);
    await expect(call(failingClient, "thrd_failure")).rejects.toThrow("credential refresh is temporarily unavailable");
    expect(issuerRequests).toBe(1);
    expect(events).toEqual([expect.objectContaining({ outcome: "failed", failureKind: "http_status",
      httpStatusClass: "5xx", durableWrite: "not_attempted", refreshAttemptMetric: "failed" })]);
    expect(JSON.stringify(events)).not.toContain("RAW_ISSUER_ERROR_CANARY");
    expect(metrics.render()).toContain('mcpconnector_refresh_attempts_total{outcome="failed"} 1');
    const rows = await admin<{ encrypted_auth: Uint8Array }[]>`SELECT encrypted_auth FROM credentials WHERE id = 'cred_refresh'`;
    expect(Buffer.from(rows[0]!.encrypted_auth).equals(Buffer.from(initialEncrypted))).toBe(true);
  } finally {
    await store.close();
  }
});

test("a refresh whose issuer redirects, answers more than the limit, answers what is not JSON, stalls or resolves inward leaves the credential as it was, and the next refresh rotates it", async () => {
  const certificate = readFileSync(join(import.meta.dir, "../fixtures/tls/cert.pem"), "utf8");
  let followed = 0;
  const elsewhere = Bun.serve({ hostname: "127.0.0.1", port: 0, fetch: () => { followed += 1; return Response.json({ access_token: "ACCESS_TOKEN_CANARY_FOLLOWED", refresh_token: "REFRESH_TOKEN_CANARY_FOLLOWED", expires_in: 3600 }); } });
  let answer: "redirect" | "above" | "above without a length" | "malformed" | "stalled" | "at the limit" = "redirect";
  let issuerRequests = 0;
  const stalled = new Set<ReadableStreamDefaultController<Uint8Array>>();
  const rotated = (bytes: number): string => {
    const body = { access_token: "ACCESS_TOKEN_CANARY_ROTATED", refresh_token: "REFRESH_TOKEN_CANARY_ROTATED", expires_in: 3600, padding: "" };
    return JSON.stringify({ ...body, padding: "a".repeat(bytes - JSON.stringify(body).length) });
  };
  const issuer = Bun.serve({
    hostname: "127.0.0.1", port: 0, idleTimeout: 0, tls: { cert: certificate, key: readFileSync(join(import.meta.dir, "../fixtures/tls/key.pem"), "utf8") },
    fetch: () => {
      issuerRequests += 1;
      const json = { "content-type": "application/json" };
      switch (answer) {
        case "redirect": return new Response(null, { status: 307, headers: { location: `http://127.0.0.1:${elsewhere.port}/oauth/token` } });
        case "above": return new Response(rotated(MCP_OAUTH_RESPONSE_MAX_BYTES + 1), { headers: json });
        case "above without a length": {
          const body = new TextEncoder().encode(rotated(MCP_OAUTH_RESPONSE_MAX_BYTES * 4));
          return new Response(new ReadableStream<Uint8Array>({ start(controller) { for (let sent = 0; sent < body.byteLength; sent += 8192) controller.enqueue(body.subarray(sent, sent + 8192)); controller.close(); } }), { headers: json });
        }
        case "malformed": return new Response('{"access_token":', { headers: json });
        case "stalled": return new Response(new ReadableStream<Uint8Array>({ start(controller) { stalled.add(controller); controller.enqueue(new TextEncoder().encode('{"access_token":"')); } }), { headers: json });
        case "at the limit": return new Response(rotated(MCP_OAUTH_RESPONSE_MAX_BYTES), { headers: json });
      }
    },
  });
  const store = await refreshStore(`https://issuer.example.test:${issuer.port}/oauth/token`);
  const { admin, app, keyHex, now, initialEncrypted } = store;
  try {
    const events: McpOAuthRefreshCompletedEvent[] = [];
    let resolvesTo = "93.184.216.34";
    const resolver = new SQLMcpCredentialResolver(
      app as unknown as McpCredentialSQL, keyHex, () => now,
      (input, init) => createMcpFetch({
        resolve: async () => [resolvesTo],
        send: (_address, url, sent) => sendPinned("127.0.0.1", url, { ...sent, tls: { ca: certificate } } as RequestInit),
      })(input instanceof Request ? input.url : input, init),
      undefined, 1500, (event) => events.push(event),
    );
    const refreshed = async (thread: string): Promise<string> => {
      const client = mcpClient(resolver, () => undefined);
      try {
        return await call(client, thread).then(() => "rotated", (error: unknown) => error instanceof Error ? error.message : String(error));
      } finally {
        await client.closeAll();
      }
    };
    const unchanged = async (): Promise<boolean> => {
      const rows = await admin<{ encrypted_auth: Uint8Array }[]>`SELECT encrypted_auth FROM credentials WHERE id = 'cred_refresh'`;
      return Buffer.from(rows[0]!.encrypted_auth).equals(Buffer.from(initialEncrypted));
    };
    const outcomes: unknown[] = [];
    for (answer of ["redirect", "above", "above without a length", "malformed", "stalled"] as const) {
      events.length = 0;
      const said = await refreshed(`thrd_${outcomes.length}`);
      outcomes.push([answer, said, events.map((event) => [event.outcome, event.failureKind, event.httpStatusClass]), await unchanged()]);
    }
    const unavailable = "MCP credential refresh is temporarily unavailable.";
    expect(outcomes).toEqual([
      ["redirect", unavailable, [["failed", "http_status", "3xx"]], true],
      ["above", unavailable, [["failed", "response_shape", "2xx"]], true],
      ["above without a length", unavailable, [["failed", "response_shape", "2xx"]], true],
      ["malformed", unavailable, [["failed", "response_shape", "2xx"]], true],
      ["stalled", unavailable, [["failed", "timeout", "2xx"]], true],
    ]);
    expect([issuerRequests, followed]).toEqual([5, 0]);

    answer = "at the limit";
    resolvesTo = "10.0.0.5";
    events.length = 0;
    const inward = await refreshed("thrd_inward");
    expect([inward, events.map((event) => [event.outcome, event.failureKind, event.httpStatusClass]), await unchanged(), issuerRequests]).toEqual([
      unavailable, [["failed", "configuration", undefined]], true, 5,
    ]);

    resolvesTo = "93.184.216.34";
    events.length = 0;
    expect([await refreshed("thrd_recovered"), events.map((event) => event.outcome), await unchanged(), issuerRequests]).toEqual(["rotated", ["refreshed"], false, 6]);
    expect(JSON.stringify(outcomes)).not.toContain("TOKEN_CANARY");
  } finally {
    for (const controller of stalled) { try { controller.close(); } catch { } }
    await store.close();
    await issuer.stop(true);
    await elsewhere.stop(true);
  }
});

async function refreshStore(tokenEndpoint: string) {
  if (databaseURL === undefined) {
    throw new Error("TETRAL_TEST_DATABASE_URL is required for the durable OAuth refresh proofs");
  }
  const suffix = randomBytes(6).toString("hex");
  const role = `mcp_refresh_${suffix}`;
  const schema = `mcp_refresh_${suffix}`;
  const password = `pw_${suffix}`;
  const admin = new Bun.SQL({ url: databaseURL, max: 1 });
  const keyHex = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
  const now = new Date("2026-08-10T12:00:00.000Z");
  const initialAuth = {
    type: "mcp_oauth", mcp_server_url: "https://api.githubcopilot.com/mcp/",
    access_token: "ACCESS_TOKEN_CANARY_OLD", expires_at: "2026-08-10T11:59:00.000Z",
    refresh: { refresh_token: "REFRESH_TOKEN_CANARY_OLD", client_id: "github-client",
      token_endpoint: tokenEndpoint, token_endpoint_auth: { type: "none" } },
  };
  const initialEncrypted = await encryptAES256GCM(new TextEncoder().encode(JSON.stringify(initialAuth)), keyHex);
  const publicAuth = JSON.stringify({ type: "mcp_oauth", mcp_server_url: initialAuth.mcp_server_url,
    expires_at: initialAuth.expires_at, refresh: { client_id: initialAuth.refresh.client_id,
      token_endpoint: initialAuth.refresh.token_endpoint, token_endpoint_auth: { type: "none" } } });
  let app: Bun.SQL | undefined;
  const close = async (): Promise<void> => {
    if (app !== undefined) await app.close();
    await admin.unsafe("SET search_path TO public");
    await admin.unsafe(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    await admin.unsafe(`DROP ROLE IF EXISTS ${role}`);
    await admin.close();
  };
  try {
    await admin.unsafe(`CREATE ROLE ${role} LOGIN PASSWORD '${password}'`);
    await admin.unsafe(`CREATE SCHEMA ${schema} AUTHORIZATION ${role}`);
    await admin.unsafe(`ALTER ROLE ${role} SET search_path TO ${schema}`);
    await admin.unsafe(`SET search_path TO ${schema}`);
    await admin.unsafe(`CREATE TABLE sessions (workspace_id text NOT NULL, id text NOT NULL, vault_ids_json text NOT NULL)`);
    await admin.unsafe(`CREATE TABLE credentials (
      workspace_id text NOT NULL, id text NOT NULL, vault_id text NOT NULL,
      auth_public_json text NOT NULL, encrypted_auth bytea, archived_at text, revoked_at text,
      auth_type text NOT NULL, mcp_server_url text NOT NULL, expires_at text, updated_at text
    )`);
    await admin.unsafe(`ALTER TABLE sessions OWNER TO ${role}`);
    await admin.unsafe(`ALTER TABLE credentials OWNER TO ${role}`);
    await admin`INSERT INTO sessions VALUES ('wksp_refresh', 'sesn_refresh', '["vlt_refresh"]')`;
    await admin`INSERT INTO credentials VALUES (
      'wksp_refresh', 'cred_refresh', 'vlt_refresh', ${publicAuth}, ${initialEncrypted}, NULL, NULL,
      'mcp_oauth', ${initialAuth.mcp_server_url}, ${initialAuth.expires_at}, ${now.toISOString()}
    )`;
    for (const table of ["sessions", "credentials"]) {
      await admin.unsafe(`ALTER TABLE ${table} ENABLE ROW LEVEL SECURITY`);
      await admin.unsafe(`ALTER TABLE ${table} FORCE ROW LEVEL SECURITY`);
      await admin.unsafe(`CREATE POLICY workspace_scope ON ${table}
        USING (workspace_id = current_setting('tetral.workspace_id', true))
        WITH CHECK (workspace_id = current_setting('tetral.workspace_id', true))`);
    }
    const appURL = new URL(databaseURL);
    appURL.username = role;
    appURL.password = password;
    app = new Bun.SQL({ url: appURL.toString(), max: 4 });
    return { admin, app, keyHex, now, initialAuth, initialEncrypted, publicAuth, close };
  } catch (error) {
    await close();
    throw error;
  }
}

function mcpClient(resolver: SQLMcpCredentialResolver, observeToken: (token: string) => void): McpSDKClient {
  return new McpSDKClient({serverResolver: fixtureServerResolver,
    credentialResolver: resolver,
    createTransport: ({ token }) => {
      observeToken(token ?? "");
      return new SuccessfulSDKTransport();
    },
  });
}

async function call(client: McpSDKClient, sessionThreadId: string) {
  return await client.callTool({ workspaceId: "wksp_refresh", sessionId: "sesn_refresh", sessionThreadId,
    mcpServerName: "github", toolName: "search", input: { query: "tetral" } });
}

class SuccessfulSDKTransport implements Transport {
  onclose?: () => void;
  onerror?: (error: Error) => void;
  onmessage: NonNullable<Transport["onmessage"]> = () => undefined;

  async start(): Promise<void> {}

  async send(message: Parameters<Transport["send"]>[0]): Promise<void> {
    if (!("id" in message) || !("method" in message)) return;
    let result: unknown;
    switch (message.method) {
      case "initialize":
        result = { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "oauth-proof", version: "1.0.0" } };
        break;
      case "tools/list":
        result = { tools: [{ name: "search", inputSchema: { type: "object" } }] };
        break;
      case "tools/call":
        result = { content: [{ type: "text", text: "ok" }] };
        break;
      default:
        throw new Error(`unexpected MCP request ${message.method}`);
    }
    queueMicrotask(() => this.onmessage?.({ jsonrpc: "2.0", id: message.id, result } as Parameters<NonNullable<Transport["onmessage"]>>[0]));
  }

  async close(): Promise<void> {
    this.onclose?.();
  }
}

async function encryptAES256GCM(plaintext: Uint8Array, keyHex: string): Promise<Uint8Array> {
  const key = await crypto.subtle.importKey("raw", arrayBuffer(Uint8Array.fromHex(keyHex)), { name: "AES-GCM" }, false, ["encrypt"]);
  const nonce = crypto.getRandomValues(new Uint8Array(12));
  const ciphertext = new Uint8Array(await crypto.subtle.encrypt({ name: "AES-GCM", iv: arrayBuffer(nonce), tagLength: 128 }, key, arrayBuffer(plaintext)));
  const encoded = new Uint8Array(nonce.length + ciphertext.length);
  encoded.set(nonce, 0);
  encoded.set(ciphertext, nonce.length);
  return encoded;
}

async function decryptAES256GCM(ciphertext: Uint8Array, keyHex: string): Promise<Uint8Array> {
  const key = await crypto.subtle.importKey("raw", arrayBuffer(Uint8Array.fromHex(keyHex)), { name: "AES-GCM" }, false, ["decrypt"]);
  const plaintext = await crypto.subtle.decrypt(
    { name: "AES-GCM", iv: arrayBuffer(ciphertext.slice(0, 12)), tagLength: 128 },
    key,
    arrayBuffer(ciphertext.slice(12)),
  );
  return new Uint8Array(plaintext);
}

function arrayBuffer(bytes: Uint8Array): ArrayBuffer {
  return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) as ArrayBuffer;
}
