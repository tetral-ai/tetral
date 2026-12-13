import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { createServer } from "node:net";
import type { AddressInfo, Socket } from "node:net";
import { join } from "node:path";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";

import { guardedFetch, McpResponseTooLargeError, McpSDKClient, MCP_RESPONSE_MAX_BYTES, streamableHTTPTransportOptions } from "../../src/client.js";
import { createMcpFetch, isPublicAddress, McpDestinationError, sendPinned } from "../../src/http-fetch.js";
import { readBoundedBody, ResponseTooLargeError } from "@tetral/gateway-protocol/src/bounded-body.js";
import { loopback, McpHTTPProtocolFixture } from "../fixtures/mcp-http-protocol.js";
import { fixtureServerResolver } from "../fixtures/registered-server.js";

const certificate = readFileSync(join(import.meta.dir, "../fixtures/tls/cert.pem"), "utf8");
const key = readFileSync(join(import.meta.dir, "../fixtures/tls/key.pem"), "utf8");
const publicAddress = "93.184.216.34";

function refusal(work: Promise<unknown>): Promise<unknown> {
  return work.then(() => "answered", (error: unknown) => error instanceof McpDestinationError ? error.refusal : error);
}

test("the rule on public addresses answers the vectors it shares with the API's validator", () => {
  const vectors = JSON.parse(readFileSync(join(import.meta.dir, "../../../../../../internal/vault/testdata/public-destinations.json"), "utf8")) as { address: string; public: boolean }[];
  expect(vectors.length).toBeGreaterThanOrEqual(50);
  expect(vectors.filter((vector) => isPublicAddress(vector.address) !== vector.public).map((vector) => vector.address)).toEqual([]);
});

test("a destination that is not a public https address is refused before anything is sent to it", async () => {
  let reached = 0;
  const plain = Bun.serve({ hostname: "127.0.0.1", port: 0, fetch: () => { reached += 1; return new Response("reached"); } });
  const secure = Bun.serve({ hostname: "127.0.0.1", port: 0, tls: { cert: certificate, key }, fetch: () => { reached += 1; return new Response("reached"); } });
  try {
    const production = createMcpFetch();
    expect(await Promise.all([
      refusal(production(`http://mcp.example.test:${plain.port}/mcp`)),
      refusal(production(`https://someone:secret@mcp.example.test:${secure.port}/mcp`)),
      refusal(production(`https://localhost:${secure.port}/mcp`)),
      refusal(production(`https://tenant.localhost:${secure.port}/mcp`)),
      refusal(production(`https://127.0.0.1:${secure.port}/mcp`)),
      refusal(production(`https://[::1]:${secure.port}/mcp`)),
      refusal(production(`https://[::ffff:127.0.0.1]:${secure.port}/mcp`)),
      refusal(production("https://169.254.169.254/latest/meta-data")),
      refusal(production("https://10.0.0.5/mcp")),
    ])).toEqual(["url", "url", "local_name", "local_name", "address", "address", "address", "address", "address"]);

    const sent: string[] = [];
    const resolved = (addresses: readonly string[] | Error) => createMcpFetch({
      resolve: async () => { if (addresses instanceof Error) throw addresses; return addresses; },
      send: (address, url, init) => { sent.push(address); return sendPinned("127.0.0.1", url, { ...init, tls: { ca: certificate } } as RequestInit); },
    });
    expect(await Promise.all([
      refusal(resolved([publicAddress, "10.0.0.5"])(`https://mcp.example.test:${secure.port}/mcp`)),
      refusal(resolved(["127.0.0.1"])(`https://mcp.example.test:${secure.port}/mcp`)),
      refusal(resolved(["::ffff:192.168.1.1"])(`https://mcp.example.test:${secure.port}/mcp`)),
      refusal(resolved([])(`https://mcp.example.test:${secure.port}/mcp`)),
      refusal(resolved(new Error("no such name"))(`https://mcp.example.test:${secure.port}/mcp`)),
    ])).toEqual(["address", "address", "address", "resolution", "resolution"]);
    expect([sent, reached]).toEqual([[], 0]);
  } finally {
    await plain.stop(true);
    await secure.stop(true);
  }
});

test("a public destination is reached at the address its name resolved to and under its own name, a redirect comes back unfollowed, and a name that later resolves inward is refused", async () => {
  let elsewhere = 0;
  const other = Bun.serve({ hostname: "127.0.0.1", port: 0, fetch: () => { elsewhere += 1; return new Response("followed"); } });
  const seen: string[] = [];
  const secure = Bun.serve({
    hostname: "127.0.0.1", port: 0, tls: { cert: certificate, key },
    fetch: (request) => {
      const path = new URL(request.url).pathname;
      seen.push(`${request.headers.get("host")} ${path}`);
      return path === "/moved" ? new Response(null, { status: 302, headers: { location: `http://127.0.0.1:${other.port}/` } }) : new Response("served");
    },
  });
  try {
    const answers: (readonly string[])[] = [[publicAddress], [publicAddress], [publicAddress], ["192.168.1.9"]];
    const asked: string[] = [];
    const pinned: string[] = [];
    const modes: unknown[] = [];
    const fetchPublic = createMcpFetch({
      resolve: async (host) => { asked.push(host); return answers.shift() ?? []; },
      send: (address, url, init) => { pinned.push(address); modes.push(init.redirect); return sendPinned("127.0.0.1", url, { ...init, tls: { ca: certificate } } as RequestInit); },
    });
    const served = await fetchPublic(`https://MCP.example.test:${secure.port}/mcp`);
    expect([served.status, await served.text()]).toEqual([200, "served"]);
    const moved = await fetchPublic(`https://issuer.example.test:${secure.port}/moved`, { method: "POST", body: "grant_type=refresh_token", redirect: "follow" });
    expect([moved.status, moved.headers.get("location"), elsewhere]).toEqual([302, `http://127.0.0.1:${other.port}/`, 0]);
    await expect(fetchPublic(`https://another.example.test:${secure.port}/mcp`)).rejects.toMatchObject({ code: "ERR_TLS_CERT_ALTNAME_INVALID" });
    expect(await refusal(fetchPublic(`https://mcp.example.test:${secure.port}/mcp`))).toBe("address");
    expect(asked).toEqual(["mcp.example.test", "issuer.example.test", "another.example.test", "mcp.example.test"]);
    expect(pinned).toEqual([publicAddress, publicAddress, publicAddress]);
    expect(modes).toEqual(["manual", "manual", "manual"]);
    expect(seen).toEqual([`mcp.example.test:${secure.port} /mcp`, `issuer.example.test:${secure.port} /moved`]);
  } finally {
    await other.stop(true);
    await secure.stop(true);
  }
});

test("a response body is read up to its limit whether or not it states a length, a stated length over the limit is refused before its body arrives, a stream of events is held to the limit one event at a time, and a body that stalls ends with its request", async () => {
  const limit = 4096;
  const stalled = new Set<ReadableStreamDefaultController<Uint8Array>>();
  const server = Bun.serve({
    hostname: "127.0.0.1", port: 0, idleTimeout: 0,
    fetch: (request) => {
      const url = new URL(request.url);
      const size = Number(url.searchParams.get("size") ?? "0");
      const filled = (bytes: number) => new Uint8Array(bytes).fill(97);
      if (url.pathname === "/sized") return new Response(filled(size), { headers: { "content-type": "application/json" } });
      if (url.pathname === "/unsized") {
        return new Response(new ReadableStream<Uint8Array>({ start(controller) { for (let sent = 0; sent < size; sent += 512) controller.enqueue(filled(Math.min(512, size - sent))); controller.close(); } }), { headers: { "content-type": "application/json" } });
      }
      if (url.pathname === "/events") {
        const count = Number(url.searchParams.get("count") ?? "1");
        const ending = url.searchParams.get("ending") ?? "\n\n";
        const event = new TextEncoder().encode(`data: ${"a".repeat(size - 6 - ending.length)}${ending}`);
        return new Response(new ReadableStream<Uint8Array>({ start(controller) { for (let sent = 0; sent < count; sent += 1) controller.enqueue(event); controller.close(); } }), { headers: { "content-type": "text/event-stream" } });
      }
      return new Response(new ReadableStream<Uint8Array>({ start(controller) { stalled.add(controller); controller.enqueue(filled(64)); } }), { headers: { "content-type": "application/json" } });
    },
  });
  const declarers = new Set<Socket>();
  const declaring = createServer((socket) => {
    declarers.add(socket);
    socket.on("error", () => undefined);
    socket.once("data", () => socket.write(`HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: ${limit + 1}\r\n\r\naaaa`));
  });
  await new Promise<void>((resolve) => declaring.listen(0, "127.0.0.1", resolve));
  const declared = `http://127.0.0.1:${(declaring.address() as AddressInfo).port}/`;
  try {
    expect(await guardedFetch(loopback, limit)(declared).then(() => "answered", (error: unknown) => error instanceof McpResponseTooLargeError ? `larger than ${error.limit}` : error)).toBe(`larger than ${limit}`);
    expect(await fetch(declared).then((response) => readBoundedBody(response, limit)).then(() => "read", (error: unknown) => error instanceof ResponseTooLargeError ? `larger than ${error.limit}` : error)).toBe(`larger than ${limit}`);
    const bounded = guardedFetch(loopback, limit);
    const read = (path: string, init?: RequestInit): Promise<number | string> => bounded(new URL(path, server.url), init).then((response) => response.arrayBuffer()).then(
      (body) => body.byteLength,
      (error: unknown) => error instanceof McpResponseTooLargeError ? `larger than ${error.limit}` : error instanceof Error ? error.name : String(error),
    );
    expect(await Promise.all([
      read(`/sized?size=${limit - 1}`), read(`/sized?size=${limit}`), read(`/sized?size=${limit + 1}`),
      read(`/unsized?size=${limit - 1}`), read(`/unsized?size=${limit}`), read(`/unsized?size=${limit + 1}`), read(`/unsized?size=${limit * 40}`),
    ])).toEqual([limit - 1, limit, `larger than ${limit}`, limit - 1, limit, `larger than ${limit}`, `larger than ${limit}`]);
    expect(await Promise.all([
      read(`/events?size=${limit}&count=64`),
      read(`/events?size=${limit}&count=64&ending=${encodeURIComponent("\r\n\r\n")}`),
      read(`/events?size=${limit + 1}&count=1`),
      read(`/events?size=${limit * 3}&count=2`),
    ])).toEqual([limit * 64, limit * 64, `larger than ${limit}`, `larger than ${limit}`]);
    const ending = new AbortController();
    const held = read("/stalled", { signal: ending.signal });
    while (stalled.size === 0) await new Promise((resolve) => setImmediate(resolve));
    ending.abort();
    expect(await held).toBe("AbortError");
    expect(await read(`/sized?size=${limit}`)).toBe(limit);
  } finally {
    for (const controller of stalled) { try { controller.close(); } catch { } }
    await server.stop(true);
    await new Promise<void>((resolve) => { declaring.close(() => resolve()); for (const socket of declarers) socket.destroy(); });
  }
});

test("a tool's answer larger than the response limit is reported as a result too large, and the next call on the same server is answered", async () => {
  const peer = new McpHTTPProtocolFixture("github");
  const client = new McpSDKClient({
    fetch: loopback,
    serverResolver: fixtureServerResolver,
    credentialResolver: { async resolve() { return { ok: true, mode: "bearer", token: "limit-token", tokenHash: "limit-token", vaultId: "v", credentialId: "c" }; }, async refresh() { throw new Error("no refresh is expected"); } },
    createTransport: (input) => new StreamableHTTPClientTransport(peer.url, streamableHTTPTransportOptions(input)),
  });
  const call = { workspaceId: "wksp_limit", sessionId: "sesn_limit", mcpServerName: "github", sessionThreadId: "thrd_limit", toolName: "read_echo", input: { nonce: "limit" } };
  try {
    peer.callResult = { content: [{ type: "text", text: "a".repeat(MCP_RESPONSE_MAX_BYTES) }] };
    await expect(client.callTool(call)).rejects.toMatchObject({ code: "mcp_result_too_large", message: `MCP tool result is too large: the server's response is larger than ${MCP_RESPONSE_MAX_BYTES} bytes.` });
    peer.callResult = { content: [{ type: "text", text: "small" }] };
    await expect(client.callTool(call)).resolves.toMatchObject({ content: [{ type: "text", text: "small" }] });
  } finally {
    await client.closeAll();
    await peer.close();
  }
});
