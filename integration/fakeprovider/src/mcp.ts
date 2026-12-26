import { createHash } from "node:crypto";
import { deflateSync } from "node:zlib";

import { AskedURLHeader } from "./asked-url.ts";

export type McpServerName = "github" | "slack" | "exa";

export const McpEndpoints: Readonly<Record<McpServerName, string>> = Object.freeze({
  github: "https://api.githubcopilot.com/mcp/",
  slack: "https://mcp.slack.com/mcp",
  exa: "https://mcp.exa.ai/mcp",
});

export const McpIssuers: Readonly<Record<Exclude<McpServerName, "exa">, string>> = Object.freeze({
  github: "https://github.com/login/oauth/access_token",
  slack: "https://slack.com/api/oauth.v2.access",
});

const RenewedFrom = "refresh-of-";

export type McpAnswer =
  | { readonly kind: "result"; readonly result: Record<string, unknown>; readonly json_bytes?: number }
  | { readonly kind: "error"; readonly code: number; readonly message: string }
  | { readonly kind: "status"; readonly status: number }
  | { readonly kind: "close" };

export interface McpScript {
  readonly id: string;
  readonly tool: string;
  readonly held?: boolean;
  readonly every?: boolean;
  readonly answer: McpAnswer;
}

export type McpReached = "arrived" | "disconnected" | "finished";

export interface McpRecord {
  readonly sequence: number;
  readonly at: number;
  readonly http_method: string;
  readonly method: string;
  readonly session: string;
  readonly protocol_version: string;
  readonly credential: string;
  readonly asked_url: string;
  readonly headers: Readonly<Record<string, string>>;
  readonly params: unknown;
  script: string;
  answered: boolean;
  disconnected: boolean;
  http_status: number;
  rpc_error: number;
  answered_version: string;
  media: string[];
}

interface ListFailure {
  readonly status?: number;
  readonly code?: number;
  readonly message?: string;
  readonly cursor?: string;
}

export interface FakeMcp {
  readonly addresses: () => Readonly<Record<string, string>>;
  readonly unmet: () => readonly string[];
  readonly control: (request: Request, path: readonly string[]) => Promise<Response>;
  readonly close: () => Promise<void>;
}

interface Scripted {
  readonly script: McpScript;
  readonly answer: McpAnswer;
  record: McpRecord | undefined;
  released: boolean;
  release: (() => void) | undefined;
}

interface Listener {
  readonly name: McpServerName;
  port: number;
  server: ReturnType<typeof Bun.serve> | undefined;
  tools: readonly unknown[];
  pageSize: number | undefined;
  title: string | undefined;
  sessions: number;
  readonly listHolds: Map<string, boolean>;
  readonly listFailures: ListFailure[];
  readonly handshakeVersions: string[];
  readonly heldLists: Set<() => void>;
  readonly streams: Set<ReadableStreamDefaultController<Uint8Array>>;
  readonly scripted: Scripted[];
  readonly records: McpRecord[];
  readonly waiting: Map<number, () => void>;
  readonly released: Set<number>;
}

const encoder = new TextEncoder();

export async function startFakeMcp(options: { readonly violation: (text: string) => void; readonly violations: () => readonly string[] }): Promise<FakeMcp> {
  let changed: (() => void)[] = [];
  const notify = (): void => {
    const waiting = changed;
    changed = [];
    for (const wake of waiting) wake();
  };
  const settled = (limitMs: number): Promise<void> => new Promise<void>((resolve) => {
    const timer = setTimeout(resolve, limitMs);
    changed.push(() => { clearTimeout(timer); resolve(); });
  });
  const listeners: Record<McpServerName, Listener> = {
    github: listener("github"),
    slack: listener("slack"),
    exa: listener("exa"),
  };

  const handle = async (at: Listener, request: Request): Promise<Response> => {
    const record = (method: string, params: unknown, session: string): McpRecord => {
      const made: McpRecord = {
        sequence: at.records.length + 1,
        at: Date.now(),
        http_method: request.method,
        method,
        session,
        protocol_version: request.headers.get("mcp-protocol-version") ?? "",
        credential: bearerOf(request.headers),
        asked_url: request.headers.get(AskedURLHeader) ?? "",
        headers: Object.fromEntries(request.headers),
        params,
        script: "",
        answered: false,
        disconnected: false,
        http_status: 200,
        rpc_error: 0,
        answered_version: "",
        media: [],
      };
      at.records.push(made);
      notify();
      return made;
    };
    if (request.method === "POST" && at.name !== "exa" && request.headers.get(AskedURLHeader) === McpIssuers[at.name]) {
      const form = new URLSearchParams(await request.text());
      const refresh = form.get("refresh_token") ?? "";
      const renewal = record("oauth/token", { grant_type: form.get("grant_type"), client_id: form.get("client_id"), refresh_token: refresh }, "");
      renewal.answered = true;
      notify();
      if (form.get("grant_type") !== "refresh_token" || !refresh.startsWith(RenewedFrom)) {
        renewal.http_status = 400;
        return Response.json({ error: "invalid_grant" }, { status: 400 });
      }
      return Response.json({ access_token: "token-of-" + refresh.slice(RenewedFrom.length), refresh_token: refresh, token_type: "Bearer", expires_in: 3600 });
    }
    const sessionHeader = request.headers.get("mcp-session-id") ?? "";
    if (request.method === "GET") {
      const opened = record("", undefined, sessionHeader);
      let controller!: ReadableStreamDefaultController<Uint8Array>;
      const stream = new ReadableStream<Uint8Array>({
        start: (value) => {
          controller = value;
          at.streams.add(value);
          value.enqueue(encoder.encode(": open\n\n"));
          request.signal.addEventListener("abort", () => {
            at.streams.delete(value);
            opened.disconnected = true;
            notify();
            try { value.close(); } catch { }
          }, { once: true });
          notify();
        },
        cancel: () => { at.streams.delete(controller); notify(); },
      });
      opened.answered = true;
      return new Response(stream, { headers: { "content-type": "text/event-stream", "cache-control": "no-cache", ...(sessionHeader === "" ? {} : { "mcp-session-id": sessionHeader }) } });
    }
    if (request.method === "DELETE") {
      record("", undefined, sessionHeader).answered = true;
      return new Response(null, { status: 200 });
    }
    if (request.method !== "POST") return new Response(null, { status: 405 });
    let message: { readonly id?: string | number; readonly method?: string; readonly params?: { readonly name?: unknown; readonly protocolVersion?: unknown } & Record<string, unknown> };
    try {
      message = await request.json() as typeof message;
    } catch {
      options.violation(`the fake MCP server ${at.name} received a POST whose body is not JSON`);
      return Response.json({ jsonrpc: "2.0", id: null, error: { code: -32700, message: "the body is not JSON" } }, { status: 400 });
    }
    const method = typeof message.method === "string" ? message.method : "";
    const session = method === "initialize" ? `${at.name}-session-${++at.sessions}` : sessionHeader;
    const arrived = record(method, message.params, session);
    const json = (body: unknown): Response => {
      arrived.answered = true;
      notify();
      return Response.json(body, { headers: { "mcp-session-id": session } });
    };
    if (message.id === undefined || method === "") {
      arrived.answered = true;
      notify();
      return new Response(null, { status: 202 });
    }
    const refused = (code: number, text: string): Response => {
      arrived.rpc_error = code;
      return json({ jsonrpc: "2.0", id: message.id, error: { code, message: text } });
    };
    if (method === "initialize") {
      const asked = message.params?.protocolVersion;
      arrived.answered_version = at.handshakeVersions.shift() ?? (typeof asked === "string" ? asked : "2025-06-18");
      return json({ jsonrpc: "2.0", id: message.id, result: {
        protocolVersion: arrived.answered_version,
        capabilities: { tools: { listChanged: true } },
        serverInfo: { name: `fake-${at.name}`, version: "1.0.0", ...(at.title === undefined ? {} : { title: at.title }) },
      } });
    }
    if (method === "ping") return json({ jsonrpc: "2.0", id: message.id, result: {} });
    const failed = (status: number): Response => {
      arrived.answered = true;
      arrived.http_status = status;
      notify();
      return new Response("the fake MCP server answers this request with its HTTP status alone", { status });
    };
    if (method === "tools/list") {
      const cursor = typeof message.params?.cursor === "string" ? message.params.cursor : "";
      const failing = at.listFailures.findIndex((failure) => failure.cursor === undefined || failure.cursor === cursor);
      if (failing >= 0) {
        const [failure] = at.listFailures.splice(failing, 1);
        return failure?.code === undefined ? failed(failure?.status ?? 500) : refused(failure.code, failure.message ?? "the fake MCP server refuses this page of its tool list");
      }
      const tellChanged = at.listHolds.get(cursor);
      const from = cursor === "" ? 0 : Number(cursor);
      const end = at.pageSize === undefined ? at.tools.length : from + at.pageSize;
      const page = { jsonrpc: "2.0", id: message.id, result: { tools: at.tools.slice(from, end), ...(end < at.tools.length ? { nextCursor: String(end) } : {}) } };
      if (tellChanged !== undefined) {
        at.listHolds.delete(cursor);
        await new Promise<void>((resolve) => {
          at.heldLists.add(resolve);
          request.signal.addEventListener("abort", () => { at.heldLists.delete(resolve); resolve(); }, { once: true });
        });
        if (request.signal.aborted) {
          arrived.disconnected = true;
          notify();
          return new Response(null, { status: 499 });
        }
      }
      if (tellChanged !== true) return json(page);
      arrived.answered = true;
      notify();
      const told = [{ jsonrpc: "2.0", method: "notifications/tools/list_changed" }, page].map((sent) => `event: message\ndata: ${JSON.stringify(sent)}\n\n`).join("");
      return new Response(told, { headers: { "content-type": "text/event-stream", "mcp-session-id": session } });
    }
    if (method !== "tools/call") return json({ jsonrpc: "2.0", id: message.id, error: { code: -32601, message: `the fake MCP server answers no ${method}` } });
    const tool = typeof message.params?.name === "string" ? message.params.name : "";
    const entry = at.scripted.find((candidate) => candidate.script.every !== true && candidate.record === undefined && candidate.script.tool === tool)
      ?? at.scripted.find((candidate) => candidate.script.every === true && candidate.script.tool === tool);
    if (entry === undefined) {
      options.violation(`the fake MCP server ${at.name} received call ${arrived.sequence} of the tool ${JSON.stringify(tool)} with no result left for it`);
      notify();
      return json({ jsonrpc: "2.0", id: message.id, error: { code: -32603, message: "the fake MCP server holds no result for this call" } });
    }
    const each = entry.script.every === true;
    entry.record = arrived;
    arrived.script = entry.script.id;
    request.signal.addEventListener("abort", () => {
      if (arrived.answered) return;
      arrived.disconnected = true;
      if (each) at.waiting.get(arrived.sequence)?.();
      else entry.release?.();
      notify();
    }, { once: true });
    notify();
    if (entry.script.held === true && each && !at.released.has(arrived.sequence)) {
      await new Promise<void>((resolve) => { at.waiting.set(arrived.sequence, resolve); });
      at.waiting.delete(arrived.sequence);
    } else if (entry.script.held === true && !each && !entry.released) {
      await new Promise<void>((resolve) => { entry.release = resolve; });
    }
    if (arrived.disconnected) return new Response(null, { status: 499 });
    const answer = entry.answer;
    if (answer.kind === "close") {
      arrived.answered = true;
      notify();
      return new Response(new ReadableStream({ start(controller) { queueMicrotask(() => controller.error(new Error("the fake MCP server closed the call without an answer"))); } }), { headers: { "content-type": "application/json", "mcp-session-id": session } });
    }
    if (answer.kind === "error") return refused(answer.code, answer.message);
    if (answer.kind === "status") return failed(answer.status);
    arrived.media = mediaOf(answer.result);
    return json({ jsonrpc: "2.0", id: message.id, result: answer.result });
  };

  const listen = (at: Listener): void => {
    at.server = Bun.serve({
      hostname: "127.0.0.1",
      port: at.port,
      idleTimeout: 0,
      fetch: (request) => handle(at, request),
      error(error) {
        options.violation(`the fake MCP server ${at.name} failed: ${String(error)}`);
        return Response.json({ error: "the fake MCP server failed" }, { status: 500 });
      },
    });
    at.port = at.server.port ?? 0;
  };
  const refuse = async (at: Listener): Promise<void> => {
    const server = at.server;
    if (server === undefined) return;
    at.server = undefined;
    for (const stream of at.streams) { try { stream.close(); } catch { } }
    at.streams.clear();
    await server.stop(true);
    notify();
  };
  listen(listeners.github);
  listen(listeners.slack);
  listen(listeners.exa);

  const control = async (request: Request, path: readonly string[]): Promise<Response> => {
    if (request.method === "GET" && path.length === 1 && path[0] === "addresses") return Response.json(addresses());
    const name = path[0];
    if (name !== "github" && name !== "slack" && name !== "exa") return Response.json({ error: "no such fake MCP server" }, { status: 404 });
    const at = listeners[name];
    const route = path.slice(1);
    if (request.method === "PUT" && route.length === 1 && route[0] === "tools") {
      const given = await request.json() as { readonly tools?: unknown; readonly server_title?: unknown; readonly page_size?: unknown };
      if (!Array.isArray(given.tools)) return Response.json({ error: "tools is a list of MCP tools" }, { status: 400 });
      if (given.server_title !== undefined && given.server_title !== null && typeof given.server_title !== "string") return Response.json({ error: "server_title is a text" }, { status: 400 });
      if (given.page_size !== undefined && (!Number.isInteger(given.page_size) || (given.page_size as number) < 1)) return Response.json({ error: "page_size is a whole number above 0" }, { status: 400 });
      at.tools = given.tools;
      at.pageSize = given.page_size as number | undefined;
      at.title = typeof given.server_title === "string" ? given.server_title : undefined;
      return Response.json({});
    }
    if (request.method === "POST" && route.length === 1 && route[0] === "list-changed") {
      if (at.streams.size === 0) return Response.json({ error: `no client holds a notification stream of the fake MCP server ${name}` }, { status: 409 });
      const frame = encoder.encode(`event: message\ndata: ${JSON.stringify({ jsonrpc: "2.0", method: "notifications/tools/list_changed" })}\n\n`);
      for (const stream of at.streams) stream.enqueue(frame);
      return Response.json({ streams: at.streams.size });
    }
    if (request.method === "GET" && route.length === 1 && route[0] === "streams") {
      const query = new URL(request.url).searchParams;
      const atLeast = Number(query.get("at_least") ?? "1");
      const deadline = Date.now() + Number(query.get("within_ms") ?? "0");
      for (;;) {
        if (at.streams.size >= atLeast) return Response.json({ open: at.streams.size });
        const left = deadline - Date.now();
        if (left <= 0) return Response.json({ error: `the fake MCP server ${name} holds ${at.streams.size} notification streams; want at least ${atLeast}`, open: at.streams.size }, { status: 408 });
        await settled(left);
      }
    }
    if (request.method === "POST" && route.length === 2 && route[0] === "lists" && route[1] === "hold") {
      const given = await request.json() as { readonly cursor?: unknown; readonly tell_changed?: unknown };
      if (typeof given.cursor !== "string") return Response.json({ error: "cursor is the text of the page to hold, empty for the first" }, { status: 400 });
      if (given.tell_changed !== undefined && typeof given.tell_changed !== "boolean") return Response.json({ error: "tell_changed is true or false" }, { status: 400 });
      at.listHolds.set(given.cursor, given.tell_changed === true);
      return Response.json({});
    }
    if (request.method === "POST" && route.length === 2 && route[0] === "lists" && route[1] === "fail") {
      const given = await request.json() as { readonly status?: unknown; readonly code?: unknown; readonly message?: unknown; readonly cursor?: unknown; readonly times?: unknown };
      if ((given.status === undefined) === (given.code === undefined)) return Response.json({ error: "a failure is either an HTTP status or the code of a JSON-RPC error" }, { status: 400 });
      if (given.status !== undefined && (!Number.isInteger(given.status) || (given.status as number) < 400 || (given.status as number) > 599)) return Response.json({ error: "status is an HTTP status of a failure" }, { status: 400 });
      if (given.code !== undefined && (!Number.isInteger(given.code) || (given.code as number) >= 0)) return Response.json({ error: "code is the code of a JSON-RPC error, below 0" }, { status: 400 });
      if (given.message !== undefined && (typeof given.message !== "string" || given.code === undefined)) return Response.json({ error: "message is the text of a JSON-RPC error, given with its code" }, { status: 400 });
      if (given.cursor !== undefined && typeof given.cursor !== "string") return Response.json({ error: "cursor is the text of the page to fail, empty for the first" }, { status: 400 });
      if (!Number.isInteger(given.times) || (given.times as number) < 1) return Response.json({ error: "times is a whole number above 0" }, { status: 400 });
      for (let time = 0; time < (given.times as number); time++) {
        at.listFailures.push({
          ...(given.status === undefined ? {} : { status: given.status as number }),
          ...(given.code === undefined ? {} : { code: given.code as number }),
          ...(given.message === undefined ? {} : { message: given.message as string }),
          ...(given.cursor === undefined ? {} : { cursor: given.cursor as string }),
        });
      }
      return Response.json({});
    }
    if (request.method === "POST" && route.length === 2 && route[0] === "handshakes" && route[1] === "fail") {
      const given = await request.json() as { readonly version?: unknown; readonly times?: unknown };
      if (typeof given.version !== "string" || given.version === "") return Response.json({ error: "version is the protocol version to answer an initialize with" }, { status: 400 });
      if (!Number.isInteger(given.times) || (given.times as number) < 1) return Response.json({ error: "times is a whole number above 0" }, { status: 400 });
      for (let time = 0; time < (given.times as number); time++) at.handshakeVersions.push(given.version);
      return Response.json({});
    }
    if (request.method === "POST" && route.length === 2 && route[0] === "lists" && route[1] === "release") {
      if (new URL(request.url).searchParams.get("oldest") === "true") {
        const [oldest] = at.heldLists;
        if (oldest === undefined) return Response.json({ released: 0 });
        at.heldLists.delete(oldest);
        oldest();
        return Response.json({ released: 1 });
      }
      const held = [...at.heldLists];
      at.heldLists.clear();
      at.listHolds.clear();
      for (const release of held) release();
      return Response.json({ released: held.length });
    }
    if (request.method === "POST" && route.length === 1 && route[0] === "refuse") {
      await refuse(at);
      return Response.json({});
    }
    if (request.method === "POST" && route.length === 1 && route[0] === "accept") {
      if (at.server === undefined) listen(at);
      return Response.json({ address: addressOf(at) });
    }
    if (request.method === "GET" && route.length === 1 && route[0] === "record") return Response.json({ requests: at.records });
    if (request.method === "POST" && route.length === 1 && route[0] === "results") {
      const script = await request.json() as McpScript;
      if (typeof script.id !== "string" || script.id === "" || at.scripted.some((entry) => entry.script.id === script.id)) {
        return Response.json({ error: "a result needs an ID no other result of its server has" }, { status: 400 });
      }
      if (typeof script.tool !== "string" || script.tool === "") return Response.json({ error: "a result names the tool whose call it answers" }, { status: 400 });
      let answer: McpAnswer;
      try {
        answer = expanded(script.answer);
      } catch (error) {
        return Response.json({ error: error instanceof Error ? error.message : String(error) }, { status: 400 });
      }
      at.scripted.push({ script, answer, record: undefined, released: false, release: undefined });
      return Response.json({});
    }
    if (request.method === "POST" && route.length === 3 && route[0] === "calls" && route[2] === "release") {
      const sequence = Number(route[1]);
      if (!at.records.some((made) => made.sequence === sequence && made.method === "tools/call")) return Response.json({ error: `the fake MCP server ${name} received no call ${route[1]}` }, { status: 404 });
      at.released.add(sequence);
      at.waiting.get(sequence)?.();
      return Response.json({});
    }
    const entry = route[0] === "results" && route.length === 3 ? at.scripted.find((candidate) => candidate.script.id === route[1]) : undefined;
    if (entry === undefined) return Response.json({ error: "no such control route" }, { status: 404 });
    if (request.method === "POST" && route[2] === "release") {
      entry.released = true;
      entry.release?.();
      return Response.json({});
    }
    if (request.method === "GET" && route[2] === "arrival") {
      const query = new URL(request.url).searchParams;
      const reached = query.get("reached") as McpReached;
      const deadline = Date.now() + Number(query.get("within_ms") ?? "0");
      for (;;) {
        const violations = options.violations();
        if (violations.length > 0) return Response.json({ error: violations[0] }, { status: 409 });
        const arrived = entry.record;
        if (arrived !== undefined && (reached === "arrived" || (reached === "disconnected" && arrived.disconnected) || (reached === "finished" && arrived.answered))) {
          return Response.json(arrived);
        }
        const left = deadline - Date.now();
        if (left <= 0) return Response.json({ error: `the call of result ${entry.script.id} has not ${reached}`, arrival: arrived ?? null }, { status: 408 });
        await settled(left);
      }
    }
    return Response.json({ error: "no such control route" }, { status: 404 });
  };

  const addresses = (): Record<string, string> => ({
    [McpEndpoints.github]: addressOf(listeners.github),
    [McpEndpoints.slack]: addressOf(listeners.slack),
    [McpEndpoints.exa]: addressOf(listeners.exa),
    [McpIssuers.github]: addressOf(listeners.github),
    [McpIssuers.slack]: addressOf(listeners.slack),
  });

  return {
    addresses,
    unmet: () => (["github", "slack", "exa"] as const).flatMap((name) => [
      ...listeners[name].scripted.filter((entry) => entry.record === undefined && entry.script.every !== true).map((entry) => `mcp ${name} ${entry.script.id}`),
      ...listeners[name].listFailures.map((failure) => `mcp ${name} a tools/list to answer with ${failure.code ?? failure.status}`),
      ...listeners[name].handshakeVersions.map((version) => `mcp ${name} an initialize to answer with the version ${version}`),
    ]),
    control,
    close: async () => {
      for (const at of Object.values(listeners)) {
        for (const entry of at.scripted) entry.release?.();
        for (const release of [...at.waiting.values()]) release();
        for (const release of [...at.heldLists]) release();
        at.heldLists.clear();
        await refuse(at);
      }
    },
  };
}

function listener(name: McpServerName): Listener {
  return { name, port: 0, server: undefined, tools: [], pageSize: undefined, title: undefined, sessions: 0, listHolds: new Map(), listFailures: [], handshakeVersions: [], heldLists: new Set(), streams: new Set(), scripted: [], records: [], waiting: new Map(), released: new Set() };
}

function addressOf(at: Listener): string {
  return `http://127.0.0.1:${at.port}`;
}

function bearerOf(headers: Headers): string {
  const authorization = headers.get("authorization") ?? "";
  return authorization.toLowerCase().startsWith("bearer ") ? authorization.slice(7) : authorization;
}

type Generator = { readonly bytes?: unknown; readonly width?: unknown; readonly height?: unknown; readonly prefix?: unknown };

export function expanded(answer: McpAnswer): McpAnswer {
  if (answer === null || typeof answer !== "object") throw new Error("a result needs an answer");
  if (answer.kind === "close") return answer;
  if (answer.kind === "status") {
    if (!Number.isInteger(answer.status) || answer.status < 400 || answer.status > 599) throw new Error("a status answer has an HTTP status of a failure");
    return answer;
  }
  if (answer.kind === "error") {
    if (!Number.isInteger(answer.code) || typeof answer.message !== "string") throw new Error("an error answer has a whole-number code and a message");
    return answer;
  }
  if (answer.kind !== "result" || answer.result === null || typeof answer.result !== "object") throw new Error("an answer is a result, an error, a status or a close");
  const result = structuredClone(answer.result) as Record<string, unknown>;
  const content = Array.isArray(result.content) ? result.content as Record<string, unknown>[] : [];
  for (const block of content) {
    if (block === null || typeof block !== "object") continue;
    const carrier = block.type === "resource" && typeof block.resource === "object" && block.resource !== null ? block.resource as Record<string, unknown> : block;
    const generate = carrier.generate as Generator | undefined;
    if (generate === undefined) continue;
    delete carrier.generate;
    const bytes = generated(generate, typeof carrier.mimeType === "string" ? carrier.mimeType : "");
    carrier[carrier === block ? "data" : "blob"] = Buffer.from(bytes).toString("base64");
  }
  if (answer.json_bytes !== undefined) {
    if (!Number.isInteger(answer.json_bytes)) throw new Error("json_bytes is a whole number");
    let text = [...content].reverse().find((block) => block !== null && typeof block === "object" && block.type === "text");
    if (text === undefined) {
      text = { type: "text", text: "" };
      content.push(text);
      result.content = content;
    }
    const need = answer.json_bytes - measuredJsonBytes(result);
    if (need < 0) throw new Error(`the result is already ${measuredJsonBytes(result)} bytes of JSON, more than json_bytes ${answer.json_bytes}`);
    text.text = String(text.text ?? "") + "a".repeat(need);
  }
  return { kind: "result", result };
}

function mediaOf(result: Record<string, unknown>): string[] {
  const content = Array.isArray(result.content) ? result.content as Record<string, unknown>[] : [];
  const media: string[] = [];
  for (const block of content) {
    if (block === null || typeof block !== "object") continue;
    const carrier = block.type === "resource" && typeof block.resource === "object" && block.resource !== null ? block.resource as Record<string, unknown> : block;
    const encoded = carrier === block ? carrier.data : carrier.blob;
    if (typeof encoded !== "string") continue;
    media.push(`${String(carrier.mimeType ?? "")} sha256:${createHash("sha256").update(Buffer.from(encoded, "base64")).digest("hex")}`);
  }
  return media;
}

export function measuredJsonBytes(result: Record<string, unknown>): number {
  const content = Array.isArray(result.content) ? result.content as Record<string, unknown>[] : [];
  const emptied = content.map((block) => {
    if (block === null || typeof block !== "object") return block;
    if ((block.type === "image" || block.type === "audio") && typeof block.data === "string") return { ...block, data: "" };
    if (block.type === "resource" && typeof block.resource === "object" && block.resource !== null && typeof (block.resource as Record<string, unknown>).blob === "string") {
      return { ...block, resource: { ...(block.resource as Record<string, unknown>), blob: "" } };
    }
    return block;
  });
  return Buffer.byteLength(JSON.stringify({
    content: emptied,
    ...(result.structuredContent === undefined ? {} : { structuredContent: result.structuredContent }),
    ...(result.isError === undefined ? {} : { isError: result.isError }),
  }), "utf8");
}

function generated(generate: Generator, mimeType: string): Uint8Array {
  const total = generate.bytes;
  if (total !== undefined && (!Number.isInteger(total) || (total as number) < 0)) throw new Error("generate.bytes is a whole number");
  if (generate.width !== undefined || generate.height !== undefined) {
    if (mimeType !== "image/png") throw new Error("generate with width and height makes a PNG; its mimeType must be image/png");
    if (!Number.isInteger(generate.width) || !Number.isInteger(generate.height) || (generate.width as number) < 1 || (generate.height as number) < 1) {
      throw new Error("generate.width and generate.height are whole numbers above 0");
    }
    return png(generate.width as number, generate.height as number, total as number | undefined);
  }
  if (total === undefined) throw new Error("generate needs bytes, or width and height");
  const prefix = encoder.encode(typeof generate.prefix === "string" ? generate.prefix : "");
  if (prefix.length > (total as number)) throw new Error("generate.prefix is longer than generate.bytes");
  const bytes = new Uint8Array(total as number).fill(0x2e);
  bytes.set(prefix);
  return bytes;
}

export function png(width: number, height: number, total?: number): Uint8Array {
  const header = new Uint8Array(13);
  const view = new DataView(header.buffer);
  view.setUint32(0, width);
  view.setUint32(4, height);
  header.set([1, 0, 0, 0, 0], 8);
  const row = 1 + Math.ceil(width / 8);
  const pixels = deflateSync(new Uint8Array(row * height));
  const signature = Uint8Array.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
  const parts = [signature, chunk("IHDR", header), chunk("IDAT", pixels)];
  const base = parts.reduce((sum, part) => sum + part.length, 0) + 12;
  if (total !== undefined && total !== base) {
    if (total < base + 12) throw new Error(`a ${width}x${height} PNG is at least ${base} bytes, and a padded one at least ${base + 12}; ${total} cannot be made`);
    parts.push(chunk("fiLl", new Uint8Array(total - base - 12)));
  }
  parts.push(chunk("IEND", new Uint8Array(0)));
  const out = new Uint8Array(parts.reduce((sum, part) => sum + part.length, 0));
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.length;
  }
  return out;
}

function chunk(type: string, data: Uint8Array): Uint8Array {
  const out = new Uint8Array(12 + data.length);
  const view = new DataView(out.buffer);
  view.setUint32(0, data.length);
  out.set(encoder.encode(type), 4);
  out.set(data, 8);
  view.setUint32(8 + data.length, crc32(out.subarray(4, 8 + data.length)));
  return out;
}

const crcTable = Array.from({ length: 256 }, (_, index) => {
  let value = index;
  for (let bit = 0; bit < 8; bit += 1) value = value & 1 ? 0xedb88320 ^ (value >>> 1) : value >>> 1;
  return value >>> 0;
});

function crc32(bytes: Uint8Array): number {
  let crc = 0xffffffff;
  for (const byte of bytes) crc = crcTable[(crc ^ byte) & 0xff]! ^ (crc >>> 8);
  return (crc ^ 0xffffffff) >>> 0;
}
