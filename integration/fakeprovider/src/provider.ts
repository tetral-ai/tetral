import { createHash } from "node:crypto";
import { createEmulator } from "emulate";

import { AskedURLHeader } from "./asked-url.ts";
import { startFakeMcp } from "./mcp.ts";
import { decide, nothingRemembered, type Model } from "./model.ts";
import { decideReview } from "./review-model.ts";
import { matchesReview, readReview, type Review, type ReviewMatch, type ReviewRead } from "./review.ts";
import { threadOf } from "./thread.ts";

export type Route = "anthropic-messages" | "openai-responses" | "openai-chat" | "openai-oauth-token";

export type ReplyEvent =
  | { readonly type: "text"; readonly text: string }
  | { readonly type: "reasoning"; readonly text: string; readonly signature?: "empty" | "absent" }
  | { readonly type: "tool_call"; readonly name: string; readonly arguments: Readonly<Record<string, unknown>> };

export type Answer =
  | { readonly kind: "reply"; readonly events: readonly ReplyEvent[]; readonly cut?: { readonly kind: "disconnect" | "stall"; readonly after_chunks: number }; readonly pause_after_tool_calls?: number; readonly usage?: Usage }
  | { readonly kind: "error"; readonly status: number; readonly message: string; readonly headers?: Readonly<Record<string, string>> }
  | { readonly kind: "redirect"; readonly status: number; readonly location: string }
  | { readonly kind: "json"; readonly status: number; readonly body: unknown };

export interface Usage {
  readonly input_tokens: number;
  readonly output_tokens: number;
  readonly cached_input_tokens?: number;
  readonly cache_creation_input_tokens?: number;
}

export interface Expectation {
  readonly id: string;
  readonly route?: Route;
  readonly credential?: string;
  readonly contains?: string;
  readonly model?: string;
  readonly thread?: string;
  readonly listener?: string;
  readonly review?: ReviewMatch;
  readonly held?: boolean;
  readonly held_body?: boolean;
  readonly decision?: string;
  readonly answer: Answer;
}

export type Reached = "arrived" | "disconnected" | "finished";

export interface Arrival {
  readonly expectation: string;
  readonly session: string;
  readonly thread: string;
  readonly role: "agent" | "reviewer";
  readonly review: Review | undefined;
  readonly decision: string;
  readonly sequence: number;
  readonly at: number;
  readonly listener: string;
  readonly url: string;
  readonly method: string;
  readonly route: Route | "";
  readonly credential: string;
  readonly headers: Readonly<Record<string, string>>;
  readonly body: string;
  reply: string;
  disconnected: boolean;
  finished: boolean;
}

export interface State {
  readonly arrivals: readonly Arrival[];
  readonly unmet: readonly string[];
  readonly violations: readonly string[];
}

export interface FakeProvider {
  readonly url: string;
  readonly close: () => Promise<void>;
}

const StallMs = 3_600_000;
const DefaultListener = "default";

interface Scripted {
  readonly expectation: Expectation;
  arrival: Arrival | undefined;
  release: (() => void) | undefined;
  released: boolean;
  cut: (() => void) | undefined;
  resume: (() => void) | undefined;
  wasCut: boolean;
}

export async function startFakeProvider(options: { readonly port: number; readonly replyPort: number }): Promise<FakeProvider> {
  const replies = await createEmulator({ service: "ai", port: options.replyPort, seed: { ai: { strict: true, rules: [] } } } as never);
  const scripted: Scripted[] = [];
  const arrivals: Arrival[] = [];
  const violations: string[] = [];
  const heldByTheModel = new Map<number, Scripted>();
  let remembered = nothingRemembered();
  let model: Model | undefined;
  let changed: (() => void)[] = [];
  let replyTurn: Promise<unknown> = Promise.resolve();

  const notify = (): void => {
    const waiting = changed;
    changed = [];
    for (const wake of waiting) wake();
  };
  const mcp = await startFakeMcp({ violation: (text) => { violations.push(text); notify(); }, violations: () => violations });
  const state = (): State => ({
    arrivals,
    unmet: [...scripted.filter((entry) => entry.arrival === undefined).map((entry) => entry.expectation.id), ...mcp.unmet()],
    violations,
  });

  const reply = (request: Request, body: string, answer: Extract<Answer, { kind: "reply" | "error" }>, signal: AbortSignal): Promise<Response> => {
    const rule = answer.kind === "error"
      ? { id: "scripted", error: { status: answer.status, message: answer.message, ...(answer.headers === undefined ? {} : { headers: answer.headers }) } }
      : {
        id: "scripted",
        ...(answer.cut === undefined ? {} : { match: { stream: true }, fault: answer.cut.kind === "stall" ? { kind: "stall", afterChunks: answer.cut.after_chunks, stallMs: StallMs } : { kind: "disconnect", afterChunks: answer.cut.after_chunks } }),
        reply: answer.events.map((event) => event.type === "reasoning" ? { type: event.type, text: event.text } : event),
      };
    const turn = replyTurn.then(async () => {
      const set = await fetch(replies.url + "/_ai/rules", { method: "PUT", headers: { "content-type": "application/json" }, body: JSON.stringify({ strict: true, rules: [rule] }) });
      if (!set.ok) throw new Error(`the reply rule was refused: ${set.status} ${await set.text()}`);
      const asked = new URL(request.url);
      const headers = new Headers(request.headers);
      for (const name of [AskedURLHeader, "host", "connection", "content-length", "transfer-encoding", "accept-encoding"]) headers.delete(name);
      const answered = await fetch(replies.url + asked.pathname + asked.search, { method: request.method, headers, body, signal });
      return withSignatures(await withChatReasoning(answered, answer, body, asked.pathname), answer, body, asked.pathname);
    });
    replyTurn = turn.catch(() => undefined);
    return turn;
  };

  const provider = async (request: Request, listener: string): Promise<Response> => {
    const body = await request.text();
    const asked = new URL(request.url);
    const route = routeOf(asked.pathname);
    const credential = credentialOf(request.headers);
    const thread = threadOf(body);
    const read: ReviewRead = route === "openai-responses" ? readReview(body) : { kind: "agent" };
    const review = read.kind === "reviewer" ? read.review : undefined;
    const met = scripted.filter((candidate) => candidate.arrival === undefined && matches(candidate.expectation, listener, route, credential, thread, body, review));
    let entry = read.kind === "malformed" || (review !== undefined && met.length > 1) ? undefined : met[0];
    let decided: { session: string; decision: string } = { session: "", decision: "" };
    let refused: string | undefined;
    if (read.kind === "malformed") refused = `request ${arrivals.length + 1} is a reviewer's request that breaks its form: ${read.why}`;
    if (review !== undefined && met.length > 1) {
      refused = `request ${arrivals.length + 1}, a reviewer's about ${JSON.stringify(review.action)} after ${review.commands.length} commands, matches the ${met.length} expectations ${met.map((candidate) => candidate.expectation.id).join(", ")}; want one`;
    }
    const labelled = entry?.expectation.decision === undefined ? undefined : { decision: entry.expectation.decision, answer: entry.expectation.answer };
    if ((entry === undefined || labelled !== undefined) && refused === undefined && model !== undefined && read.kind === "agent" && (route === "anthropic-messages" || route === "openai-responses" || route === "openai-chat")) {
      const made = decide(model, body, credential, remembered, route, request.headers.get(AskedURLHeader) ?? "", labelled);
      if ("violation" in made) {
        decided = { session: made.session, decision: "" };
        refused = made.violation;
        entry = undefined;
      } else {
        decided = { session: made.session, decision: made.decision };
        entry ??= { expectation: { id: `model ${arrivals.length + 1}`, answer: made.answer }, arrival: undefined, release: undefined, released: false, cut: undefined, resume: undefined, wasCut: false };
      }
    }
    if (entry === undefined && refused === undefined && model !== undefined && read.kind === "reviewer") {
      const made = decideReview(model, read.review, credential, remembered);
      if ("violation" in made) {
        decided = { session: made.session, decision: "" };
        refused = made.violation;
      } else {
        decided = { session: made.session, decision: made.decision };
        entry = { expectation: { id: `model ${arrivals.length + 1}`, held: made.held, answer: made.answer }, arrival: undefined, release: undefined, released: false, cut: undefined, resume: undefined, wasCut: false };
        if (made.held) heldByTheModel.set(arrivals.length + 1, entry);
      }
    }
    const arrival: Arrival = {
      expectation: entry?.expectation.id ?? "",
      session: decided.session,
      thread,
      role: read.kind === "agent" ? "agent" : "reviewer",
      review,
      decision: decided.decision,
      sequence: arrivals.length + 1,
      at: Date.now(),
      listener,
      url: request.headers.get(AskedURLHeader) ?? "",
      method: request.method,
      route,
      credential,
      headers: Object.fromEntries(request.headers),
      body,
      reply: "",
      disconnected: false,
      finished: false,
    };
    arrivals.push(arrival);
    if (entry === undefined) {
      violations.push(refused ?? `request ${arrival.sequence}, of the thread ${thread}, (${request.method} ${arrival.url}) arrived with no expectation left that it matches`);
      arrival.finished = true;
      notify();
      return Response.json({ error: "the fake provider holds no expectation for this request" }, { status: 599 });
    }
    entry.arrival = arrival;
    const upstream = new AbortController();
    entry.cut = () => { entry.wasCut = true; upstream.abort(); entry.resume?.(); };
    request.signal.addEventListener("abort", () => {
      if (arrival.finished) return;
      arrival.disconnected = true;
      upstream.abort();
      entry.release?.();
      notify();
    }, { once: true });
    notify();
    if (entry.expectation.held === true && !entry.released) {
      await new Promise<void>((resolve) => { entry.release = resolve; });
    }
    const finish = (): void => { arrival.finished = true; notify(); };
    if (arrival.disconnected) return new Response(null, { status: 499 });
    const answer = entry.expectation.answer;
    if (answer.kind === "redirect") {
      finish();
      return new Response(null, { status: answer.status, headers: { location: answer.location } });
    }
    if (answer.kind === "json") {
      finish();
      return Response.json(answer.body, { status: answer.status });
    }
    let answered: Response;
    try {
      answered = await reply(request, body, answer, upstream.signal);
    } catch (error) {
      if (arrival.disconnected) return new Response(null, { status: 499 });
      violations.push(`the reply to request ${arrival.sequence} could not be made: ${String(error)}`);
      finish();
      return Response.json({ error: "the fake provider could not make this reply" }, { status: 599 });
    }
    if (answer.kind === "reply" && !answered.ok) {
      violations.push(`the scripted reply to request ${arrival.sequence} was refused with ${answered.status}: ${await answered.text()}`);
      finish();
      return Response.json({ error: "the fake provider could not make this reply" }, { status: 599 });
    }
    if (answered.body === null) {
      finish();
      return new Response(null, { status: answered.status, headers: answered.headers });
    }
    const reader = answered.body.getReader();
    const pauseAfter = answer.kind === "reply" ? answer.pause_after_tool_calls : undefined;
    const usage = answer.kind === "reply" ? answer.usage : undefined;
    const sent = toolCallsSent(route);
    const frames: Uint8Array[] = [];
    let carry = new Uint8Array(0);
    let paused = false;
    let opened = false;
    const decoder = new TextDecoder();
    return new Response(new ReadableStream<Uint8Array>({
      async pull(controller) {
        const send = (chunk: Uint8Array): void => {
          arrival.reply += decoder.decode(chunk, { stream: true });
          controller.enqueue(chunk);
        };
        try {
          if (entry.expectation.held_body === true && !entry.released) {
            if (!opened) {
              opened = true;
              controller.enqueue(new TextEncoder().encode(": keepalive\n\n"));
              return;
            }
            await new Promise<void>((resolve) => { entry.resume = resolve; });
          }
          for (;;) {
            if (pauseAfter !== undefined && !paused && sent.count() >= pauseAfter) {
              paused = true;
              await new Promise<void>((resolve) => { entry.resume = resolve; });
            }
            if (entry.wasCut) throw new Error("the test cut this reply");
            const frame = frames.shift();
            if (frame !== undefined) {
              sent.read(frame);
              send(usage === undefined ? frame : withUsage(frame, usage, route));
              return;
            }
            const part = await reader.read();
            if (part.done) {
              if (carry.length > 0) send(carry);
              finish();
              controller.close();
              return;
            }
            if (pauseAfter === undefined && usage === undefined) {
              send(part.value);
              return;
            }
            const joined = new Uint8Array(carry.length + part.value.length);
            joined.set(carry);
            joined.set(part.value, carry.length);
            let start = 0;
            for (let at = 0; at + 1 < joined.length; at += 1) {
              if (joined[at] === 10 && joined[at + 1] === 10) {
                frames.push(joined.slice(start, at + 2));
                start = at + 2;
                at += 1;
              }
            }
            carry = joined.slice(start);
          }
        } catch (error) {
          if (!arrival.disconnected) finish();
          controller.error(error);
        }
      },
      cancel(reason) {
        if (!arrival.finished && !arrival.disconnected) { arrival.disconnected = true; notify(); }
        upstream.abort();
        return reader.cancel(reason);
      },
    }), { status: answered.status, headers: answered.headers });
  };

  const control = async (request: Request, path: string[]): Promise<Response> => {
    if (request.method === "GET" && path.length === 1 && path[0] === "state") {
      const asked = new URL(request.url).searchParams;
      if (asked.get("only") === "count") return Response.json({ arrived: arrivals.length, violations: violations.length });
      const all = state();
      if (asked.get("without") !== "bodies") return Response.json(all);
      return Response.json({ ...all, arrivals: all.arrivals.map(({ body: _, headers: __, reply: ___, ...arrival }) => arrival) });
    }
    if (request.method === "POST" && path.length === 1 && path[0] === "receivers") {
      const { names } = await request.json() as { names?: unknown };
      if (!Array.isArray(names) || names.some((name) => typeof name !== "string" || name === DefaultListener || receivers.has(name))) {
        return Response.json({ error: "receivers are new names other than " + DefaultListener }, { status: 400 });
      }
      for (const name of names as string[]) receivers.set(name, listen(0, (request) => provider(request, name)));
      return Response.json(Object.fromEntries([...receivers].map(([name, receiver]) => [name, `http://127.0.0.1:${receiver.port}`])));
    }
    if (request.method === "POST" && path.length === 1 && path[0] === "model") {
      const given = await request.json() as Model;
      if (typeof given.seed !== "string" || !/^[0-9]+$/.test(given.seed)) {
        return Response.json({ error: "the model's seed is a whole number written as a string of decimal digits" }, { status: 400 });
      }
      model = given;
      remembered = nothingRemembered();
      return Response.json({});
    }
    if (request.method === "POST" && path.length === 1 && path[0] === "expectations") {
      const expectation = await request.json() as Expectation;
      if (expectation.answer.kind === "reply" && expectation.answer.usage !== undefined && expectation.route !== "anthropic-messages" && expectation.route !== "openai-responses") {
        return Response.json({ error: "a reply states its usage only on a route whose stream reports it: anthropic-messages or openai-responses" }, { status: 400 });
      }
      if (expectation.answer.kind === "reply" && expectation.answer.usage?.cache_creation_input_tokens !== undefined && expectation.route !== "anthropic-messages") {
        return Response.json({ error: "a reply states the tokens of a cache creation only on the route whose stream reports them: anthropic-messages" }, { status: 400 });
      }
      if (expectation.answer.kind === "reply" && expectation.answer.pause_after_tool_calls !== undefined && expectation.route !== "anthropic-messages" && expectation.route !== "openai-responses") {
        return Response.json({ error: "a reply pauses after a tool call only on a route whose stream marks the call's end: anthropic-messages or openai-responses" }, { status: 400 });
      }
      if (typeof expectation.id !== "string" || expectation.id === "" || scripted.some((entry) => entry.expectation.id === expectation.id)) {
        return Response.json({ error: "an expectation needs an ID no other expectation has" }, { status: 400 });
      }
      scripted.push({ expectation, arrival: undefined, release: undefined, released: false, cut: undefined, resume: undefined, wasCut: false });
      return Response.json({});
    }
    if (request.method === "POST" && path.length === 3 && path[0] === "arrivals" && path[2] === "release") {
      const held = heldByTheModel.get(Number(path[1]));
      if (held === undefined) return Response.json({ error: "the model holds no reply for this arrival" }, { status: 404 });
      held.released = true;
      held.release?.();
      return Response.json({});
    }
    const entry = scripted.find((candidate) => candidate.expectation.id === path[1]);
    if (path[0] !== "expectations" || path.length !== 3 || entry === undefined) return Response.json({ error: "no such control route" }, { status: 404 });
    if (request.method === "POST" && path[2] === "release") {
      entry.released = true;
      entry.release?.();
      entry.resume?.();
      return Response.json({});
    }
    if (request.method === "POST" && path[2] === "cut") {
      if (entry.cut === undefined) return Response.json({ error: "no request of this expectation has arrived" }, { status: 409 });
      entry.cut();
      return Response.json({});
    }
    if (request.method === "GET" && path[2] === "arrival") {
      const query = new URL(request.url).searchParams;
      const reached = query.get("reached") as Reached;
      const deadline = Date.now() + Number(query.get("within_ms") ?? "0");
      for (;;) {
        if (violations.length > 0) return Response.json({ error: violations[0] }, { status: 409 });
        const arrival = entry.arrival;
        if (arrival !== undefined && (reached === "arrived" || (reached === "disconnected" && arrival.disconnected) || (reached === "finished" && arrival.finished))) {
          return Response.json(arrival);
        }
        const left = deadline - Date.now();
        if (left <= 0) return Response.json({ error: `the request of expectation ${entry.expectation.id} has not ${reached}`, arrival: arrival ?? null }, { status: 408 });
        await new Promise<void>((resolve) => {
          const timer = setTimeout(resolve, left);
          changed.push(() => { clearTimeout(timer); resolve(); });
        });
      }
    }
    return Response.json({ error: "no such control route" }, { status: 404 });
  };

  const listen = (port: number, fetch: (request: Request) => Promise<Response>) => Bun.serve({
    hostname: "127.0.0.1",
    port,
    idleTimeout: 0,
    fetch,
    error(error) {
      violations.push(`the fake provider failed: ${String(error)}`);
      return Response.json({ error: "the fake provider failed" }, { status: 599 });
    },
  });
  const receivers = new Map<string, ReturnType<typeof listen>>();
  const server = listen(options.port, async (request) => {
    const path = new URL(request.url).pathname.split("/").filter((part) => part !== "");
    if (path[0] === "_control" && path[1] === "mcp") return mcp.control(request, path.slice(2).map(decodeURIComponent));
    if (path[0] === "_control") return control(request, path.slice(1).map(decodeURIComponent));
    return provider(request, DefaultListener);
  });
  return {
    url: `http://127.0.0.1:${server.port}`,
    close: async () => {
      for (const receiver of receivers.values()) await receiver.stop(true);
      await server.stop(true);
      await mcp.close();
      await replies.close();
    },
  };
}

async function withChatReasoning(
  answered: Response,
  answer: Extract<Answer, { kind: "reply" | "error" }>,
  requestBody: string,
  pathname: string,
): Promise<Response> {
  if (!pathname.endsWith("/chat/completions") || answer.kind !== "reply" || !answer.events.some((event) => event.type === "reasoning")) {
    return answered;
  }
  let stream = false;
  try {
    stream = (JSON.parse(requestBody) as { stream?: unknown }).stream === true;
  } catch {
    return answered;
  }
  const headers = new Headers(answered.headers);
  headers.delete("content-length");
  headers.delete("content-encoding");
  headers.delete("transfer-encoding");
  if (!stream) {
    const body = await answered.json() as { choices?: Array<{ message?: Record<string, unknown> }> };
    const message = body.choices?.[0]?.message;
    if (message !== undefined && typeof message === "object" && message !== null) {
      message.reasoning_content = answer.events
        .filter((event): event is Extract<ReplyEvent, { type: "reasoning" }> => event.type === "reasoning")
        .map((event) => event.text)
        .join("");
    }
    return new Response(JSON.stringify(body), { status: answered.status, statusText: answered.statusText, headers });
  }
  if (answered.body === null) return answered;
  return new Response(chatStreamWithReasoning(answered.body, answer.events), { status: answered.status, statusText: answered.statusText, headers });
}

// The emulator's Chat route leaves reasoning out and counts a cut in content
// chunks only. Reasoning is written as frames arrive, never read ahead, so a
// stalled reply holds up no other; all of it goes before the first word or call,
// as a Chat provider sends it and the Gateway's Chat reader requires.
function chatStreamWithReasoning(body: ReadableStream<Uint8Array>, events: readonly ReplyEvent[]): ReadableStream<Uint8Array> {
  const plan: Array<{ readonly reasoning: string } | { readonly frames: number }> = [
    ...events.flatMap((event) => event.type === "reasoning" ? [{ reasoning: event.text }] : []),
    ...events.flatMap((event) => {
      if (event.type === "reasoning") return [];
      if (event.type === "text") return [{ frames: chatTextChunks(event.text).length }];
      return [{ frames: 1 + chatJsonChunks(JSON.stringify(event.arguments)).length }];
    }),
  ];
  const reader = body.getReader();
  const decoder = new TextDecoder();
  const encoder = new TextEncoder();
  let carry = "";
  let template: Record<string, unknown> | undefined;
  let wantsUsage = false;
  let left = 0;
  const reasoningFrame = (piece: string): string => `data: ${JSON.stringify({
    ...template,
    choices: [{ index: 0, delta: { content: null, reasoning_content: piece }, logprobs: null, finish_reason: null }],
    ...(wantsUsage ? { usage: null } : {}),
  })}\n\n`;
  const before = (frame: string): string[] => {
    const payload = frame.split("\n").find((line) => line.startsWith("data:"))?.slice(5).trim() ?? "";
    if (template === undefined && payload !== "" && payload !== "[DONE]") {
      const role = JSON.parse(payload) as Record<string, unknown>;
      template = {
        id: role.id,
        object: role.object,
        created: role.created,
        model: role.model,
        ...(role.system_fingerprint !== undefined ? { system_fingerprint: role.system_fingerprint } : {}),
      };
      wantsUsage = Object.hasOwn(role, "usage");
      return [];
    }
    if (left > 0) {
      left -= 1;
      return [];
    }
    const reasoning: string[] = [];
    while (plan.length > 0) {
      const next = plan.shift()!;
      if ("reasoning" in next) {
        reasoning.push(...chatTextChunks(next.reasoning).map(reasoningFrame));
        continue;
      }
      if (next.frames === 0) continue;
      left = next.frames - 1;
      break;
    }
    return reasoning;
  };
  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      for (;;) {
        const part = await reader.read();
        if (part.done) {
          carry += decoder.decode();
          if (carry !== "") controller.enqueue(encoder.encode(carry));
          controller.close();
          return;
        }
        carry += decoder.decode(part.value, { stream: true });
        const out: string[] = [];
        for (let end = carry.indexOf("\n\n"); end >= 0; end = carry.indexOf("\n\n")) {
          const frame = carry.slice(0, end + 2);
          carry = carry.slice(end + 2);
          out.push(...before(frame), frame);
        }
        if (out.length > 0) {
          controller.enqueue(encoder.encode(out.join("")));
          return;
        }
      }
    },
    cancel(reason) {
      return reader.cancel(reason);
    },
  });
}

// The emulator signs each Messages thought in a signature_delta and gives a
// Responses reasoning item no encrypted_content, which OpenAI adds when a
// request includes reasoning.encrypted_content.
function withSignatures(answered: Response, answer: Extract<Answer, { kind: "reply" | "error" }>, requestBody: string, pathname: string): Response {
  const route = routeOf(pathname);
  if (answer.kind !== "reply" || answered.body === null || (route !== "anthropic-messages" && route !== "openai-responses")) return answered;
  const thoughts = answer.events.filter((event): event is Extract<ReplyEvent, { type: "reasoning" }> => event.type === "reasoning");
  let asked: { readonly stream?: unknown; readonly include?: unknown };
  try {
    asked = JSON.parse(requestBody) as typeof asked;
  } catch {
    return answered;
  }
  const encrypted = Array.isArray(asked.include) && asked.include.includes("reasoning.encrypted_content");
  if (asked.stream !== true || thoughts.length === 0 || (route === "anthropic-messages" ? thoughts.every((thought) => thought.signature === undefined) : !encrypted)) return answered;
  const owners = new Map<unknown, Extract<ReplyEvent, { type: "reasoning" }> | undefined>();
  const ownerOf = (key: unknown) => {
    if (!owners.has(key)) owners.set(key, thoughts[owners.size]);
    return owners.get(key);
  };
  const signed = (frame: Record<string, unknown>): Record<string, unknown> | undefined => {
    if (route === "anthropic-messages") {
      const block = frame.content_block as Record<string, unknown> | undefined;
      const delta = frame.delta as Record<string, unknown> | undefined;
      if (frame.type === "content_block_start" && block?.type === "thinking" && ownerOf(frame.index)?.signature === "absent") delete block.signature;
      if (frame.type === "content_block_delta" && delta?.type === "signature_delta") {
        const signature = owners.get(frame.index)?.signature;
        if (signature === "absent") return undefined;
        if (signature === "empty") delta.signature = "";
      }
      return frame;
    }
    const items = [frame.item, ...((frame.response as { output?: unknown[] } | undefined)?.output ?? [])] as Array<Record<string, unknown> | undefined>;
    for (const item of items) {
      if (item?.type !== "reasoning") continue;
      const owner = ownerOf(item.id);
      if (owner?.signature === "absent") continue;
      item.encrypted_content = owner?.signature === "empty" ? "" : `enc_${createHash("sha256").update(owner?.text ?? "").digest("base64url")}`;
    }
    return frame;
  };
  const headers = new Headers(answered.headers);
  headers.delete("content-length");
  headers.delete("content-encoding");
  headers.delete("transfer-encoding");
  const reader = answered.body.getReader();
  const decoder = new TextDecoder();
  const encoder = new TextEncoder();
  let carry = "";
  const rewritten = (frame: string): string => {
    const lines = frame.split("\n");
    const at = lines.findIndex((line) => line.startsWith("data:"));
    const payload = at < 0 ? "" : lines[at]!.slice(5).trim();
    if (payload === "" || payload === "[DONE]") return frame;
    const kept = signed(JSON.parse(payload) as Record<string, unknown>);
    if (kept === undefined) return "";
    lines[at] = `data: ${JSON.stringify(kept)}`;
    return lines.join("\n");
  };
  return new Response(new ReadableStream<Uint8Array>({
    async pull(controller) {
      for (;;) {
        const part = await reader.read();
        if (part.done) {
          carry += decoder.decode();
          if (carry !== "") controller.enqueue(encoder.encode(carry));
          controller.close();
          return;
        }
        carry += decoder.decode(part.value, { stream: true });
        let out = "";
        for (let end = carry.indexOf("\n\n"); end >= 0; end = carry.indexOf("\n\n")) {
          out += rewritten(carry.slice(0, end + 2));
          carry = carry.slice(end + 2);
        }
        if (out !== "") {
          controller.enqueue(encoder.encode(out));
          return;
        }
      }
    },
    cancel(reason) {
      return reader.cancel(reason);
    },
  }), { status: answered.status, statusText: answered.statusText, headers });
}

function chatTextChunks(value: string): string[] {
  if (value.length === 0) return [];
  const pieces: string[] = [];
  let start = 0;
  let index = 0;
  while (index < value.length) {
    while (index < value.length && /\s/.test(value[index]!)) index += 1;
    const wordStart = index;
    while (index < value.length && !/\s/.test(value[index]!)) index += 1;
    if (index === wordStart) break;
    while (index < value.length && /\s/.test(value[index]!)) index += 1;
    pieces.push(value.slice(start, index));
    start = index;
  }
  return pieces.length > 0 ? pieces : [value];
}

function chatJsonChunks(value: string): string[] {
  if (value.length === 0) return [];
  const pieces: string[] = [];
  let start = 0;
  let inString = false;
  let escaped = false;
  for (let index = 0; index < value.length; index += 1) {
    const char = value[index]!;
    if (inString) {
      if (escaped) escaped = false;
      else if (char === "\\") escaped = true;
      else if (char === '"') inString = false;
      continue;
    }
    if (char === '"') {
      inString = true;
      continue;
    }
    const boundary = char === "," || char === ":" || char === "{" || char === "[" || char === "}" || char === "]";
    if (!boundary) continue;
    if (index + 1 - start < 8 && index !== value.length - 1) continue;
    pieces.push(value.slice(start, index + 1));
    start = index + 1;
  }
  if (start < value.length) pieces.push(value.slice(start));
  if (pieces.length === 0) pieces.push(value);
  return pieces;
}

function routeOf(pathname: string): Route | "" {
  if (pathname.endsWith("/chat/completions")) return "openai-chat";
  if (pathname.endsWith("/responses")) return "openai-responses";
  if (pathname.endsWith("/messages")) return "anthropic-messages";
  if (pathname.endsWith("/oauth/token")) return "openai-oauth-token";
  return "";
}

function credentialOf(headers: Headers): string {
  const key = headers.get("x-api-key");
  if (key !== null) return key;
  const authorization = headers.get("authorization") ?? "";
  return authorization.toLowerCase().startsWith("bearer ") ? authorization.slice(7) : authorization;
}

function matches(expectation: Expectation, listener: string, route: Route | "", credential: string, thread: string, body: string, review: Review | undefined): boolean {
  if ((expectation.review === undefined) !== (review === undefined)) return false;
  if (expectation.review !== undefined && review !== undefined && !matchesReview(expectation.review, review)) return false;
  return (expectation.listener === undefined || expectation.listener === listener) &&
    (expectation.route === undefined || expectation.route === route) &&
    (expectation.credential === undefined || expectation.credential === credential) &&
    (expectation.thread === undefined || expectation.thread === thread) &&
    (expectation.contains === undefined || body.includes(expectation.contains)) &&
    (expectation.model === undefined || expectation.model === modelOf(body));
}

function modelOf(body: string): string {
  try {
    const model = (JSON.parse(body) as { model?: unknown }).model;
    return typeof model === "string" ? model : "";
  } catch {
    return "";
  }
}

function withUsage(frame: Uint8Array, usage: Usage, route: Route | ""): Uint8Array {
  const cached = usage.cached_input_tokens ?? 0;
  const lines = new TextDecoder().decode(frame).split("\n").map((line) => {
    if (!line.startsWith("data:")) return line;
    let data: { type?: string; message?: { usage?: Record<string, unknown> }; usage?: Record<string, unknown>; response?: { usage?: Record<string, unknown> | null } };
    try {
      data = JSON.parse(line.slice(5)) as typeof data;
    } catch {
      return line;
    }
    if (route === "openai-responses") {
      if (data.type !== "response.completed" || data.response === undefined) return line;
      data.response.usage = {
        ...(data.response.usage ?? {}),
        input_tokens: usage.input_tokens + cached,
        input_tokens_details: { cached_tokens: cached },
        output_tokens: usage.output_tokens,
        output_tokens_details: { reasoning_tokens: 0 },
        total_tokens: usage.input_tokens + cached + usage.output_tokens,
      };
      return "data: " + JSON.stringify(data);
    }
    if (data.type === "message_start" && data.message?.usage !== undefined) {
      data.message.usage["input_tokens"] = usage.input_tokens;
      data.message.usage["cache_read_input_tokens"] = cached;
      data.message.usage["cache_creation_input_tokens"] = usage.cache_creation_input_tokens ?? 0;
      return "data: " + JSON.stringify(data);
    }
    if (data.type === "message_delta" && data.usage !== undefined) {
      data.usage["output_tokens"] = usage.output_tokens;
      return "data: " + JSON.stringify(data);
    }
    return line;
  });
  return new TextEncoder().encode(lines.join("\n"));
}

function toolCallsSent(route: Route | ""): { readonly read: (part: Uint8Array) => void; readonly count: () => number } {
  const decoder = new TextDecoder();
  const open = new Set<number>();
  let rest = "";
  let ended = 0;
  return {
    read: (part) => {
      const lines = (rest + decoder.decode(part, { stream: true })).split("\n");
      rest = lines.pop() ?? "";
      for (const line of lines) {
        if (!line.startsWith("data:")) continue;
        let frame: { type?: string; index?: number; content_block?: { type?: string }; item?: { type?: string } };
        try {
          frame = JSON.parse(line.slice(5)) as typeof frame;
        } catch {
          continue;
        }
        if (route === "anthropic-messages") {
          if (frame.type === "content_block_start" && frame.content_block?.type === "tool_use" && frame.index !== undefined) open.add(frame.index);
          if (frame.type === "content_block_stop" && frame.index !== undefined && open.delete(frame.index)) ended += 1;
        }
        if (route === "openai-responses" && frame.type === "response.output_item.done" && frame.item?.type === "function_call") ended += 1;
      }
    },
    count: () => ended,
  };
}
