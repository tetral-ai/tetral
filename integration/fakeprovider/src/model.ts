import type { Answer, ReplyEvent } from "./provider.ts";

export interface Model {
  readonly seed: number;
  readonly sessions: readonly { readonly marker: string; readonly tools: readonly string[]; readonly credential?: string }[];
  readonly max_tool_rounds: number;
  readonly rate_limit_percent?: number;
  readonly cut_percent?: number;
  readonly usage?: { readonly input_tokens: number; readonly output_tokens: number };
}

export interface Remembered {
  readonly attempts: Map<string, number>;
  readonly failures: Map<string, number>;
}

export const nothingRemembered = (): Remembered => ({ attempts: new Map(), failures: new Map() });

export type Decided =
  | { readonly session: string; readonly decision: string; readonly answer: Answer }
  | { readonly session: string; readonly violation: string };

interface Asked {
  readonly system?: unknown;
  readonly tools?: readonly { readonly name?: string; readonly input_schema?: Schema }[];
  readonly messages?: readonly { readonly role?: string; readonly content?: unknown }[];
  readonly output_config?: { readonly format?: { readonly schema?: Schema } };
  readonly output_format?: { readonly schema?: Schema };
}

interface Schema {
  readonly type?: string | readonly string[];
  readonly properties?: Readonly<Record<string, Schema>>;
  readonly required?: readonly string[];
  readonly enum?: readonly unknown[];
  readonly items?: Schema;
}

interface Block {
  readonly type?: string;
  readonly id?: string;
  readonly tool_use_id?: string;
}

const UnknownComputer = "comp_0000000000000000";
const UnknownProcess = 4242;
const Commands = ["ls", "make", "serve", "serve", "check"];

export function decide(model: Model, body: string, credential: string, remembered: Remembered): Decided {
  let asked: Asked;
  try {
    asked = JSON.parse(body) as Asked;
  } catch {
    return { session: "", violation: "a request to the model is no JSON" };
  }
  const named = model.sessions.filter((session) => body.includes(session.marker));
  if (named.length !== 1) {
    return { session: "", violation: `a request to the model names ${named.length} of the Sessions the test told of; want one` };
  }
  const session = named[0]!;
  if (session.credential !== undefined && session.credential !== credential) {
    return { session: session.marker, violation: `a request of ${session.marker} came with a key that is not the one the test told of` };
  }
  const declared = (asked.tools ?? []).map((tool) => tool.name ?? "").sort();
  const expected = [...session.tools].sort();
  if (JSON.stringify(declared) !== JSON.stringify(expected)) {
    return { session: session.marker, violation: `a request of ${session.marker} declared the tools [${declared.join(", ")}]; want [${expected.join(", ")}]` };
  }
  const messages = asked.messages ?? [];
  const unpaired = unpairedIn(messages);
  if (unpaired !== undefined) {
    return { session: session.marker, violation: `a request of ${session.marker} holds a history no model takes: ${unpaired}` };
  }
  const request = `${session.marker} ${messages.length}`;
  const attempt = remembered.attempts.get(request) ?? 0;
  remembered.attempts.set(request, attempt + 1);
  const mayFail = attempt === 0 && (remembered.failures.get(session.marker) ?? 0) === 0;
  const fails = (decided: Decided): Decided => {
    remembered.failures.set(session.marker, 1);
    return decided;
  };
  const random = generator(`${model.seed} ${session.marker} ${messages.length} ${attempt}`);
  const usage = model.usage === undefined ? {} : { usage: model.usage };
  const finish = (): Decided => {
    remembered.failures.set(session.marker, 0);
    const schema = asked.output_config?.format?.schema ?? asked.output_format?.schema;
    const event: ReplyEvent = schema === undefined
      ? { type: "text", text: `Done for ${session.marker} after ${messages.length} messages.` }
      : { type: "text", text: JSON.stringify(sample(schema, "value")) };
    return { session: session.marker, decision: schema === undefined ? "finish" : "finish object", answer: { kind: "reply", events: [event], ...usage } };
  };
  if (roundsOfTheTurn(messages) >= model.max_tool_rounds) return finish();
  const roll = random() * 100;
  const limited = model.rate_limit_percent ?? 0;
  const cut = model.cut_percent ?? 0;
  if (mayFail && roll < limited) {
    return fails({ session: session.marker, decision: "rate limit", answer: { kind: "error", status: 429, message: "The fake provider limits this request once.", headers: { "retry-after": "0" } } });
  }
  if (roll >= limited + cut && roll < limited + cut + 25) return finish();
  const computers = [...new Set(JSON.stringify(asked.system ?? "").match(/comp_[0-9a-f]{16}/g) ?? [])].sort();
  const ended = [...JSON.stringify(messages).matchAll(/Process with session ID (\d+) (?:has ended|ended)/g)].map((match) => Number(match[1]));
  const calls: ReplyEvent[] = [];
  const labels: string[] = [];
  const count = 1 + Math.floor(random() * 3);
  for (let index = 0; index < count; index += 1) {
    const made = call(random, asked.tools ?? [], session.tools, computers, ended, `${session.marker}-${messages.length}-${index}`);
    calls.push(made.event);
    labels.push(made.label);
  }
  if (mayFail && roll >= limited && roll < limited + cut) {
    const after = 1 + Math.floor(random() * 4);
    return fails({ session: session.marker, decision: `cut after ${after} of ${labels.join(" + ")}`, answer: { kind: "reply", events: calls, cut: { kind: "disconnect", after_chunks: after } } });
  }
  return { session: session.marker, decision: labels.join(" + "), answer: { kind: "reply", events: calls, ...usage } };
}

function call(
  random: () => number,
  declared: readonly { readonly name?: string; readonly input_schema?: Schema }[],
  enabled: readonly string[],
  computers: readonly string[],
  ended: readonly number[],
  mark: string,
): { readonly event: ReplyEvent; readonly label: string } {
  const pick = <T>(from: readonly T[]): T => from[Math.floor(random() * from.length)]!;
  const candidates = enabled.filter((name) => name !== "write_stdin");
  const name = candidates.length === 0 ? "exec_command" : pick(candidates);
  const computer = computers.length === 0 ? UnknownComputer : pick(computers);
  const built: Record<string, unknown> =
    name === "exec_command" ? { cmd: `${pick(Commands)} ${mark}`, computer_id: computer }
      : name === "edit" ? { path: `${mark}.txt`, old_string: "before", new_string: "after", computer_id: computer }
        : name === "view_image" ? { path: `${mark}.png`, computer_id: computer }
          : {};
  const schema = declared.find((tool) => tool.name === name)?.input_schema;
  for (const required of schema?.required ?? []) {
    if (!(required in built)) built[required] = sample(schema?.properties?.[required] ?? {}, required);
  }
  const bound = random();
  if (bound >= 0.3) return { event: { type: "tool_call", name, arguments: built }, label: `${name} ${String(built["computer_id"])}` };
  const break_ = Math.floor(bound / 0.3 * 6);
  if (break_ === 0 && "computer_id" in built) {
    return { event: { type: "tool_call", name, arguments: { ...built, computer_id: UnknownComputer } }, label: `${name} on a computer the Session has not` };
  }
  if (break_ === 1 && "computer_id" in built) {
    const { computer_id: _, ...without } = built;
    return { event: { type: "tool_call", name, arguments: without }, label: `${name} with no computer` };
  }
  if (break_ === 2) {
    if (ended.length > 0) {
      const process = pick(ended);
      return { event: { type: "tool_call", name: "write_stdin", arguments: { session_id: process, chars: `input ${mark}\n` } }, label: `write_stdin to the ended process ${process}` };
    }
    return { event: { type: "tool_call", name: "write_stdin", arguments: { session_id: UnknownProcess, chars: "" } }, label: "write_stdin to a process that is not" };
  }
  if (break_ === 3 && name === "exec_command") {
    return { event: { type: "tool_call", name, arguments: { ...built, sandbox_permissions: "require_escalated", justification: `needs more for ${mark}` } }, label: "exec_command escalated" };
  }
  if (break_ === 4 && (schema?.required ?? []).length > 0) {
    const dropped = schema!.required![0]!;
    const { [dropped]: _, ...without } = built;
    return { event: { type: "tool_call", name, arguments: without }, label: `${name} without ${dropped}` };
  }
  return { event: { type: "tool_call", name: "undeclared_tool", arguments: { of: mark } }, label: "a tool the request did not declare" };
}

function roundsOfTheTurn(messages: readonly { readonly role?: string; readonly content?: unknown }[]): number {
  let rounds = 0;
  for (let at = messages.length - 1; at >= 0; at -= 1) {
    const message = messages[at]!;
    if (message.role === "assistant") rounds += 1;
    if (message.role === "user" && blocksOf(message.content).some((block) => block.type !== "tool_result")) break;
  }
  return rounds;
}

function unpairedIn(messages: readonly { readonly role?: string; readonly content?: unknown }[]): string | undefined {
  const declared = new Set<string>();
  let owed: string[] = [];
  for (const [at, message] of messages.entries()) {
    const blocks = blocksOf(message.content);
    if (message.role === "assistant") {
      if (owed.length > 0) return `message ${at + 1} follows the calls ${owed.join(", ")} with no result between`;
      owed = blocks.filter((block) => block.type === "tool_use").map((block) => block.id ?? "").sort();
      for (const id of owed) {
        if (declared.has(id)) return `message ${at + 1} declares the call ${id} again`;
        declared.add(id);
      }
      continue;
    }
    const answered = blocks.filter((block) => block.type === "tool_result").map((block) => block.tool_use_id ?? "").sort();
    if (JSON.stringify(answered) !== JSON.stringify(owed)) {
      return `message ${at + 1} holds the results of [${answered.join(", ")}] after the calls [${owed.join(", ")}]`;
    }
    owed = [];
  }
  return undefined;
}

function blocksOf(content: unknown): readonly Block[] {
  if (typeof content === "string") return [{ type: "text" }];
  return Array.isArray(content) ? content as readonly Block[] : [];
}

function sample(schema: Schema, name: string): unknown {
  if (schema.enum !== undefined && schema.enum.length > 0) return schema.enum[0];
  const type = Array.isArray(schema.type) ? schema.type[0] : schema.type;
  if (type === "object" || (type === undefined && schema.properties !== undefined)) {
    const made: Record<string, unknown> = {};
    for (const required of schema.required ?? []) made[required] = sample(schema.properties?.[required] ?? {}, required);
    return made;
  }
  if (type === "array") return schema.items === undefined ? [] : [sample(schema.items, name)];
  if (type === "integer" || type === "number") return 1;
  if (type === "boolean") return true;
  if (type === "null") return null;
  return `a ${name}`;
}

function generator(text: string): () => number {
  let state = 2166136261;
  for (let at = 0; at < text.length; at += 1) {
    state ^= text.charCodeAt(at);
    state = Math.imul(state, 16777619);
  }
  return () => {
    state = (state + 0x6d2b79f5) | 0;
    let mixed = Math.imul(state ^ (state >>> 15), 1 | state);
    mixed = (mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed)) ^ mixed;
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 4294967296;
  };
}
