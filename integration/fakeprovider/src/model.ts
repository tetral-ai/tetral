import type { Answer, ReplyEvent } from "./provider.ts";
import { MainThread, threadMark, threadOf } from "./thread.ts";

export interface Model {
  readonly seed: string;
  readonly sessions: readonly ModelSession[];
  readonly max_tool_rounds: number;
  readonly rate_limit_percent?: number;
  readonly cut_percent?: number;
  readonly usage?: { readonly input_tokens: number; readonly output_tokens: number };
  readonly reviewer?: { readonly credential?: string; readonly held_percent?: number };
}

export interface ModelSession {
  readonly marker: string;
  readonly tools: readonly string[];
  readonly credential?: string;
  readonly sub_agents?: boolean;
  readonly reviewed?: boolean;
  readonly denied?: boolean;
  readonly sure_every?: number;
  readonly held_percent?: number;
  readonly holds_reviews_of?: string;
  readonly edits_first?: boolean;
  readonly scripts?: readonly string[];
  readonly patient?: boolean;
  readonly pairs_every?: number;
  readonly twice?: readonly string[];
  readonly usage?: { readonly input_tokens: number; readonly output_tokens: number };
  readonly model?: string;
  readonly url?: string;
}

export type ModelRoute = "anthropic-messages" | "openai-responses" | "openai-chat";

export interface Remembered {
  readonly attempts: Map<string, number>;
  readonly failures: Map<string, number>;
}

export const nothingRemembered = (): Remembered => ({ attempts: new Map(), failures: new Map() });

export type Decided =
  | { readonly session: string; readonly decision: string; readonly answer: Answer }
  | { readonly session: string; readonly violation: string };

export const SubAgentTools = ["close_agent", "interrupt_agent", "list_agents", "resume_agent", "send_message", "spawn_agent", "wait_agent"] as const;
export const ScriptTools = ["execute", "wait"] as const;
const NeverPicked: readonly string[] = ["write_stdin", ...SubAgentTools, ...ScriptTools];

interface Asked {
  readonly model?: unknown;
  readonly system?: unknown;
  readonly tools?: readonly Declared[];
  readonly messages?: readonly Spoken[];
  readonly output_config?: { readonly format?: { readonly schema?: Schema } };
  readonly output_format?: { readonly schema?: Schema };
}

interface Declared {
  readonly name?: string;
  readonly input_schema?: Schema;
}

interface Spoken {
  readonly role?: string;
  readonly content?: unknown;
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
  readonly name?: string;
  readonly input?: Readonly<Record<string, unknown>>;
  readonly text?: string;
  readonly content?: unknown;
  readonly is_error?: boolean;
}

interface Made {
  readonly event: ReplyEvent;
  readonly label: string;
}

interface Known {
  readonly open: readonly string[];
  readonly closed: readonly string[];
  readonly running: readonly number[];
  readonly ended: readonly number[];
  readonly byItsDeveloper: boolean;
  readonly cells: readonly string[];
  readonly executes: number;
  readonly lingering: boolean;
}

interface Speaker {
  readonly random: () => number;
  readonly declared: readonly Declared[];
  readonly session: ModelSession;
  readonly computers: readonly string[];
  readonly known: Known;
}

const UnknownComputer = "comp_0000000000000000";
const Lingers = "lingers for the script after it";
const UnknownProcess = 4242;
const UnknownCell = "4242";
const Attempts = `const said = [];
const attempt = async (name, call) => {
  try { said.push(name + " returned " + JSON.stringify(await call())); } catch (error) { said.push(name + " threw " + error); }
};
`;
const Nobody = "nobody";
const SummaryPrompts = ["You MUST summarize the conversation above", "Update the existing checkpoint in the conversation above"];
const Commands = ["ls", "make", "serve", "serve", "check"];
const ChildCommandWords = "One child of it runs a command.";
const ChildCommandSuffix = "-commands";

export function decide(model: Model, body: string, credential: string, remembered: Remembered, route: ModelRoute = "anthropic-messages", url = "",
  scripted?: { readonly decision: string; readonly answer: Answer }): Decided {
  let asked: Asked;
  try {
    asked = askedOn(route, JSON.parse(body));
  } catch {
    return { session: "", violation: "a request to the model is no JSON" };
  }
  const named = model.sessions.filter((session) => names(body, session.marker));
  if (named.length !== 1) {
    return { session: "", violation: `a request to the model names ${named.length} of the Sessions the test told of; want one` };
  }
  const session = named[0]!;
  const thread = threadOf(body);
  const who = thread === MainThread ? session.marker : `the thread ${thread} of ${session.marker}`;
  if (session.credential !== undefined && session.credential !== credential) {
    return { session: session.marker, violation: `a request of ${who} came with a key that is not the one the test told of` };
  }
  if (session.url !== undefined && !url.startsWith(session.url)) {
    return { session: session.marker, violation: `a request of ${who} was sent to ${url}; want an address under ${session.url}` };
  }
  if (session.model !== undefined && asked.model !== session.model) {
    return { session: session.marker, violation: `a request of ${who} asked the model ${String(asked.model)}; want ${session.model}` };
  }
  if (asksForASummary(asked.messages ?? [])) {
    const of = thread === MainThread ? session.marker : `${threadMark(thread)} of ${session.marker}`;
    return { session: session.marker, decision: "summarize", answer: { kind: "reply", events: [{ type: "text", text: `## Objective\nThe work of ${of}.` }] } };
  }
  const leads = thread === MainThread && session.sub_agents === true;
  const declared = (asked.tools ?? []).map((tool) => tool.name ?? "").sort();
  const expected = [...session.tools, ...(leads ? SubAgentTools : [])].sort();
  if (JSON.stringify(declared) !== JSON.stringify(expected)) {
    return { session: session.marker, violation: `a request of ${who} declared the tools [${declared.join(", ")}]; want [${expected.join(", ")}]` };
  }
  const opening = leads ? openingOfAChild(asked.tools ?? []) : undefined;
  if (opening !== undefined) {
    return { session: session.marker, violation: `a request of ${who} declared spawn_agent with ${opening}` };
  }
  const messages = asked.messages ?? [];
  const unpaired = unpairedIn(messages);
  if (unpaired !== undefined) {
    return { session: session.marker, violation: `a request of ${who} holds a history no model takes: ${unpaired}` };
  }
  if (scripted !== undefined) return { session: session.marker, ...scripted };
  const turn = `${session.marker} ${thread}`;
  const request = `${turn} ${messages.length}`;
  const attempt = remembered.attempts.get(request) ?? 0;
  remembered.attempts.set(request, attempt + 1);
  const mayFail = attempt === 0 && (remembered.failures.get(turn) ?? 0) === 0;
  const fails = (decided: Decided): Decided => {
    remembered.failures.set(turn, 1);
    return decided;
  };
  const random = generator(`${model.seed} ${request} ${attempt}`);
  const stated = session.usage ?? model.usage;
  const usage = stated === undefined ? {} : { usage: stated };
  const again = session.reviewed === true && attempt > 0 ? `-again${attempt}` : "";
  const mark = `${session.marker}-${thread === MainThread ? "" : `${thread}-`}${messages.length}${again}`;
  const finish = (): Decided => {
    remembered.failures.set(turn, 0);
    const schema = asked.output_config?.format?.schema ?? asked.output_format?.schema;
    if (schema !== undefined) {
      return { session: session.marker, decision: "finish object", answer: { kind: "reply", events: [{ type: "text", text: JSON.stringify(sample(schema, "value")) }], ...usage } };
    }
    const said: ReplyEvent = { type: "text", text: `Done for ${session.marker} after ${messages.length} messages.` };
    if (random() < 0.5) return { session: session.marker, decision: "finish", answer: { kind: "reply", events: [said], ...usage } };
    return { session: session.marker, decision: "finish after a thought", answer: { kind: "reply", events: [{ type: "reasoning", text: `All of ${mark} is done.` }, said], ...usage } };
  };
  const told = oneChildsCommand(session, thread, messages, mark, JSON.stringify(asked.system ?? "").match(/comp_[0-9a-f]{16}/g)?.sort()[0] ?? UnknownComputer);
  if (told === "finish") return finish();
  if (told !== undefined) {
    return { session: session.marker, decision: told.label, answer: { kind: "reply", events: [told.event], ...usage } };
  }
  if (roundsOfTheTurn(messages) >= model.max_tool_rounds) return finish();
  const roll = random() * 100;
  const limited = model.rate_limit_percent ?? 0;
  const cut = model.cut_percent ?? 0;
  if (mayFail && roll < limited) {
    return fails({ session: session.marker, decision: "rate limit", answer: { kind: "error", status: 429, message: "The fake provider limits this request once.", headers: { "retry-after": "0" } } });
  }
  if (roll >= limited + cut && roll < limited + cut + 25) return finish();
  const speaker: Speaker = {
    random, declared: asked.tools ?? [], session,
    computers: [...new Set(JSON.stringify(asked.system ?? "").match(/comp_[0-9a-f]{16}/g) ?? [])].sort(),
    known: knownFrom(messages, session.marker),
  };
  const made = session.scripts !== undefined ? callsOfAScripter(speaker, again === "" && attempt > 0 ? `${mark}-again${attempt}` : mark, session.scripts)
    : leads ? callsOfALead(speaker, mark) : callsOfAWorker(speaker, mark, thread !== MainThread);
  const before = thoughtsBefore(random, mark);
  const events = [...before.events, ...made.map((call) => call.event)];
  const decision = made.map((call) => call.label).join(" + ") + before.label;
  if (mayFail && roll >= limited && roll < limited + cut) {
    const after = 1 + Math.floor(random() * (4 + 3 * events.length));
    return fails({ session: session.marker, decision: `cut after ${after} of ${decision}`, answer: { kind: "reply", events, cut: { kind: "disconnect", after_chunks: after } } });
  }
  return { session: session.marker, decision, answer: { kind: "reply", events, ...usage } };
}

interface ChatMessage {
  readonly role?: string;
  readonly content?: unknown;
  readonly tool_call_id?: string;
  readonly tool_calls?: readonly { readonly id?: string; readonly function?: { readonly name?: string; readonly arguments?: string } }[];
}

interface ResponsesItem {
  readonly type?: string;
  readonly role?: string;
  readonly content?: unknown;
  readonly call_id?: string;
  readonly name?: string;
  readonly arguments?: string;
  readonly output?: unknown;
}

interface OtherAsked {
  readonly model?: unknown;
  readonly instructions?: unknown;
  readonly messages?: readonly ChatMessage[];
  readonly input?: readonly ResponsesItem[];
  readonly tools?: readonly { readonly name?: string; readonly parameters?: Schema; readonly function?: { readonly name?: string; readonly parameters?: Schema } }[];
  readonly response_format?: { readonly json_schema?: { readonly schema?: Schema } };
  readonly text?: { readonly format?: { readonly schema?: Schema } };
}

export function askedOn(route: ModelRoute, parsed: unknown): Asked {
  if (route === "anthropic-messages") return parsed as Asked;
  const other = parsed as OtherAsked;
  const system: unknown[] = other.instructions === undefined ? [] : [other.instructions];
  const messages: { role: string; content: Block[] }[] = [];
  const put = (role: "user" | "assistant", block: Block): void => {
    const last = messages[messages.length - 1];
    if (last?.role === role) last.content.push(block);
    else messages.push({ role, content: [block] });
  };
  const said = (role: string | undefined, content: unknown): void => {
    if (role === "system" || role === "developer") {
      system.push(content);
      return;
    }
    for (const text of textsOf(content)) put(role === "assistant" ? "assistant" : "user", { type: "text", text });
  };
  const called = (id: string | undefined, name: string | undefined, input: string | undefined): void => {
    put("assistant", { type: "tool_use", id: id ?? "", name: name ?? "", input: argumentsOf(input) });
  };
  if (route === "openai-chat") {
    for (const message of other.messages ?? []) {
      if (message.role === "tool") {
        put("user", { type: "tool_result", tool_use_id: message.tool_call_id ?? "", content: message.content });
        continue;
      }
      said(message.role, message.content);
      for (const call of message.tool_calls ?? []) called(call.id, call.function?.name, call.function?.arguments);
    }
  } else {
    for (const item of other.input ?? []) {
      if (item.type === "function_call") called(item.call_id, item.name, item.arguments);
      else if (item.type === "function_call_output") put("user", { type: "tool_result", tool_use_id: item.call_id ?? "", content: item.output });
      else if (item.role !== undefined) said(item.role, item.content);
    }
  }
  const schema = route === "openai-chat" ? other.response_format?.json_schema?.schema : other.text?.format?.schema;
  return {
    model: other.model, system, messages,
    tools: (other.tools ?? []).map((tool) => ({ name: tool.function?.name ?? tool.name ?? "", input_schema: tool.function?.parameters ?? tool.parameters ?? {} })),
    ...(schema === undefined ? {} : { output_format: { schema } }),
  };
}

function textsOf(content: unknown): readonly string[] {
  if (typeof content === "string") return content === "" ? [] : [content];
  if (!Array.isArray(content)) return [];
  return content.flatMap((part: { readonly type?: string; readonly text?: unknown }) =>
    (part.type === "text" || part.type === "input_text" || part.type === "output_text") && typeof part.text === "string" ? [part.text] : []);
}

function argumentsOf(text: string | undefined): Readonly<Record<string, unknown>> {
  try {
    const parsed: unknown = JSON.parse(text ?? "{}");
    return parsed !== null && typeof parsed === "object" && !Array.isArray(parsed) ? parsed as Record<string, unknown> : {};
  } catch {
    return {};
  }
}

function asksForASummary(messages: readonly Spoken[]): boolean {
  const last = messages[messages.length - 1];
  if (last?.role !== "user") return false;
  const content = last.content;
  const text = typeof content === "string" ? content : Array.isArray(content) ? textOfTheLastBlock(content) : "";
  return SummaryPrompts.some((prompt) => text.startsWith(prompt));
}

function textOfTheLastBlock(content: readonly unknown[]): string {
  const block = content[content.length - 1] as { type?: string; text?: unknown } | undefined;
  return block?.type === "text" && typeof block.text === "string" ? block.text : "";
}

export function names(body: string, marker: string): boolean {
  for (let at = body.indexOf(marker); at !== -1; at = body.indexOf(marker, at + 1)) {
    const next = body.charCodeAt(at + marker.length);
    if (!(next >= 48 && next <= 57)) return true;
  }
  return false;
}

function openingOfAChild(declared: readonly Declared[]): string | undefined {
  const schema = declared.find((tool) => tool.name === "spawn_agent")?.input_schema;
  const required = [...(schema?.required ?? [])].sort();
  if (JSON.stringify(required) !== JSON.stringify(["prompt", "task_name"])) return `the required inputs [${required.join(", ")}]; want [prompt, task_name]`;
  if (schema?.properties?.["fork_turns"] === undefined) return "no input fork_turns";
  return undefined;
}

function thoughtsBefore(random: () => number, mark: string): { readonly events: readonly ReplyEvent[]; readonly label: string } {
  const thought = (n: number): ReplyEvent => ({ type: "reasoning", text: `Thought ${n} about ${mark}.` });
  const words: ReplyEvent = { type: "text", text: `I work on ${mark}.` };
  const shape = random();
  if (shape < 0.3) return { events: [], label: "" };
  if (shape < 0.55) return { events: [thought(1)], label: ", after a thought" };
  if (shape < 0.7) return { events: [thought(1), thought(2)], label: ", after two thoughts" };
  if (shape < 0.85) return { events: [thought(1), words], label: ", after a thought and words" };
  return { events: [thought(1), words, thought(2)], label: ", after a thought, words and a thought" };
}

function knownFrom(messages: readonly Spoken[], marker: string): Known {
  const calls = new Map<string, Block>();
  const open: string[] = [];
  const closed: string[] = [];
  const running: number[] = [];
  const ended: number[] = [];
  const written: number[] = [];
  const cells: string[] = [];
  let byItsDeveloper = true;
  let executes = 0;
  let lingering = false;
  const leaves = (from: string[], task: string): void => {
    const at = from.indexOf(task);
    if (at !== -1) from.splice(at, 1);
  };
  for (const message of messages) {
    const blocks = blocksOf(message.content);
    lingering = false;
    if (message.role === "assistant") {
      for (const block of blocks) {
        if (block.type !== "tool_use") continue;
        calls.set(block.id ?? "", block);
        if (block.name === "execute") executes += 1;
        if (block.name === "write_stdin" && typeof block.input?.["session_id"] === "number") written.push(block.input["session_id"]);
      }
      continue;
    }
    for (const block of blocks) {
      if (block.type === "tool_result") continue;
      const text = block.text ?? "";
      for (const match of text.matchAll(/Script with cell ID (\d+) (?:is no longer running|completed\n|failed\n|terminated\n)/g)) leaves(cells, match[1]!);
      if (text.startsWith("Message Type: ") || text.startsWith("Process with session ID ")) byItsDeveloper = false;
      else if (names(text, marker)) byItsDeveloper = true;
    }
    for (const block of blocks) {
      if (block.type !== "tool_result") continue;
      const text = JSON.stringify(block.content ?? "");
      for (const match of text.matchAll(/Process running with session ID (\d+)/g)) running.push(Number(match[1]));
      for (const match of text.matchAll(/Process with session ID (\d+) (?:has ended|ended)/g)) ended.push(Number(match[1]));
      const call = calls.get(block.tool_use_id ?? "");
      const waited = call?.name === "wait" ? call.input?.["cell_id"] : undefined;
      if (typeof waited === "string") leaves(cells, waited);
      const runs = call?.name === "execute" || call?.name === "wait" ? /Script running with cell ID (\d+)/.exec(text) : null;
      if (runs !== null && !cells.includes(runs[1]!)) cells.push(runs[1]!);
      const code = call?.input?.["code"];
      lingering = call?.name === "execute" && runs !== null && typeof code === "string" && code.includes(Lingers);
      const task = call?.input?.["task_name"];
      if (typeof task !== "string" || block.is_error === true) continue;
      if (call?.name === "spawn_agent" || call?.name === "resume_agent") {
        leaves(closed, task);
        if (!open.includes(task)) open.push(task);
      }
      if (call?.name === "close_agent") {
        leaves(open, task);
        if (!closed.includes(task)) closed.push(task);
      }
    }
  }
  return {
    open, closed, byItsDeveloper, cells, executes, lingering,
    running: [...new Set(running)].filter((process) => !ended.includes(process) && !written.includes(process)),
    ended: [...new Set(ended)],
  };
}

function oneChildsCommand(session: ModelSession, thread: string, messages: readonly Spoken[], mark: string, computer: string): Made | "finish" | undefined {
  if (session.sub_agents !== true || session.scripts === undefined) return undefined;
  if (thread === MainThread) {
    const began = messages.findLast((message) => message.role === "user" && blocksOf(message.content).some((block) => block.type !== "tool_result"));
    if (began === undefined || !blocksOf(began.content).some((block) => block.type === "text" && (block.text?.includes(ChildCommandWords) === true || block.text?.includes(ChildCommandSuffix) === true))) return undefined;
    if (began !== messages[messages.length - 1] || !blocksOf(began.content).some((block) => block.text?.includes(ChildCommandWords) === true)) return "finish";
    const task = `kid-${mark.slice(session.marker.length + 1)}${ChildCommandSuffix}`;
    return {
      event: { type: "tool_call", name: "spawn_agent", arguments: { task_name: task, prompt: `${threadMark(task)} do a part of the work of ${session.marker}`, fork_turns: "none" } },
      label: `spawn_agent ${task} as its parent, fork_turns none, the child told to run a command`,
    };
  }
  if (!thread.endsWith(ChildCommandSuffix)) return undefined;
  if (messages.some((message) => message.role === "assistant")) return "finish";
  const step = `${mark}-0`;
  return {
    event: { type: "tool_call", name: "execute", arguments: { code: `${Attempts}await attempt("${step}", () => tools.exec_command({ cmd: "ls ${step}", computer_id: "${computer}" }));\ntext(said.join("\\n"));` } },
    label: "execute of the script of the child told to run a command, with no yield time",
  };
}

function callsOfAWorker(speaker: Speaker, mark: string, isAChild: boolean): readonly Made[] {
  const { random } = speaker;
  if (speaker.session.reviewed === true) {
    const shape = random();
    if (shape < 0.15) return [0, 1, 2, 3].map((index) => escalated(speaker, `${mark}-${index}`));
    if (shape < (speaker.session.edits_first === true ? 0.75 : 0.45) && speaker.session.tools.includes("edit")) {
      return [callOnAMachine(speaker, `${mark}-0`, false, "edit"), escalated(speaker, `${mark}-1`)];
    }
  }
  const burst = random() < 0.08;
  const count = burst ? 4 + Math.floor(random() * 3) : 1 + Math.floor(random() * 3);
  const made: Made[] = [];
  for (let index = 0; index < count; index += 1) {
    if (isAChild && random() < 0.06) {
      made.push(opens(speaker, `${mark}-${index}`));
      continue;
    }
    made.push(callOnAMachine(speaker, `${mark}-${index}`, !isAChild && speaker.session.sub_agents !== true));
  }
  return made;
}

function callsOfAScripter(speaker: Speaker, mark: string, calls: readonly string[]): readonly Made[] {
  const { random, computers, known } = speaker;
  const pick = <T>(from: readonly T[]): T => from[Math.floor(random() * from.length)]!;
  const waits = (cell: string, more: Record<string, unknown>, label: string): Made => ({ event: { type: "tool_call", name: "wait", arguments: { cell_id: cell, ...more } }, label });
  const every = speaker.session.pairs_every;
  if (every !== undefined && calls.length > 0 && known.lingering) {
    const call = calls[0]!.replaceAll("{mark}", `${mark}-0`).replaceAll("{computer}", computers[0] ?? UnknownComputer);
    return [{
      event: { type: "tool_call", name: "execute", arguments: { code: `${Attempts}await attempt("${mark}-0", () => ${call});\ntext(said.join("\\n"));` } },
      label: "execute of a script of 1 steps that ends, beside the one that lingers, with no yield time",
    }];
  }
  if (every !== undefined && calls.length > 0 && known.cells.length === 0 && known.executes % every === every - 1) {
    return [{
      event: { type: "tool_call", name: "execute", arguments: { code: `${Attempts}text("${mark} ${Lingers}");\nawait new Promise((done) => setTimeout(done, 600000));`, yield_time_ms: 200 } },
      label: "execute of a script that lingers for the one after it",
    }];
  }
  const roll = random();
  if (known.cells.length > 0 && roll < 0.6) {
    const cell = pick(known.cells);
    if (roll < 0.2) return [waits(cell, { yield_time_ms: 150 + Math.floor(random() * 300) }, `wait for the script ${cell}, for a short time`)];
    if (roll < 0.45) return [waits(cell, { yield_time_ms: 600000 }, `wait for the script ${cell}, for a long time`)];
    return [waits(cell, { terminate: true }, `wait that ends the script ${cell}`)];
  }
  if (roll >= 0.95) return [waits(UnknownCell, {}, "wait for a script that is not")];
  if (roll >= 0.9) return [{ event: { type: "tool_call", name: "execute", arguments: { code: `text("broken by ${mark}";` } }, label: "execute of a script that does not parse" }];
  const computer = computers.length === 0 ? UnknownComputer : pick(computers);
  const lines: string[] = [];
  const steps = 1 + Math.floor(random() * 3);
  for (let index = 0; index < steps; index += 1) {
    const step = `${mark}-${index}`;
    const kind = random();
    if (kind < 0.1 && calls.length > 0) {
      const call = pick(speaker.session.twice ?? calls);
      const both = [step, `${step}-and`].map((label) => `attempt("${label}", () => ${call.replaceAll("{mark}", label).replaceAll("{computer}", computer)})`);
      lines.push(`await Promise.all([${both.join(", ")}]);`);
    } else if (kind < 0.64 && calls.length > 0) lines.push(`await attempt("${step}", () => ${pick(calls).replaceAll("{mark}", step).replaceAll("{computer}", computer)});`);
    else if (kind < 0.72) lines.push(`await attempt("${step}", () => tools.custom.missing({ of: "${step}" }));`);
    else if (kind < 0.78) lines.push(`await attempt("${step}", () => tools.exec_command({ cmd: "ls ${step}" }));`);
    else if (kind < 0.84) lines.push(`await attempt("${step}", async () => image("data:image/png;base64,AAAA"));`);
    else if (kind < 0.9) lines.push(`store("kept", "${step}");`);
    else if (kind < 0.95) lines.push(`await attempt("${step}", async () => load("kept"));`);
    else lines.push(`await new Promise((done) => setTimeout(done, ${40 + Math.floor(random() * 120)}));`);
    if (random() < 0.3) lines.push(`text("so far ${step}");`);
  }
  const ending = random();
  const how = ending < 0.12 ? "throws" : ending < 0.34 ? "lingers" : ending < 0.42 ? "yields" : "ends";
  if (how === "throws") lines.push(`throw new Error("thrown by ${mark}");`);
  if (how === "yields") lines.push("yield_control();");
  if (how !== "throws") lines.push(`text(said.join("\\n"));`);
  if (how === "lingers") lines.push("await new Promise((done) => setTimeout(done, 600000));");
  const brief = how === "lingers" || (speaker.session.patient !== true && random() < 0.6);
  const limit = brief ? { yield_time_ms: 200 + Math.floor(random() * 300) } : {};
  return [{
    event: { type: "tool_call", name: "execute", arguments: { code: Attempts + lines.join("\n"), ...limit } },
    label: `execute of a script of ${steps} steps that ${how}${brief ? "" : ", with no yield time"}`,
  }];
}

function callsOfALead(speaker: Speaker, mark: string): readonly Made[] {
  const { random, known } = speaker;
  const made: Made[] = [];
  if (!known.byItsDeveloper) {
    const count = 1 + Math.floor(random() * 2);
    for (let index = 0; index < count; index += 1) {
      const kind = random();
      made.push(kind < 0.25 ? about(speaker, "list_agents") : kind < 0.45 ? about(speaker, "wait_agent") : kind < 0.6 ? about(speaker, "close_agent")
        : callOnAMachine(speaker, `${mark}-${index}`, false));
    }
    return made;
  }
  const kind = random();
  if (kind < 0.1) {
    const count = 4 + Math.floor(random() * 2);
    for (let index = 0; index < count; index += 1) made.push(opens(speaker, `${mark}-${index}`));
    return made;
  }
  if (kind < 0.2) {
    for (const [index, tool] of ["exec_command", "edit", "view_image"].entries()) {
      if (speaker.session.tools.includes(tool)) made.push(callOnAMachine(speaker, `${mark}-${index}`, false, tool));
    }
    made.push(opens(speaker, `${mark}-3`));
    return made;
  }
  if (speaker.session.reviewed === true && speaker.known.open.length > 0 && random() < 0.35) {
    return speaker.known.open.map((task) => ({
      event: { type: "tool_call", name: "send_message", arguments: { task_name: task, message: `${threadMark(task)} one more part of ${speaker.session.marker}, ${mark}` } },
      label: `send_message ${task}`,
    }));
  }
  if (speaker.session.reviewed === true && speaker.known.open.length > 0 && random() < 0.3) return [escalated(speaker, `${mark}-0`)];
  const count = kind < 0.28 ? 4 + Math.floor(random() * 3) : 1 + Math.floor(random() * 3);
  for (let index = 0; index < count; index += 1) {
    const what = random() * 100;
    made.push(what < 30 ? callOnAMachine(speaker, `${mark}-${index}`, false)
      : what < 44 ? opens(speaker, `${mark}-${index}`)
        : what < 56 ? about(speaker, "send_message", `${mark}-${index}`)
          : what < 66 ? about(speaker, "wait_agent")
            : what < 76 ? about(speaker, "interrupt_agent")
              : what < 84 ? about(speaker, "close_agent")
                : what < 94 ? about(speaker, "resume_agent")
                  : about(speaker, "list_agents"));
  }
  return made;
}

function opens(speaker: Speaker, mark: string): Made {
  const { random, session } = speaker;
  const task = `kid-${mark.slice(session.marker.length + 1)}`;
  const prompt = `${threadMark(task)} do a part of the work of ${session.marker}`;
  const how = random();
  const more: Record<string, unknown> =
    how < 0.35 ? {}
      : how < 0.55 ? { fork_turns: "none" }
        : how < 0.7 ? { fork_turns: "2" }
          : how < 0.9 ? { system: `You do one part of the work of ${session.marker}.`, description: `a worker of ${session.marker}` }
            : { system: `You do one part of the work of ${session.marker}.`, fork_turns: "1" };
  const told = "system" in more ? "with its own prompt" : "as its parent";
  return { event: { type: "tool_call", name: "spawn_agent", arguments: { task_name: task, prompt, ...more } }, label: `spawn_agent ${task} ${told}, fork_turns ${String(more["fork_turns"] ?? "left out")}` };
}

function about(speaker: Speaker, tool: "send_message" | "wait_agent" | "interrupt_agent" | "close_agent" | "resume_agent" | "list_agents", mark = ""): Made {
  const { random, known, session } = speaker;
  if (tool === "list_agents") return { event: { type: "tool_call", name: tool, arguments: {} }, label: tool };
  const pick = <T>(from: readonly T[]): T => from[Math.floor(random() * from.length)]!;
  const [fitting, other] = tool === "resume_agent" ? [known.closed, known.open] : [known.open, known.closed];
  const task = fitting.length > 0 && random() < 0.85 ? pick(fitting) : other.length > 0 && random() < 0.6 ? pick(other) : Nobody;
  if (tool === "send_message") {
    return { event: { type: "tool_call", name: tool, arguments: { task_name: task, message: `${threadMark(task)} one more part of ${session.marker}, ${mark}` } }, label: `${tool} ${task}` };
  }
  if (tool === "wait_agent") {
    const wait = random();
    const limit: Record<string, unknown> = wait < 0.4 ? {} : wait < 0.8 ? { timeout_ms: 0 } : { timeout_ms: 300 };
    return { event: { type: "tool_call", name: tool, arguments: { task_name: task, ...limit } }, label: `${tool} ${task}, timeout ${String(limit["timeout_ms"] ?? "none")}` };
  }
  return { event: { type: "tool_call", name: tool, arguments: { task_name: task } }, label: `${tool} ${task}` };
}

function commandOf(random: () => number, mark: string): string {
  const word = Commands[Math.floor(random() * Commands.length)]!;
  const shape = random();
  if (shape < 0.6) return `${word} ${mark}`;
  if (shape < 0.7) return `${word} ${mark} && echo "<a> & <b>" > out.txt`;
  if (shape < 0.8) return `${word} ${mark}\necho the second line`;
  if (shape < 0.9) return `${word} ${mark} <<'EOF'\nline one\nline two & <three>\nEOF`;
  return `${word} ${mark} # 构建 ✓ naïve`;
}

function escalated(speaker: Speaker, mark: string): Made {
  const { random, computers } = speaker;
  const computer = computers.length === 0 ? UnknownComputer : computers[Math.floor(random() * computers.length)]!;
  return {
    event: { type: "tool_call", name: "exec_command", arguments: { cmd: commandOf(random, mark), computer_id: computer, sandbox_permissions: "require_escalated", justification: `needs more for ${mark}` } },
    label: "exec_command escalated",
  };
}

function callOnAMachine(speaker: Speaker, mark: string, writesToRunning: boolean, only?: string): Made {
  const { random, declared, session, computers, known } = speaker;
  const pick = <T>(from: readonly T[]): T => from[Math.floor(random() * from.length)]!;
  const candidates = session.tools.filter((name) => !NeverPicked.includes(name));
  const name = only ?? (candidates.length === 0 ? "exec_command" : pick(candidates));
  const computer = computers.length === 0 ? UnknownComputer : pick(computers);
  const built: Record<string, unknown> =
    name === "exec_command" ? { cmd: commandOf(random, mark), computer_id: computer }
      : name === "edit" ? { path: `${mark}.txt`, old_string: "before", new_string: random() < 0.2 ? "" : "after", computer_id: computer }
        : name === "view_image" ? { path: `${mark}.png`, computer_id: computer }
          : {};
  const schema = declared.find((tool) => tool.name === name)?.input_schema;
  for (const required of schema?.required ?? []) {
    if (!(required in built)) built[required] = sample(schema?.properties?.[required] ?? {}, required);
  }
  const bound = random();
  if (bound >= 0.42 && name === "exec_command" && session.reviewed === true && only === undefined && random() < 0.5) {
    return { event: { type: "tool_call", name, arguments: { ...built, sandbox_permissions: "require_escalated", justification: `needs more for ${mark}` } }, label: "exec_command escalated" };
  }
  if (bound >= 0.42) return { event: { type: "tool_call", name, arguments: built }, label: `${name} ${String(built["computer_id"])}` };
  if (bound >= 0.36 && writesToRunning && known.running.length > 0) {
    const process = pick(known.running);
    const chars = random() < 0.5 ? "" : `input ${mark}\n`;
    return { event: { type: "tool_call", name: "write_stdin", arguments: { session_id: process, chars } }, label: `write_stdin to the running process ${process}` };
  }
  if (bound >= 0.3) {
    if (name !== "exec_command") return { event: { type: "tool_call", name, arguments: built }, label: `${name} ${String(built["computer_id"])}` };
    return { event: { type: "tool_call", name, arguments: { ...built, sandbox_permissions: "require_escalated", justification: `needs more for ${mark}` } }, label: "exec_command escalated" };
  }
  const break_ = Math.floor(bound / 0.3 * 6);
  if (break_ === 0 && "computer_id" in built) {
    return { event: { type: "tool_call", name, arguments: { ...built, computer_id: UnknownComputer } }, label: `${name} on a computer the Session has not` };
  }
  if (break_ === 1 && "computer_id" in built) {
    const { computer_id: _, ...without } = built;
    return { event: { type: "tool_call", name, arguments: without }, label: `${name} with no computer` };
  }
  if (break_ === 2) {
    if (known.ended.length > 0) {
      const process = pick(known.ended);
      return { event: { type: "tool_call", name: "write_stdin", arguments: { session_id: process, chars: `input ${mark}\n` } }, label: `write_stdin to the ended process ${process}` };
    }
    return { event: { type: "tool_call", name: "write_stdin", arguments: { session_id: UnknownProcess, chars: "" } }, label: "write_stdin to a process that is not" };
  }
  if (break_ === 3) return { event: { type: "tool_call", name, arguments: {} }, label: `${name} with no input` };
  if (break_ === 4 && (schema?.required ?? []).length > 0) {
    const dropped = schema!.required![0]!;
    const { [dropped]: _, ...without } = built;
    return { event: { type: "tool_call", name, arguments: without }, label: `${name} without ${dropped}` };
  }
  return { event: { type: "tool_call", name: "undeclared_tool", arguments: { of: mark } }, label: "a tool the request did not declare" };
}

function roundsOfTheTurn(messages: readonly Spoken[]): number {
  let rounds = 0;
  for (let at = messages.length - 1; at >= 0; at -= 1) {
    const message = messages[at]!;
    if (message.role === "assistant") rounds += 1;
    if (message.role === "user" && blocksOf(message.content).some((block) => block.type !== "tool_result")) break;
  }
  return rounds;
}

function unpairedIn(messages: readonly Spoken[]): string | undefined {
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

export function generator(text: string): () => number {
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
