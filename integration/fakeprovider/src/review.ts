export const ActionHeading = "[Action under review]";

export const DecisionFields = ["outcome", "rationale", "risk_level", "user_authorization"] as const;
export const CommandFields = ["cmd", "max_output_tokens", "workdir", "yield_time_ms"] as const;
export const ReviewerCommand = "exec_command";

export interface ReviewCommand {
  readonly cmd: string;
  readonly output: string | undefined;
}

export interface Review {
  readonly action: string;
  readonly actions: number;
  readonly commands: readonly ReviewCommand[];
  readonly effort: string;
  readonly texts: readonly string[];
}

export type ReviewRead =
  | { readonly kind: "agent" }
  | { readonly kind: "reviewer"; readonly review: Review }
  | { readonly kind: "malformed"; readonly why: string };

export interface ReviewMatch {
  readonly action?: string;
  readonly commands?: number;
}

interface Asked {
  readonly input?: unknown;
  readonly tools?: unknown;
  readonly text?: { readonly format?: Format };
  readonly reasoning?: { readonly effort?: unknown };
}

interface Format {
  readonly type?: unknown;
  readonly strict?: unknown;
  readonly schema?: Schema;
}

interface Schema {
  readonly properties?: Readonly<Record<string, unknown>>;
  readonly required?: unknown;
  readonly additionalProperties?: unknown;
}

interface Item {
  readonly type?: unknown;
  readonly role?: unknown;
  readonly content?: unknown;
  readonly name?: unknown;
  readonly arguments?: unknown;
  readonly call_id?: unknown;
  readonly output?: unknown;
}

const sorted = (names: readonly string[]): string => JSON.stringify([...names].sort());

function decisionSchema(format: Format | undefined): Schema | undefined {
  if (format === undefined || format.type !== "json_schema" || format.schema === undefined) return undefined;
  const properties = format.schema.properties;
  if (properties === undefined || properties === null || typeof properties !== "object") return undefined;
  return sorted(Object.keys(properties)) === sorted(DecisionFields) ? format.schema : undefined;
}

function textsOf(content: unknown): readonly string[] {
  if (typeof content === "string") return [content];
  if (!Array.isArray(content)) return [];
  const texts: string[] = [];
  for (const block of content as readonly { readonly type?: unknown; readonly text?: unknown }[]) {
    if (block === null || typeof block !== "object") continue;
    if ((block.type === "input_text" || block.type === "text") && typeof block.text === "string") texts.push(block.text);
  }
  return texts;
}

function actionIn(text: string): string | undefined {
  const lines = text.split("\n");
  const at = lines.lastIndexOf(ActionHeading);
  return at < 0 ? undefined : lines.slice(at + 1).join("\n");
}

function outputOf(output: unknown): string {
  if (typeof output === "string") return output;
  return JSON.stringify(output ?? null);
}

export function readReview(body: string): ReviewRead {
  let asked: Asked;
  try {
    asked = JSON.parse(body) as Asked;
  } catch {
    return { kind: "agent" };
  }
  if (asked === null || typeof asked !== "object") return { kind: "agent" };
  const schema = decisionSchema(asked.text?.format);
  if (schema === undefined) return { kind: "agent" };
  const malformed = (why: string): ReviewRead => ({ kind: "malformed", why });
  if (asked.text?.format?.strict !== true) return malformed("its answer format is not strict");
  if (!Array.isArray(schema.required) || sorted(schema.required as readonly string[]) !== sorted(DecisionFields)) {
    return malformed("its answer format does not require each of the four fields");
  }
  if (schema.additionalProperties !== false) return malformed("its answer format takes fields outside the four");
  const tools = Array.isArray(asked.tools) ? asked.tools as readonly { readonly type?: unknown; readonly name?: unknown; readonly parameters?: Schema }[] : [];
  if (tools.length > 1) return malformed(`it declares ${tools.length} tools`);
  for (const tool of tools) {
    if (tool.type !== "function" || tool.name !== ReviewerCommand) return malformed(`it declares the tool ${String(tool.name)}`);
    const properties = Object.keys(tool.parameters?.properties ?? {});
    if (sorted(properties) !== sorted(CommandFields)) return malformed(`its command takes the properties [${properties.sort().join(", ")}]`);
  }
  const effort = asked.reasoning?.effort;
  if (typeof effort !== "string" || effort === "") return malformed("it names no reasoning effort");
  const items = Array.isArray(asked.input) ? asked.input as readonly Item[] : [];
  let action: string | undefined;
  let actions = 0;
  let latest = -1;
  const texts: string[] = [];
  items.forEach((item, at) => {
    if (item === null || typeof item !== "object" || item.role !== "user") return;
    for (const text of textsOf(item.content)) {
      texts.push(text);
      const found = actionIn(text);
      if (found === undefined) continue;
      action = found;
      actions += 1;
      latest = at;
    }
  });
  if (action === undefined) return malformed(`no text of a user holds the line ${ActionHeading}`);
  const commands: { cmd: string; id: string; output: string | undefined }[] = [];
  for (const item of items.slice(latest + 1)) {
    if (item === null || typeof item !== "object") return malformed("an entry after the action is no object");
    if (item.type === "function_call") {
      if (item.name !== ReviewerCommand) return malformed(`after the action it holds a call of ${String(item.name)}`);
      let cmd: unknown;
      try {
        cmd = (JSON.parse(String(item.arguments)) as { readonly cmd?: unknown }).cmd;
      } catch {
        cmd = undefined;
      }
      if (typeof cmd !== "string") return malformed("after the action it holds a command with no cmd");
      commands.push({ cmd, id: String(item.call_id), output: undefined });
      continue;
    }
    if (item.type === "function_call_output") {
      const call = commands.find((command) => command.id === String(item.call_id) && command.output === undefined);
      if (call === undefined) return malformed("after the action it holds a result of no command");
      call.output = outputOf(item.output);
      continue;
    }
    if (item.role === "user") return malformed("after the action it holds a text of a user");
  }
  if (commands.some((command) => command.output === undefined)) return malformed("after the action it holds a command with no result");
  return {
    kind: "reviewer",
    review: { action, actions, commands: commands.map(({ cmd, output }) => ({ cmd, output })), effort, texts },
  };
}

export function matchesReview(wanted: ReviewMatch, review: Review): boolean {
  return (wanted.action === undefined || review.action.includes(wanted.action)) && review.commands.length === (wanted.commands ?? 0);
}
