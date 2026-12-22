export const MainThread = "main";

const Named = /\[\[thread ([A-Za-z0-9_.-]+)\]\]/g;
const OfAScript = /^Script with cell ID \d+ is no longer running\./;
const WholeEndOfAScript = /^Script with cell ID \d+ (?:completed|failed|terminated)\n/;

interface Spoken {
  readonly role?: unknown;
  readonly content?: unknown;
}

export function threadMark(name: string): string {
  return `[[thread ${name}]]`;
}

export function threadOf(body: string): string {
  let asked: { readonly messages?: unknown; readonly input?: unknown };
  try {
    asked = JSON.parse(body) as typeof asked;
  } catch {
    return MainThread;
  }
  const spoken = Array.isArray(asked.messages) ? asked.messages : Array.isArray(asked.input) ? asked.input : [];
  let thread = MainThread;
  for (const item of spoken as readonly Spoken[]) {
    if (item === null || typeof item !== "object" || item.role !== "user") continue;
    let ofAnEnd = false;
    for (const text of textsOf(item.content)) {
      if (WholeEndOfAScript.test(text)) ofAnEnd = true;
      if (OfAScript.test(text) || (ofAnEnd && !text.startsWith("[[thread "))) continue;
      for (const match of text.matchAll(Named)) thread = match[1]!;
    }
  }
  return thread;
}

function textsOf(content: unknown): readonly string[] {
  if (typeof content === "string") return [content];
  if (!Array.isArray(content)) return [];
  const texts: string[] = [];
  for (const block of content as readonly { readonly type?: unknown; readonly text?: unknown }[]) {
    if (block === null || typeof block !== "object") continue;
    if ((block.type === "text" || block.type === "input_text") && typeof block.text === "string") texts.push(block.text);
  }
  return texts;
}
