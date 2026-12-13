export interface FailureCause {
  readonly text: string;
}

export const noCause: FailureCause = Object.freeze({ text: "" });

const causeChainDepth = 8;

export function causeOf(error: unknown): FailureCause {
  const parts: string[] = [];
  let current: unknown = error;
  for (let depth = 0; depth < causeChainDepth && current !== undefined && current !== null; depth++) {
    let text = notAnError, next: unknown;
    try {
      if (typeof current === "string") text = current;
      else if (typeof current === "object") {
        const { message, cause } = current as { message?: unknown; cause?: unknown };
        if (typeof message === "string") text = message;
        next = cause;
      } else if (typeof current !== "function" && typeof current !== "symbol") text = String(current);
    } catch {  }
    if (text !== "" && !parts.some((part) => part.includes(text))) parts.push(text);
    current = next;
  }
  return { text: shapeCause(parts.join(": ")) };
}

export function withoutPath(error: unknown): unknown {
  if (!(error instanceof Error)) return error;
  const path = (error as { readonly path?: unknown }).path;
  return typeof path === "string" ? new Error(error.message.replaceAll(` '${path}'`, "")) : error;
}

const notAnError = "a value that is not an error was thrown";

const causeLimitBytes = 1024;
const causeUrlPattern = /[A-Za-z][A-Za-z0-9+.-]*:\/\/[^\s"'<>`]+/g;
const causeUrlHostPattern = /^(?:\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9._~%-]*)(?::[0-9]*)?$/;
const causeAssignedSecret = /\b(authorization|proxy-authorization|x-api-key|api[-_]?key|(?:access|refresh|id|auth|api|session)[-_]?token|client[-_]?secret|password|passwd|secret)\b("? *[:=] *[\["]*)(?:[A-Za-z]+ +)?[^ "',;&\]]+/gi;
const causeSchemeSecret = /\b(bearer|basic) +[A-Za-z0-9._~+\/-]{8,}=*/gi;
const causePrefixedSecret = /\b(tetral_[a-z]{2}_|sk-ant-|sk-proj-|sk-|gh[opusr]_|github_pat_|xox[abprs]-|AIza)[A-Za-z0-9_-]{8,}/g;
const causeSignedToken = /\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}/g;

/**
 * Keeps of each URL its scheme, host and path, turns control characters into
 * spaces, and cuts the text at 1,024 UTF-8 bytes. The Go library's shapeCause
 * is the same function; test-support/cause-shaping.json holds the rows both
 * are tested with.
 */
export function shapeCause(text: string): string {
  const shaped = text.replace(causeUrlPattern, shapeCauseUrl).replace(/[\x00-\x1f\x7f]/g, " ")
    .replace(causeAssignedSecret, "$1$2[REDACTED]").replace(causeSchemeSecret, "$1 [REDACTED]")
    .replace(causePrefixedSecret, "$1[REDACTED]").replace(causeSignedToken, "[REDACTED]");
  const bytes = Buffer.from(shaped, "utf8");
  if (bytes.length <= causeLimitBytes) return shaped;
  let end = causeLimitBytes;
  while (end > 0 && ((bytes[end] as number) & 0xc0) === 0x80) end--;
  return `${bytes.subarray(0, end).toString("utf8")}[TRUNCATED]`;
}

function shapeCauseUrl(raw: string): string {
  let trimmed = raw.replace(/[.,;:!?)\]}]+$/, "");
  if (trimmed.split("[").length > trimmed.split("]").length && raw[trimmed.length] === "]") trimmed = raw.slice(0, trimmed.length + 1);
  const separator = trimmed.indexOf("://");
  const scheme = trimmed.slice(0, separator);
  const rest = trimmed.slice(separator + 3);
  const authorityEnd = firstIndexOf(rest, "/?#");
  const authority = rest.slice(0, authorityEnd);
  const host = authority.slice(authority.lastIndexOf("@") + 1);
  if (!causeUrlHostPattern.test(host)) return `${scheme}://[REDACTED]${raw.slice(trimmed.length)}`;
  const tail = rest.slice(authorityEnd);
  return `${scheme}://${host}${tail.slice(0, firstIndexOf(tail, "?#"))}${raw.slice(trimmed.length)}`;
}

function firstIndexOf(text: string, chars: string): number {
  for (let i = 0; i < text.length; i++) if (chars.includes(text[i] as string)) return i;
  return text.length;
}

export const semanticErrorOutcome: unique symbol = Symbol("tetral.semantic-error-outcome");
export const failureCauseText: unique symbol = Symbol("tetral.failure-cause-text");

export type TetralSemanticErrorFields = {
  readonly [semanticErrorOutcome]: true;
  readonly [failureCauseText]: string;
  readonly "error.code": string;
};

export function semanticErrorFields(input: {
  readonly errorCode: string;
  readonly cause: FailureCause;
}): TetralSemanticErrorFields {
  return {
    [semanticErrorOutcome]: true,
    [failureCauseText]: input.cause.text,
    "error.code": input.errorCode,
  };
}
