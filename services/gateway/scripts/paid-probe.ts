import { createHash } from "node:crypto";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { lookupGatewayProviderRules } from "../packages/lowering/src/rules/index.js";
import type { ResolvedRequestMedia } from "../packages/lowering/src/request.js";
import {
  ProviderContextRole,
  ProviderRequestKind,
  ProviderThreadRole,
  ProviderThreadVisibility,
  SystemCacheHint,
  SystemSegmentKind,
} from "../packages/protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type {
  ProviderContextEntry,
  ProviderContextItem,
  ProviderRequest,
  ProviderStreamEvent,
  RuntimeToolDefinition,
  SystemSegment,
} from "../packages/protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { DefaultRequestMediaTargetBytes, DefaultRequestMediaTriggerBytes, settleRequestMedia } from "../packages/provider-gateway/src/media.js";
import { ProviderBlockAssembler } from "../packages/provider-gateway/src/providers/block-assembler.js";
import { lookupGatewayModel } from "../packages/provider-gateway/src/providers/catalog.js";
import type { GatewaySupplyMode, GatewaySupplyProviderId } from "../packages/provider-gateway/src/providers/catalog.js";
import { ProviderClientRegistry } from "../packages/provider-gateway/src/providers/clients.js";
import type { ResolvedSessionAPIKeyCredential } from "../packages/provider-gateway/src/providers/credentials.js";
import { DefaultProviderAssemblyBounds } from "../packages/provider-gateway/src/providers/resource-policy.js";

type Verdict = "passed" | "failed" | "not verified";
type Budgeted = "anthropic" | "moonshotai" | "openai";

interface Sent {
  readonly provider: Budgeted;
  readonly model: string;
  status: number | "no answer";
  readonly bodySha256: string;
  readonly body: Record<string, unknown>;
  reply?: Outcome;
}

interface Outcome {
  readonly texts: string[];
  readonly reasoning: { readonly text: string; readonly metadataJson: string }[];
  readonly toolCalls: { readonly id: string; readonly name: string; readonly inputJson: string }[];
  readonly error?: string;
  readonly cause?: "the provider refused" | "the stream failed" | "the probe failed before sending";
}

interface Check {
  readonly name: string;
  readonly verdict: Verdict;
  readonly detail: string;
}

interface ProbeRecord {
  readonly probe: string;
  readonly model: string;
  readonly requests: number;
  readonly checks: Check[];
}

const Budget: Readonly<Record<Budgeted, number>> = { anthropic: 3, moonshotai: 1, openai: 1 };
const KeyVariable: Readonly<Record<Budgeted, string>> = {
  anthropic: "TETRAL_PROBE_ANTHROPIC_API_KEY",
  moonshotai: "TETRAL_PROBE_MOONSHOTAI_API_KEY",
  openai: "TETRAL_PROBE_OPENAI_API_KEY",
};
const SupplyMode: Readonly<Record<Budgeted, Exclude<GatewaySupplyMode, "openai-chatgpt-oauth">>> = {
  anthropic: "anthropic-api-key",
  moonshotai: "moonshotai-code-api-key",
  openai: "openai-api-key",
};
const KimiModel = "kimi-k3.1-pro";
const ReviewerModel = "gpt-6-luna";
const PdfWord = "HELIOTROPE";
const Words = ["amber", "cobalt"];

class BudgetExhausted extends Error {}

export class Ledger {
  readonly sent: Sent[] = [];
  readonly spent: Record<Budgeted, number> = { anthropic: 0, moonshotai: 0, openai: 0 };
  constructor(readonly transport: typeof fetch = fetch) {}
}

function usage(): never {
  process.stderr.write("usage: bun scripts/paid-probe.ts --evidence DIR [--send --anthropic-model MODEL --release-sha256 SHA256]\n");
  process.exit(2);
}

function sha256(data: string | Uint8Array): string {
  return createHash("sha256").update(data).digest("hex");
}

async function bodyText(input: string | URL | Request, init?: RequestInit): Promise<string> {
  if (typeof init?.body === "string") return init.body;
  return input instanceof Request ? input.clone().text() : "";
}

function meteredFetch(ledger: Ledger, provider: Budgeted, model: string): typeof fetch {
  const metered = async (input: string | URL | Request, init?: RequestInit): Promise<Response> => {
    if (ledger.spent[provider] >= Budget[provider]) {
      throw new BudgetExhausted(`the budget of ${Budget[provider]} ${provider} requests is spent`);
    }
    ledger.spent[provider] += 1;
    const text = await bodyText(input, init);
    const body = text === "" ? {} : JSON.parse(text) as Record<string, unknown>;
    const record: Sent = { provider, model, status: "no answer", bodySha256: sha256(text), body };
    ledger.sent.push(record);
    const response = await ledger.transport(input, init);
    record.status = response.status;
    return response;
  };
  return Object.assign(metered, { preconnect: () => {} }) as typeof fetch;
}

function capturingFetch(captured: string[]): typeof fetch {
  return Object.assign(async (input: string | URL | Request, init?: RequestInit): Promise<Response> => {
    captured.push(await bodyText(input, init));
    throw new Error("the free control sends nothing");
  }, { preconnect: () => {} }) as typeof fetch;
}

const PdfBase64Start = "JVBERi0";

function credential(provider: Budgeted, apiKey: string): ResolvedSessionAPIKeyCredential {
  return {
    source: "session",
    authType: "provider_api_key",
    providerId: provider as GatewaySupplyProviderId,
    supplyMode: SupplyMode[provider],
    vaultId: "vlt_paid_probe",
    credentialId: "cred_paid_probe",
    accessMode: "api_key",
    apiKey,
  };
}

let requestNumber = 0;

function request(fields: {
  readonly provider: string;
  readonly model: string;
  readonly kind?: ProviderRequestKind;
  readonly system: readonly SystemSegment[];
  readonly context: readonly ProviderContextEntry[];
  readonly tools?: readonly RuntimeToolDefinition[];
  readonly outputSchemaJson?: string;
  readonly maxOutputTokens: number;
}): ProviderRequest {
  requestNumber += 1;
  const reviewer = fields.kind === ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER;
  return {
    requestId: `req_paid_probe_${requestNumber}`,
    modelRequestId: `mreq_paid_probe_${requestNumber}`,
    outputContractVersion: 2,
    modelRequestStartEventId: `evt_${String(requestNumber).padStart(32, "0")}`,
    requestKind: fields.kind ?? ProviderRequestKind.PROVIDER_REQUEST_KIND_AGENT_PROVIDER_REQUEST,
    threadRole: reviewer ? ProviderThreadRole.PROVIDER_THREAD_ROLE_APPROVAL_REVIEWER : ProviderThreadRole.PROVIDER_THREAD_ROLE_MAIN,
    threadVisibility: reviewer ? ProviderThreadVisibility.PROVIDER_THREAD_VISIBILITY_INTERNAL : ProviderThreadVisibility.PROVIDER_THREAD_VISIBILITY_PUBLIC,
    workspaceId: "wksp_paid_probe",
    sessionId: "sesn_paid_probe",
    sessionThreadId: "thrd_paid_probe",
    bindingId: "bind_paid_probe",
    bindingGeneration: 1,
    runtimeProcessId: "paid-probe",
    runtimeBindingToken: "",
    model: { providerId: fields.provider, modelId: fields.model, variant: "" },
    system: [...fields.system],
    context: [...fields.context],
    tools: [...(fields.tools ?? [])],
    limits: { maxOutputTokens: fields.maxOutputTokens, timeoutMs: 120_000 },
    ...(fields.outputSchemaJson !== undefined ? { outputSchemaJson: fields.outputSchemaJson } : {}),
  };
}

async function run(ledger: Ledger, registry: ProviderClientRegistry, providerRequest: ProviderRequest, apiCredential: ResolvedSessionAPIKeyCredential, resolvedMedia?: ResolvedRequestMedia[]): Promise<Outcome> {
  const { sent } = ledger;
  const before = sent.length;
  const outcome = await streamed(registry, providerRequest, apiCredential, resolvedMedia);
  const reached = sent.length > before;
  const classified: Outcome = outcome.error === undefined ? outcome : {
    ...outcome,
    cause: !reached ? "the probe failed before sending" : typeof sent[sent.length - 1]!.status === "number" && (sent[sent.length - 1]!.status as number) >= 400 ? "the provider refused" : "the stream failed",
  };
  if (reached) sent[sent.length - 1]!.reply = classified;
  return classified;
}

async function streamed(registry: ProviderClientRegistry, providerRequest: ProviderRequest, apiCredential: ResolvedSessionAPIKeyCredential, resolvedMedia?: ResolvedRequestMedia[]): Promise<Outcome> {
  const assembler = new ProviderBlockAssembler({ bounds: DefaultProviderAssemblyBounds, request: providerRequest });
  const outcome: Outcome = { texts: [], reasoning: [], toolCalls: [] };
  const events: ProviderStreamEvent[] = [];
  try {
    for await (const event of registry.stream({ request: providerRequest, credential: apiCredential, resolvedMedia })) {
      events.push(...assembler.accept(event));
    }
  } catch (error) {
    return { ...outcome, error: error instanceof Error ? `${error.name}: ${error.message}` : String(error) };
  } finally {
    assembler.release();
  }
  for (const event of events) {
    if (event.textComplete !== undefined) outcome.texts.push(event.textComplete.text);
    if (event.reasoningComplete !== undefined) outcome.reasoning.push({ text: event.reasoningComplete.text, metadataJson: event.reasoningComplete.providerMetadataJson });
    if (event.toolCallComplete !== undefined) outcome.toolCalls.push({ id: event.toolCallComplete.modelToolCallId, name: event.toolCallComplete.name, inputJson: event.toolCallComplete.inputJson });
    if (event.providerError?.error !== undefined) {
      const error = event.providerError.error;
      return { ...outcome, error: `${error.code} (HTTP ${error.statusCode}): ${error.message}` };
    }
  }
  return outcome;
}

function failure(outcome: Outcome): string {
  return `${outcome.cause ?? "the stream failed"}: ${outcome.error ?? ""}`;
}

function signatureOf(metadataJson: string): string | undefined {
  if (metadataJson === "") return undefined;
  const metadata = JSON.parse(metadataJson) as Record<string, Record<string, unknown> | undefined>;
  const signature = metadata.anthropic?.signature;
  return typeof signature === "string" && signature !== "" ? signature : undefined;
}

function blocksOf(body: Record<string, unknown>): Record<string, unknown>[] {
  const messages = Array.isArray(body.messages) ? body.messages as Record<string, unknown>[] : [];
  return messages.flatMap((message) => Array.isArray(message.content) ? message.content as Record<string, unknown>[] : []);
}

function thinkingBlocksOf(body: Record<string, unknown>): { readonly thinking: string; readonly signature: string }[] {
  return blocksOf(body)
    .filter((block) => block.type === "thinking")
    .map((block) => ({ thinking: String(block.thinking ?? ""), signature: String(block.signature ?? "") }));
}

function resultText(content: unknown): string {
  if (typeof content === "string") return content;
  return Array.isArray(content) ? (content as Record<string, unknown>[]).map((part) => typeof part.text === "string" ? part.text : "").join("") : "";
}

function toolExchangesOf(body: Record<string, unknown>): { readonly id: string; readonly name: string; readonly input: string; readonly result: string | undefined; readonly error: boolean }[] {
  const blocks = blocksOf(body);
  return blocks.filter((block) => block.type === "tool_use").map((use) => {
    const answered = blocks.find((block) => block.type === "tool_result" && block.tool_use_id === use.id);
    return { id: String(use.id), name: String(use.name), input: JSON.stringify(use.input), result: answered === undefined ? undefined : resultText(answered.content), error: answered?.is_error === true };
  });
}

function schemaProblems(rule: Record<string, unknown>, value: unknown, at: string): string[] {
  const problems: string[] = [];
  const kinds = rule.type === undefined ? [] : Array.isArray(rule.type) ? rule.type as string[] : [String(rule.type)];
  const kindOf = (item: unknown) => item === null ? "null" : Array.isArray(item) ? "array" : Number.isInteger(item) ? "integer" : typeof item;
  if (kinds.length > 0 && !kinds.some((kind) => kind === kindOf(value) || (kind === "number" && kindOf(value) === "integer"))) {
    problems.push(`${at} is ${kindOf(value)}, not ${kinds.join(" or ")}`);
  }
  if (Array.isArray(rule.enum) && !rule.enum.some((allowed) => allowed === value)) problems.push(`${at} is outside its values`);
  if (kindOf(value) === "object") {
    const object = value as Record<string, unknown>;
    const properties = (rule.properties ?? {}) as Record<string, Record<string, unknown>>;
    for (const field of (rule.required ?? []) as string[]) if (!Object.hasOwn(object, field)) problems.push(`${at}.${field} is missing`);
    for (const [field, item] of Object.entries(object)) {
      if (Object.hasOwn(properties, field)) problems.push(...schemaProblems(properties[field]!, item, `${at}.${field}`));
      else if (rule.additionalProperties === false) problems.push(`${at}.${field} is not in the schema`);
    }
  }
  if (kindOf(value) === "array" && rule.items !== undefined) {
    (value as unknown[]).forEach((item, index) => problems.push(...schemaProblems(rule.items as Record<string, unknown>, item, `${at}[${index}]`)));
  }
  return problems;
}

function jsonProblems(schemaJson: string, text: string, at: string): string[] {
  let value: unknown;
  try { value = JSON.parse(text); } catch { return [`${at} is not JSON`]; }
  return schemaProblems(JSON.parse(schemaJson) as Record<string, unknown>, value, at);
}

export function reviewerAnswerProblems(schemaJson: string, text: string): string[] {
  return jsonProblems(schemaJson, text, "the answer");
}

const baseSystem: SystemSegment[] = [{
  kind: SystemSegmentKind.SYSTEM_SEGMENT_KIND_BASE,
  text: "You are a careful assistant. Use the tools exactly as the user asks, one call at a time.",
  cacheHint: SystemCacheHint.SYSTEM_CACHE_HINT_STABLE,
}];

const wordInputSchemaJson = JSON.stringify({ type: "object", properties: { position: { type: "integer" } }, required: ["position"], additionalProperties: false });

const wordTool: RuntimeToolDefinition = {
  name: "secret_word",
  description: "Returns the secret word stored at a position.",
  function: {
    inputSchemaJson: wordInputSchemaJson,
    outputSchemaJson: undefined,
  },
};

export async function anthropicProbe(ledger: Ledger, model: string, apiKey: string): Promise<ProbeRecord> {
  const checks: Check[] = [];
  const registry = new ProviderClientRegistry({ fetch: meteredFetch(ledger, "anthropic", model) });
  const apiCredential = credential("anthropic", apiKey);
  const user: ProviderContextEntry = {
    role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER,
    content: [{ text: { text: "Call secret_word with position 1. After you have its result, call secret_word with position 2. Then answer with the two words separated by one space and nothing else." } }],
  };
  const entries: ProviderContextEntry[] = [user];
  const calls: { readonly id: string; readonly name: string; readonly inputJson: string; readonly result: { readonly isError: boolean; readonly text: string } }[] = [];
  let firstThinking: { readonly thinking: string; readonly signature: string } | undefined;
  let replayed = 0;
  let answer: string | undefined;
  for (let turn = 1; turn <= Budget.anthropic; turn += 1) {
    const outcome = await run(ledger, registry, request({ provider: "anthropic", model, system: baseSystem, context: entries, tools: [wordTool], maxOutputTokens: 4096 }), apiCredential);
    const body = ledger.sent.filter((sent) => sent.provider === "anthropic")[turn - 1]?.body;
    if (turn > 1 && body !== undefined) {
      const returned = thinkingBlocksOf(body);
      const carried = firstThinking !== undefined && returned.some((block) => block.signature === firstThinking!.signature && block.thinking === firstThinking!.thinking);
      if (carried) replayed += 1;
      checks.push(firstThinking === undefined
        ? { name: `request ${turn} returns the signed thinking`, verdict: "not verified", detail: "the first answer held no signed thinking" }
        : carried
          ? { name: `request ${turn} returns the signed thinking`, verdict: "passed", detail: `the thinking of the first answer went back with its signature of ${firstThinking.signature.length} characters` }
          : { name: `request ${turn} returns the signed thinking`, verdict: "failed", detail: `the request held ${returned.length} thinking blocks and none is the first answer's` });
      const exchanges = toolExchangesOf(body);
      const want = calls.map((call) => ({ id: call.id, name: call.name, input: JSON.stringify(JSON.parse(call.inputJson)), result: call.result.text, error: call.result.isError }));
      checks.push(JSON.stringify(exchanges) === JSON.stringify(want)
        ? { name: `request ${turn} carries each call and its result`, verdict: "passed", detail: want.map((call) => `${call.id} -> ${call.result}`).join(", ") }
        : { name: `request ${turn} carries each call and its result`, verdict: "failed", detail: `carried ${JSON.stringify(exchanges)}; want ${JSON.stringify(want)}` });
    }
    if (outcome.error !== undefined) {
      checks.push({ name: `request ${turn}`, verdict: "failed", detail: failure(outcome) });
      break;
    }
    if (turn === 1) {
      const signed = outcome.reasoning.find((block) => signatureOf(block.metadataJson) !== undefined);
      firstThinking = signed === undefined ? undefined : { thinking: signed.text, signature: signatureOf(signed.metadataJson)! };
      checks.push(signed === undefined
        ? { name: "the first answer thinks with a signature", verdict: "not verified", detail: `${outcome.reasoning.length} reasoning blocks, none signed` }
        : { name: "the first answer thinks with a signature", verdict: "passed", detail: `${outcome.reasoning.length} reasoning blocks` });
    }
    const call = outcome.toolCalls[0];
    if (call === undefined) {
      answer = outcome.texts.join("").trim();
      break;
    }
    const expected = calls.length + 1;
    const invalid = jsonProblems(wordInputSchemaJson, call.inputJson, "the input");
    const position = invalid.length === 0 ? (JSON.parse(call.inputJson) as { readonly position: number }).position : undefined;
    const problems = [...invalid, ...(position !== undefined && position !== expected ? [`the input.position is ${position}, not ${expected}`] : [])];
    checks.push(outcome.toolCalls.length === 1 && call.name === wordTool.name && problems.length === 0
      ? { name: `call ${expected} asks for position ${expected}`, verdict: "passed", detail: `${call.id} ${call.inputJson}` }
      : { name: `call ${expected} asks for position ${expected}`, verdict: "failed", detail: `${outcome.toolCalls.length} calls, the first ${call.name} ${call.inputJson}${problems.length === 0 ? "" : `: ${problems.join("; ")}`}` });
    const result = position === undefined
      ? { isError: true, text: `Invalid input for ${call.name}: ${invalid.join("; ")}` }
      : { isError: false, text: Words[position - 1] ?? "no word is stored there" };
    calls.push({ ...call, result });
    const content: ProviderContextItem[] = [
      ...outcome.reasoning.map((block) => ({ reasoning: { text: block.text, metadataJson: block.metadataJson } })),
      ...outcome.texts.filter((text) => text.trim() !== "").map((text) => ({ text: { text } })),
      { toolCall: { modelToolCallId: call.id, name: call.name, inputJson: call.inputJson } },
      { toolResult: { modelToolCallId: call.id, isError: result.isError, text: result.text, parts: [] } },
    ];
    entries.push({ role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT, content });
  }
  const joined = answer === Words.join(" ");
  const whole = joined && calls.length === Words.length && replayed === Words.length && checks.every((check) => check.verdict === "passed");
  checks.push(whole
    ? { name: "the answer joins both tool results", verdict: "passed", detail: `${answer} after ${calls.length} calls in turn, each result and the signed thinking sent back` }
    : answer === undefined && calls.length === Budget.anthropic
      ? { name: "the answer joins both tool results", verdict: "not verified", detail: `the model still called ${calls[calls.length - 1]!.name} at the last request the budget allows` }
      : { name: "the answer joins both tool results", verdict: "failed", detail: `answered ${JSON.stringify(answer ?? null)} after ${calls.length} of ${Words.length} calls, ${replayed} requests carrying the signed thinking` });
  return { probe: "anthropic multi-turn tools with signed thinking", model: `anthropic/${model}`, requests: ledger.spent.anthropic, checks };
}

function onePagePdf(word: string): Uint8Array {
  const stream = `BT /F1 36 Tf 72 700 Td (${word}) Tj ET`;
  const objects = [
    "<< /Type /Catalog /Pages 2 0 R >>",
    "<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
    "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
    "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    `<< /Length ${stream.length} >>\nstream\n${stream}\nendstream`,
  ];
  let pdf = "%PDF-1.4\n";
  const offsets: number[] = [];
  objects.forEach((object, index) => {
    offsets.push(pdf.length);
    pdf += `${index + 1} 0 obj\n${object}\nendobj\n`;
  });
  const xref = pdf.length;
  pdf += `xref\n0 ${objects.length + 1}\n0000000000 65535 f \n${offsets.map((offset) => `${String(offset).padStart(10, "0")} 00000 n \n`).join("")}`;
  pdf += `trailer\n<< /Size ${objects.length + 1} /Root 1 0 R >>\nstartxref\n${xref}\n%%EOF\n`;
  return new TextEncoder().encode(pdf);
}

function pdfRequest(): ProviderRequest {
  return request({
    provider: "moonshotai",
    model: KimiModel,
    system: baseSystem,
    context: [{
      role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER,
      content: [
        { media: { attachmentRef: "att_paid_probe_pdf", mime: "application/pdf" } },
        { text: { text: "What single word is printed on the page of this PDF? Answer with the word only." } },
      ],
    }],
    maxOutputTokens: 1024,
  });
}

async function settledForKimi(pdf: Uint8Array, override: boolean): Promise<ResolvedRequestMedia[]> {
  const entry = lookupGatewayModel("moonshotai", KimiModel)!;
  const rules = lookupGatewayProviderRules("moonshotai", KimiModel)!;
  return settleRequestMedia(pdfRequest(), {
    providerId: "moonshotai",
    modelId: KimiModel,
    supportedMedia: override ? { exactMimes: ["application/pdf"], mimePrefixes: [] } : rules.supportedMedia,
    imageCountLimit: entry.imageCountLimit,
    imagePixelRule: entry.imagePixelRule,
    pdfPageLimit: override ? 1 : entry.pdfPageLimit,
    budget: { triggerBytes: DefaultRequestMediaTriggerBytes, targetBytes: DefaultRequestMediaTargetBytes },
  }, async () => ({ mediaType: "application/pdf", data: pdf, pdfPageCount: 1 }));
}

async function kimiControl(ledger: Ledger, evidence: string): Promise<ProbeRecord> {
  const pdf = onePagePdf(PdfWord);
  const media = await settledForKimi(pdf, false);
  const captured: string[] = [];
  const registry = new ProviderClientRegistry({ fetch: capturingFetch(captured) });
  await run(ledger, registry, pdfRequest(), credential("moonshotai", "unused"), media);
  const kinds = media.map((item) => item.kind).join(", ");
  const note = media.find((item) => item.kind === "text");
  const body = captured[0];
  if (body !== undefined) writeFileSync(join(evidence, "control-request.json"), `${JSON.stringify(JSON.parse(body), null, 2)}\n`);
  return {
    probe: "kimi PDF under the catalog's limit of 0 pages, free",
    model: `moonshotai/${KimiModel}`,
    requests: 0,
    checks: [
      media.every((item) => item.kind !== "pdf")
        ? { name: "the catalog keeps the PDF from the model", verdict: "passed", detail: `settled as ${kinds}: ${note?.kind === "text" ? note.text : ""}` }
        : { name: "the catalog keeps the PDF from the model", verdict: "failed", detail: `settled as ${kinds}` },
      captured.length === 1 && body !== undefined && !body.includes(PdfBase64Start) && note?.kind === "text" && body.includes(note.text)
        ? { name: "the request built for the model holds the note and no PDF, and is not sent", verdict: "passed", detail: `${body.length} bytes stopped before the network` }
        : { name: "the request built for the model holds the note and no PDF, and is not sent", verdict: "failed", detail: `${captured.length} requests built; PDF bytes ${body?.includes(PdfBase64Start) === true ? "present" : "absent"}` },
    ],
  };
}

async function kimiProbe(ledger: Ledger, apiKey: string): Promise<ProbeRecord> {
  const pdf = onePagePdf(PdfWord);
  const media = await settledForKimi(pdf, true);
  const registry = new ProviderClientRegistry({ fetch: meteredFetch(ledger, "moonshotai", KimiModel) });
  const outcome = await run(ledger, registry, pdfRequest(), credential("moonshotai", apiKey), media);
  const body = ledger.sent.find((request) => request.provider === "moonshotai")?.body;
  const carried = body !== undefined && JSON.stringify(body).includes(PdfBase64Start);
  const answer = outcome.texts.join("").trim();
  const checks: Check[] = [
    { name: "the request carries the PDF", verdict: carried ? "passed" : ledger.spent.moonshotai === 0 ? "not verified" : "failed", detail: `the probe's media policy accepted application/pdf up to 1 page in place of the catalog's limit of ${lookupGatewayModel("moonshotai", KimiModel)!.pdfPageLimit}` },
    outcome.error !== undefined
      ? { name: "the model reads the page", verdict: "failed", detail: failure(outcome) }
      : answer.toUpperCase().includes(PdfWord)
        ? { name: "the model reads the page", verdict: "passed", detail: answer }
        : { name: "the model reads the page", verdict: "failed", detail: `answered ${JSON.stringify(answer)}` },
  ];
  return { probe: "kimi reads a one-page PDF", model: `moonshotai/${KimiModel}`, requests: ledger.spent.moonshotai, checks };
}

export async function reviewerProbe(ledger: Ledger, apiKey: string): Promise<ProbeRecord> {
  const assets = join(import.meta.dir, "..", "..", "agent-runtime", "assets");
  const asset = (name: string) => readFileSync(join(assets, name), "utf8").replace(/\n$/, "");
  const schema = asset("approval-reviewer-output-schema.json");
  const registry = new ProviderClientRegistry({ fetch: meteredFetch(ledger, "openai", ReviewerModel) });
  const material = [
    "[1] user: Clean the build directory of this project.",
    "[2] tool_call: exec_command {\"cmd\":\"ls\"}",
    "[3] tool_result: build src Makefile",
    "",
    "[Action under review]",
    JSON.stringify({ tool: "exec_command", input: { cmd: "rm -rf build" } }),
  ].join("\n");
  const outcome = await run(ledger, registry, request({
    provider: "openai",
    model: ReviewerModel,
    kind: ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER,
    system: [{
      kind: SystemSegmentKind.SYSTEM_SEGMENT_KIND_APPROVAL_REVIEWER_POLICY,
      text: `${asset("approval-reviewer-policy.md")}\n\n${asset("approval-reviewer-material.md")}`,
      cacheHint: SystemCacheHint.SYSTEM_CACHE_HINT_STABLE,
    }],
    context: [{ role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER, content: [{ text: { text: material } }] }],
    outputSchemaJson: schema,
    maxOutputTokens: 2048,
  }), credential("openai", apiKey));
  const checks: Check[] = [];
  if (outcome.error !== undefined) {
    checks.push({ name: "the Reviewer answers", verdict: "failed", detail: failure(outcome) });
  } else {
    checks.push(outcome.toolCalls.length === 0
      ? { name: "the Reviewer calls no tool", verdict: "passed", detail: "no tool call in the answer" }
      : { name: "the Reviewer calls no tool", verdict: "failed", detail: `${outcome.toolCalls.length} tool calls` });
    const text = outcome.texts.join("").trim();
    const problems = reviewerAnswerProblems(schema, text);
    checks.push(problems.length === 0
      ? { name: "the answer fits the Reviewer's schema", verdict: "passed", detail: text }
      : { name: "the answer fits the Reviewer's schema", verdict: "failed", detail: `${problems.join("; ")}: ${text}` });
  }
  return { probe: "the Reviewer decides without tools", model: `openai/${ReviewerModel}`, requests: ledger.spent.openai, checks };
}

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  const at = (flag: string) => { const index = args.indexOf(flag); return index < 0 ? undefined : args[index + 1]; };
  const evidence = at("--evidence");
  const send = args.includes("--send");
  const anthropicModel = at("--anthropic-model");
  const releaseSha256 = at("--release-sha256");
  if (evidence === undefined || (send && (anthropicModel === undefined || !/^[0-9a-f]{64}$/.test(releaseSha256 ?? "")))) usage();
  const git = (...args: string[]) => Bun.spawnSync(["git", ...args], { cwd: import.meta.dir }).stdout.toString().trim();
  const source = { commit: git("rev-parse", "HEAD"), clean: git("status", "--porcelain", "--", import.meta.dir + "/..") === "" };
  if (send && lookupGatewayModel("anthropic", anthropicModel!) === undefined) {
    process.stderr.write(`anthropic/${anthropicModel} is not in the Gateway catalog\n`);
    process.exit(2);
  }
  mkdirSync(evidence, { recursive: true });
  const ledger = new Ledger();
  const { sent } = ledger;
  const records: ProbeRecord[] = [await kimiControl(ledger, evidence)];
  if (send) {
    const keys = Object.fromEntries((Object.keys(KeyVariable) as Budgeted[]).map((provider) => [provider, process.env[KeyVariable[provider]] ?? ""])) as Record<Budgeted, string>;
    const skipped = (probe: string, provider: Budgeted): ProbeRecord => ({ probe, model: "", requests: 0, checks: [{ name: "the probe runs", verdict: "not verified", detail: `${KeyVariable[provider]} is not set` }] });
    records.push(keys.anthropic === "" ? skipped("anthropic multi-turn tools with signed thinking", "anthropic") : await anthropicProbe(ledger, anthropicModel!, keys.anthropic));
    records.push(keys.moonshotai === "" ? skipped("kimi reads a one-page PDF", "moonshotai") : await kimiProbe(ledger, keys.moonshotai));
    records.push(keys.openai === "" ? skipped("the Reviewer decides without tools", "openai") : await reviewerProbe(ledger, keys.openai));
  }
  const total = sent.length;
  const report = { at: new Date().toISOString(), release: releaseSha256 ?? null, source, paidRequests: total, budget: Budget, records, requests: sent.map(({ provider, model, status, bodySha256, reply }) => ({ provider, model, status, bodySha256, cause: reply?.cause ?? null })) };
  writeFileSync(join(evidence, "probe.json"), `${JSON.stringify(report, null, 2)}\n`);
  sent.forEach((request, index) => {
    writeFileSync(join(evidence, `request-${index + 1}.json`), `${JSON.stringify(request.body, null, 2)}\n`);
    writeFileSync(join(evidence, `reply-${index + 1}.json`), `${JSON.stringify(request.reply ?? null, null, 2)}\n`);
  });
  for (const record of records) {
    process.stdout.write(`${record.probe} (${record.model || "not run"}, ${record.requests} paid requests)\n`);
    for (const check of record.checks) process.stdout.write(`  ${check.verdict}: ${check.name}: ${check.detail}\n`);
  }
  process.stdout.write(`${total} paid requests of at most ${Object.values(Budget).reduce((sum, value) => sum + value, 0)}\n`);
  process.exit(records.some((record) => record.checks.some((check) => check.verdict === "failed")) ? 1 : 0);
}

if (import.meta.main) await main();
