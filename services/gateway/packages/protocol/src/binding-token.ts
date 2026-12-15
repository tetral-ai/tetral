import { createHmac, timingSafeEqual } from "node:crypto";

export interface RuntimeBindingRequestIdentity {
  readonly workspaceId: string;
  readonly sessionId: string;
  readonly sessionThreadId: string;
  readonly bindingId: string;
  readonly bindingGeneration: number;
  readonly runtimeProcessId: string;
}

export interface RuntimeBindingTokenVerifier {
  verify(input: {
    readonly request: RuntimeBindingRequestIdentity;
    readonly runtimeBindingToken: string;
    readonly runtimeId: string;
  }): boolean;
}

export interface RuntimeBindingTokenVerifierOptions {
  readonly hmacKey: string;
  readonly now?: () => Date;
}

interface RuntimeBindingTokenPayload {
  readonly v: number;
  readonly workspace_id: string;
  readonly session_id: string;
  readonly session_thread_id: string;
  readonly binding_id: string;
  readonly binding_generation: number;
  readonly runtime_id: string;
  readonly runtime_process_id: string;
  readonly exp: number;
}

export function createRuntimeBindingTokenVerifier(options: RuntimeBindingTokenVerifierOptions): RuntimeBindingTokenVerifier {
  if (options.hmacKey.length < 32) {
    throw new Error("runtime binding token verifier is unavailable");
  }
  const now = options.now ?? (() => new Date());
  return {
    verify: ({ request, runtimeBindingToken, runtimeId }) =>
      verifyRuntimeBindingToken({
        request,
        runtimeBindingToken,
        runtimeId,
        hmacKey: options.hmacKey,
        now: now(),
      }),
  };
}

function verifyRuntimeBindingToken(input: {
  readonly request: RuntimeBindingRequestIdentity;
  readonly runtimeBindingToken: string;
  readonly runtimeId: string;
  readonly hmacKey: string;
  readonly now: Date;
}): boolean {
  if (input.runtimeId === "" || !input.request.runtimeProcessId) {
    return false;
  }
  const [prefix, payloadPart, signaturePart, extra] = input.runtimeBindingToken.split(".");
  if (prefix !== "rtbt_v1" || payloadPart === undefined || signaturePart === undefined || extra !== undefined) {
    return false;
  }
  if (!signatureMatches(payloadPart, signaturePart, input.hmacKey)) {
    return false;
  }
  const payload = decodePayload(payloadPart);
  if (payload === undefined || payload.v !== 1 || payload.exp <= Math.floor(input.now.getTime() / 1000)) {
    return false;
  }
  return payload.workspace_id === input.request.workspaceId &&
    payload.session_id === input.request.sessionId &&
    payload.session_thread_id === input.request.sessionThreadId &&
    payload.binding_id === input.request.bindingId &&
    payload.binding_generation === input.request.bindingGeneration &&
    payload.runtime_id === input.runtimeId &&
    payload.runtime_process_id === input.request.runtimeProcessId;
}

function signatureMatches(payloadPart: string, signaturePart: string, hmacKey: string): boolean {
  const expected = Buffer.from(createHmac("sha256", hmacKey).update(payloadPart).digest("base64url"), "utf8");
  const actual = Buffer.from(signaturePart, "utf8");
  return actual.length === expected.length && timingSafeEqual(actual, expected);
}

function decodePayload(payloadPart: string): RuntimeBindingTokenPayload | undefined {
  try {
    const parsed = JSON.parse(Buffer.from(payloadPart, "base64url").toString("utf8")) as Partial<RuntimeBindingTokenPayload>;
    if (
      parsed.v !== 1 ||
      typeof parsed.workspace_id !== "string" ||
      typeof parsed.session_id !== "string" ||
      typeof parsed.session_thread_id !== "string" ||
      typeof parsed.binding_id !== "string" ||
      typeof parsed.binding_generation !== "number" ||
      typeof parsed.runtime_id !== "string" ||
      typeof parsed.runtime_process_id !== "string" || parsed.runtime_process_id.length === 0 ||
      typeof parsed.exp !== "number"
    ) {
      return undefined;
    }
    return parsed as RuntimeBindingTokenPayload;
  } catch {
    return undefined;
  }
}
