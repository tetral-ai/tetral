import { PreviewNatsEnvKeys, parsePreviewNatsConfig } from "./providers/preview-config.js";
import type { PreviewNatsConfig } from "./providers/preview-config.js";
import { LiveProviderEndpoints, ProviderEndpointsSetting } from "./providers/endpoints.js";
import { DefaultTurnAdmissionLimits } from "./admission.js";
import type { TurnAdmissionLimits } from "./admission.js";
import { DefaultProviderStreamLimits } from "./providers/stream-control.js";
import type { ProviderStreamLimits } from "./providers/stream-control.js";
import { DefaultRequestMediaTargetBytes, DefaultRequestMediaTriggerBytes, validRequestMediaBudget } from "./media.js";

export interface ProviderGatewayConfig {
  readonly grpcBindAddress: string;
  readonly turnAdmission: TurnAdmissionLimits;
  readonly streamLimits: ProviderStreamLimits;
  readonly requestMediaTriggerBytes: number;
  readonly requestMediaTargetBytes: number;
  readonly previewNats?: PreviewNatsConfig;
  readonly endpoints?: LiveProviderEndpoints;
  readonly roleToken: string;
  readonly rolePublicKey: string;
  readonly runtimeBindingTokenHMACKey: string;
  readonly vaultKeyHex: string;
  readonly agentControllerGrpcAddress: string;
  readonly drainTimeoutMs: number;
  readonly cancelJoinTimeoutMs: number;
}

export type ProviderGatewaySettings = Pick<ProviderGatewayConfig, "grpcBindAddress" | "turnAdmission" | "streamLimits" | "requestMediaTriggerBytes" | "requestMediaTargetBytes" | "previewNats" | "endpoints">;

export type ProviderGatewaySettingsResult =
  | { readonly ok: true; readonly settings: ProviderGatewaySettings }
  | { readonly ok: false; readonly problem: string };

export const ProviderGatewayEnvKeys = [
  ...PreviewNatsEnvKeys,
  "TETRAL_PROVIDER_GATEWAY_GRPC_ADDR",
  "TETRAL_PROVIDER_GATEWAY_MAX_CONCURRENT_TURNS",
  "TETRAL_PROVIDER_GATEWAY_MAX_QUEUED_TURNS",
  "TETRAL_PROVIDER_GATEWAY_MAX_QUEUED_BYTES",
  "TETRAL_PROVIDER_GATEWAY_MAX_QUEUE_WAIT_MS",
  "TETRAL_PROVIDER_GATEWAY_FIRST_EVENT_TIMEOUT_MS",
  "TETRAL_PROVIDER_GATEWAY_PROGRESS_TIMEOUT_MS",
  "TETRAL_GATEWAY_REQUEST_MEDIA_TRIGGER_BYTES",
  "TETRAL_GATEWAY_REQUEST_MEDIA_TARGET_BYTES",
  ProviderEndpointsSetting,
] as const;

const MaxTimerDelayMs = 2_147_483_647;

export function parseProviderGatewaySettings(env: Readonly<Record<string, string | undefined>>): ProviderGatewaySettingsResult {
  let previewNats: PreviewNatsConfig | undefined;
  try { previewNats = parsePreviewNatsConfig(env); }
  catch { return { ok: false, problem: "invalid provider gateway preview config" }; }
  const grpcBindAddress = env.TETRAL_PROVIDER_GATEWAY_GRPC_ADDR;
  if (grpcBindAddress === undefined || grpcBindAddress.length < 1 || grpcBindAddress.length > 512) {
    return { ok: false, problem: "invalid provider gateway config" };
  }
  const turnAdmission = parseTurnAdmission(env);
  if (turnAdmission === undefined) {
    return { ok: false, problem: "invalid provider gateway turn admission" };
  }
  const streamLimits = parseStreamLimits(env);
  if (streamLimits === undefined) {
    return {
      ok: false,
      problem: `invalid provider stream limits: TETRAL_PROVIDER_GATEWAY_FIRST_EVENT_TIMEOUT_MS and TETRAL_PROVIDER_GATEWAY_PROGRESS_TIMEOUT_MS are whole milliseconds from 1 to ${MaxTimerDelayMs}, and the second is not below the first`,
    };
  }
  const requestMediaTriggerBytes = parsePositiveInteger(env.TETRAL_GATEWAY_REQUEST_MEDIA_TRIGGER_BYTES, DefaultRequestMediaTriggerBytes);
  const requestMediaTargetBytes = parsePositiveInteger(env.TETRAL_GATEWAY_REQUEST_MEDIA_TARGET_BYTES, DefaultRequestMediaTargetBytes);
  if (
    requestMediaTriggerBytes === undefined ||
    requestMediaTargetBytes === undefined ||
    !validRequestMediaBudget({ triggerBytes: requestMediaTriggerBytes, targetBytes: requestMediaTargetBytes })
  ) {
    return { ok: false, problem: "invalid provider gateway request media budget" };
  }
  let endpoints: LiveProviderEndpoints;
  try { endpoints = new LiveProviderEndpoints(env[ProviderEndpointsSetting]); }
  catch { return { ok: false, problem: "invalid provider endpoints file" }; }
  return { ok: true, settings: { grpcBindAddress, turnAdmission, streamLimits, requestMediaTriggerBytes, requestMediaTargetBytes, endpoints, ...(previewNats === undefined ? {} : { previewNats }) } };
}

function parseTurnAdmission(env: Readonly<Record<string, string | undefined>>): TurnAdmissionLimits | undefined {
  const defaults = DefaultTurnAdmissionLimits;
  const maxConcurrentTurns = parsePositiveInteger(env.TETRAL_PROVIDER_GATEWAY_MAX_CONCURRENT_TURNS, defaults.maxConcurrentTurns);
  const maxQueuedTurns = env.TETRAL_PROVIDER_GATEWAY_MAX_QUEUED_TURNS === "0"
    ? 0
    : parsePositiveInteger(env.TETRAL_PROVIDER_GATEWAY_MAX_QUEUED_TURNS, defaults.maxQueuedTurns);
  const maxQueuedBytes = parsePositiveInteger(env.TETRAL_PROVIDER_GATEWAY_MAX_QUEUED_BYTES, defaults.maxQueuedBytes);
  const maxQueueWaitMs = parsePositiveInteger(env.TETRAL_PROVIDER_GATEWAY_MAX_QUEUE_WAIT_MS, defaults.maxQueueWaitMs);
  if (
    maxConcurrentTurns === undefined ||
    maxQueuedTurns === undefined ||
    maxQueuedBytes === undefined ||
    maxQueueWaitMs === undefined ||
    maxQueueWaitMs > MaxTimerDelayMs
  ) {
    return undefined;
  }
  return { maxConcurrentTurns, maxQueuedTurns, maxQueuedBytes, maxQueueWaitMs };
}

function parseStreamLimits(env: Readonly<Record<string, string | undefined>>): ProviderStreamLimits | undefined {
  const firstEventMs = parsePositiveInteger(env.TETRAL_PROVIDER_GATEWAY_FIRST_EVENT_TIMEOUT_MS, DefaultProviderStreamLimits.firstEventMs);
  const progressMs = parsePositiveInteger(env.TETRAL_PROVIDER_GATEWAY_PROGRESS_TIMEOUT_MS, DefaultProviderStreamLimits.progressMs);
  if (firstEventMs === undefined || progressMs === undefined || progressMs > MaxTimerDelayMs || progressMs < firstEventMs) {
    return undefined;
  }
  return { firstEventMs, progressMs };
}

function parsePositiveInteger(value: string | undefined, fallback: number): number | undefined {
  if (value === undefined || value === "") {
    return fallback;
  }
  if (!/^[1-9][0-9]*$/.test(value)) {
    return undefined;
  }
  const parsed = Number.parseInt(value, 10);
  return Number.isSafeInteger(parsed) ? parsed : undefined;
}
