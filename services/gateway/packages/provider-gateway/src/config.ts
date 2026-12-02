import { PreviewNatsEnvKeys, parsePreviewNatsConfig } from "./providers/preview-config.js";
import type { PreviewNatsConfig } from "./providers/preview-config.js";
import { DefaultRequestMediaTargetBytes, DefaultRequestMediaTriggerBytes, validRequestMediaBudget } from "./media.js";

export interface ProviderGatewayConfig {
  readonly grpcBindAddress: string;
  readonly maxConcurrentTurns: number;
  readonly requestMediaTriggerBytes: number;
  readonly requestMediaTargetBytes: number;
  readonly previewNats?: PreviewNatsConfig;
  readonly roleToken: string;
  readonly rolePublicKey: string;
  readonly runtimeBindingTokenHMACKey: string;
  readonly vaultKeyHex: string;
  readonly agentControllerGrpcAddress: string;
  readonly drainTimeoutMs: number;
  readonly cancelJoinTimeoutMs: number;
}

export type ProviderGatewaySettings = Pick<ProviderGatewayConfig, "grpcBindAddress" | "maxConcurrentTurns" | "requestMediaTriggerBytes" | "requestMediaTargetBytes" | "previewNats">;

export type ProviderGatewaySettingsResult =
  | { readonly ok: true; readonly settings: ProviderGatewaySettings }
  | { readonly ok: false; readonly problem: string };

export const ProviderGatewayEnvKeys = [
  ...PreviewNatsEnvKeys,
  "TETRAL_PROVIDER_GATEWAY_GRPC_ADDR",
  "TETRAL_PROVIDER_GATEWAY_MAX_CONCURRENT_TURNS",
  "TETRAL_GATEWAY_REQUEST_MEDIA_TRIGGER_BYTES",
  "TETRAL_GATEWAY_REQUEST_MEDIA_TARGET_BYTES",
] as const;

export const DefaultMaxConcurrentTurns = 8;

export function parseProviderGatewaySettings(env: Readonly<Record<string, string | undefined>>): ProviderGatewaySettingsResult {
  let previewNats: PreviewNatsConfig | undefined;
  try { previewNats = parsePreviewNatsConfig(env); }
  catch { return { ok: false, problem: "invalid provider gateway preview config" }; }
  const grpcBindAddress = env.TETRAL_PROVIDER_GATEWAY_GRPC_ADDR;
  const maxConcurrentTurns = parsePositiveInteger(env.TETRAL_PROVIDER_GATEWAY_MAX_CONCURRENT_TURNS, DefaultMaxConcurrentTurns);
  if (grpcBindAddress === undefined || grpcBindAddress.length < 1 || grpcBindAddress.length > 512 || maxConcurrentTurns === undefined) {
    return { ok: false, problem: "invalid provider gateway config" };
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
  return { ok: true, settings: { grpcBindAddress, maxConcurrentTurns, requestMediaTriggerBytes, requestMediaTargetBytes, ...(previewNats === undefined ? {} : { previewNats }) } };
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
