import {
  ServiceLifecycleDefaults,
  validServiceLifecycle,
} from "@tetral/gateway-protocol/src/service-lifecycle.js";

import { z } from "zod/v4";
import { diagnosticEnvKeys, parseDiagnosticConfigResult, parseWorkloadResourceConfig, workloadResourceEnvKeys } from "@tetral/ts-observability";
import type { DiagnosticConfig } from "@tetral/ts-observability";
import { parseDatabasePoolConfig } from "@tetral/ts-dbconnect";
import type { DatabasePoolConfig } from "@tetral/ts-dbconnect";
import { PreviewNatsEnvKeys, parsePreviewNatsConfig } from "./providers/preview-config.js";
import type { PreviewNatsConfig } from "./providers/preview-config.js";
export type { DatabasePoolConfig } from "@tetral/ts-dbconnect";

export interface ProviderGatewayConfig {
  readonly deploymentEnvironment: string;
  readonly diagnostics: DiagnosticConfig;
  readonly serviceVersion: string;
  readonly grpcBindAddress: string;
  readonly httpBindAddress: string;
  readonly roleToken: string;
  readonly rolePublicKey: string;
  readonly runtimeBindingTokenHMACKey: string;
  readonly databaseUrl: string;
  readonly databasePool: DatabasePoolConfig;
  readonly databaseTLS?: {
    readonly caPath: string;
    readonly serverName: string;
  };
  readonly drainTimeoutMs: number;
  readonly cancelJoinTimeoutMs: number;
  readonly vaultKeyHex: string;
  readonly agentControllerGrpcAddress: string;
  readonly maxConcurrentTurns: number;
  readonly previewNats?: PreviewNatsConfig;
}

export interface ProviderGatewayStartupFailure {
  readonly kind: "config_error" | "startup_error";
  readonly message: string;
}

export type ProviderGatewayConfigResult =
  | { readonly ok: true; readonly config: ProviderGatewayConfig }
  | { readonly ok: false; readonly error: ProviderGatewayStartupFailure };

const AddressSchema = z.string().min(1).max(512);
const IdentityFieldSchema = z.string().min(1).max(253);
const RoleSchema = z.string().min(1).max(512);
const ConfigSchema = z.strictObject({
  ...Object.fromEntries(PreviewNatsEnvKeys.map(key => [key, z.string().optional()])),
  TETRAL_LOG_LEVEL: z.string().optional(),
  TETRAL_LOG_MAX_RECORD_BYTES: z.string().optional(),
  TETRAL_LOG_SUMMARY_INTERVAL_MS: z.string().optional(),
  TETRAL_LOG_BURST: z.string().optional(),
  TETRAL_TRACE_SAMPLE_RATIO: z.string().optional(),
  TETRAL_DB_SLOW_QUERY_MS: z.string().optional(),
  OTEL_EXPORTER_OTLP_ENDPOINT: z.string().optional(),
  TETRAL_PROVIDER_GATEWAY_GRPC_ADDR: AddressSchema,
  TETRAL_PROVIDER_GATEWAY_HTTP_ADDR: AddressSchema,
  TETRAL_DEPLOYMENT_ENVIRONMENT: IdentityFieldSchema,
  TETRAL_SERVICE_VERSION: IdentityFieldSchema,
  TETRAL_ROLE_TOKEN: RoleSchema,
  TETRAL_ROLE_PUBLIC_KEY: RoleSchema,
  TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY: z.string().min(32).max(4096),
  TETRAL_DATABASE_TLS_CA_PATH: AddressSchema.optional(),
  TETRAL_DATABASE_TLS_SERVER_NAME: AddressSchema.optional(),
  TETRAL_DRAIN_TIMEOUT_MS: z.string().optional(),
  TETRAL_SERVICE_CANCEL_JOIN_TIMEOUT_MS: z.string().optional(),
  TETRAL_DATABASE_URL: z.string().min(1).max(4096),
  TETRAL_DATABASE_POOL_MAX: z.string().optional(),
  TETRAL_DATABASE_POOL_IDLE_TIMEOUT_SECONDS: z.string().optional(),
  TETRAL_DATABASE_POOL_MAX_LIFETIME_SECONDS: z.string().optional(),
  TETRAL_DATABASE_POOL_CONNECTION_TIMEOUT_SECONDS: z.string().optional(),
  TETRAL_DATABASE_STATEMENT_TIMEOUT_MS: z.string().optional(),
  ENGINE_VAULT_KEY: z.string().regex(/^[0-9a-fA-F]{64}$/),
  TETRAL_AGENT_CONTROLLER_GRPC_ADDR: AddressSchema,
  TETRAL_GATEWAY_MAX_CONCURRENT_TURNS: z.string().optional(),
});
const ProviderGatewayEnvKeys = [
  ...PreviewNatsEnvKeys,
  ...diagnosticEnvKeys,
  "TETRAL_PROVIDER_GATEWAY_GRPC_ADDR",
  "TETRAL_PROVIDER_GATEWAY_HTTP_ADDR",
  ...workloadResourceEnvKeys,
  "TETRAL_ROLE_TOKEN",
  "TETRAL_ROLE_PUBLIC_KEY",
  "TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY",
  "TETRAL_DATABASE_URL",
  "TETRAL_DATABASE_TLS_CA_PATH",
  "TETRAL_DATABASE_TLS_SERVER_NAME",
  "TETRAL_DRAIN_TIMEOUT_MS",
  "TETRAL_SERVICE_CANCEL_JOIN_TIMEOUT_MS",
  "TETRAL_DATABASE_POOL_MAX",
  "TETRAL_DATABASE_POOL_IDLE_TIMEOUT_SECONDS",
  "TETRAL_DATABASE_POOL_MAX_LIFETIME_SECONDS",
  "TETRAL_DATABASE_POOL_CONNECTION_TIMEOUT_SECONDS",
  "TETRAL_DATABASE_STATEMENT_TIMEOUT_MS",
  "ENGINE_VAULT_KEY",
  "TETRAL_AGENT_CONTROLLER_GRPC_ADDR",
  "TETRAL_GATEWAY_MAX_CONCURRENT_TURNS",
] as const;

export function loadProviderGatewayConfig(env: Record<string, string | undefined>): ProviderGatewayConfigResult {
  let previewNats: PreviewNatsConfig | undefined;
  try { previewNats = parsePreviewNatsConfig(env); }
  catch { return { ok: false, error: { kind: "config_error", message: "invalid gateway preview config" } }; }
  const resource = parseWorkloadResourceConfig(env, 253);
  const diagnosticResult = parseDiagnosticConfigResult(env);
  if (!diagnosticResult.ok) return { ok: false, error: { kind: "config_error", message: diagnosticResult.problem } };
  const diagnostics = diagnosticResult.config;
  const parsed = ConfigSchema.safeParse(env);
  if (!parsed.success || resource === undefined) {
    return { ok: false, error: { kind: "config_error", message: "invalid gateway config" } };
  }
  const maxConcurrentTurns = parsePositiveInteger(
    parsed.data.TETRAL_GATEWAY_MAX_CONCURRENT_TURNS,
    8,
  );
  const caPath = parsed.data.TETRAL_DATABASE_TLS_CA_PATH,
    serverName = parsed.data.TETRAL_DATABASE_TLS_SERVER_NAME;
  const drainTimeoutMs = parsePositiveInteger(
    parsed.data.TETRAL_DRAIN_TIMEOUT_MS,
    ServiceLifecycleDefaults.drainTimeoutMs,
  );
  const cancelJoinTimeoutMs = parsePositiveInteger(
    parsed.data.TETRAL_SERVICE_CANCEL_JOIN_TIMEOUT_MS,
    ServiceLifecycleDefaults.cancelJoinTimeoutMs,
  );
  if (
    cancelJoinTimeoutMs === undefined ||
    drainTimeoutMs === undefined ||
    !validServiceLifecycle(drainTimeoutMs, cancelJoinTimeoutMs) ||
    (caPath === undefined) !== (serverName === undefined)
  )
    return {
      ok: false,
      error: { kind: "config_error", message: "invalid gateway config" },
    };
  const databasePool = parseDatabasePoolConfig(parsed.data, {
    empty: "default",
  });
  if (maxConcurrentTurns === undefined || databasePool === undefined) {
    return { ok: false, error: { kind: "config_error", message: "invalid gateway config" } };
  }
  return {
    ok: true,
    config: {
      diagnostics,
      deploymentEnvironment: resource.deploymentEnvironment,
      serviceVersion: resource.serviceVersion,
      grpcBindAddress: parsed.data.TETRAL_PROVIDER_GATEWAY_GRPC_ADDR,
      httpBindAddress: parsed.data.TETRAL_PROVIDER_GATEWAY_HTTP_ADDR,
      roleToken: parsed.data.TETRAL_ROLE_TOKEN,
      rolePublicKey: parsed.data.TETRAL_ROLE_PUBLIC_KEY,
      runtimeBindingTokenHMACKey: parsed.data.TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY,
      databaseUrl: parsed.data.TETRAL_DATABASE_URL,
      databasePool,
      drainTimeoutMs,
      cancelJoinTimeoutMs,
      ...(caPath !== undefined && serverName !== undefined
        ? { databaseTLS: { caPath, serverName } }
        : {}),
      vaultKeyHex: parsed.data.ENGINE_VAULT_KEY,
      agentControllerGrpcAddress: parsed.data.TETRAL_AGENT_CONTROLLER_GRPC_ADDR,
      maxConcurrentTurns,
      ...(previewNats === undefined ? {} : { previewNats }),
    },
  };
}

export function loadProviderGatewayConfigFromProcessEnv(): ProviderGatewayConfigResult {
  return loadProviderGatewayConfigFromEnv(process.env);
}

export function loadProviderGatewayConfigFromEnv(env: Record<string, string | undefined>): ProviderGatewayConfigResult {
  const projected: Record<string, string | undefined> = {};
  for (const key of ProviderGatewayEnvKeys) {
    projected[key] = env[key];
  }
  return loadProviderGatewayConfig(projected);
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
