import { ServiceLifecycleDefaults, validServiceLifecycle } from "@tetral/gateway-protocol/src/service-lifecycle.js";
import { McpConnectorEnvKeys, parseMcpConnectorSettings } from "@tetral/mcp-connector/src/config.js";
import type { McpConnectorConfig } from "@tetral/mcp-connector/src/config.js";
import { ProviderGatewayEnvKeys, parseProviderGatewaySettings } from "@tetral/provider-gateway/src/config.js";
import type { ProviderGatewayConfig } from "@tetral/provider-gateway/src/config.js";
import { parseDatabasePoolConfig } from "@tetral/ts-dbconnect";
import type { DatabasePoolConfig } from "@tetral/ts-dbconnect";
import { diagnosticEnvKeys, parseDiagnosticConfigResult, parseWorkloadResourceConfig, workloadResourceEnvKeys } from "@tetral/ts-observability";
import type { DiagnosticConfig } from "@tetral/ts-observability";

export interface GatewayConfig {
  readonly deploymentEnvironment: string;
  readonly serviceVersion: string;
  readonly diagnostics: DiagnosticConfig;
  readonly httpBindAddress: string;
  readonly databaseUrl: string;
  readonly databasePool: DatabasePoolConfig;
  readonly databaseTLS?: { readonly caPath: string; readonly serverName: string };
  readonly drainTimeoutMs: number;
  readonly cancelJoinTimeoutMs: number;
  readonly providerGateway: ProviderGatewayConfig;
  readonly mcpConnector: McpConnectorConfig;
}

export type GatewayConfigResult =
  | { readonly ok: true; readonly config: GatewayConfig }
  | { readonly ok: false; readonly problem: string };

const GatewayEnvKeys = [
  ...diagnosticEnvKeys,
  ...workloadResourceEnvKeys,
  "TETRAL_GATEWAY_HTTP_ADDR",
  "TETRAL_ROLE_TOKEN",
  "TETRAL_ROLE_PUBLIC_KEY",
  "TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY",
  "TETRAL_AGENT_CONTROLLER_GRPC_ADDR",
  "ENGINE_VAULT_KEY",
  "TETRAL_DATABASE_URL",
  "TETRAL_DATABASE_TLS_CA_PATH",
  "TETRAL_DATABASE_TLS_SERVER_NAME",
  "TETRAL_DATABASE_POOL_MAX",
  "TETRAL_DATABASE_POOL_IDLE_TIMEOUT_SECONDS",
  "TETRAL_DATABASE_POOL_MAX_LIFETIME_SECONDS",
  "TETRAL_DATABASE_POOL_CONNECTION_TIMEOUT_SECONDS",
  "TETRAL_DATABASE_STATEMENT_TIMEOUT_MS",
  "TETRAL_DRAIN_TIMEOUT_MS",
  "TETRAL_SERVICE_CANCEL_JOIN_TIMEOUT_MS",
  ...ProviderGatewayEnvKeys,
  ...McpConnectorEnvKeys,
] as const;

const invalid: GatewayConfigResult = { ok: false, problem: "invalid gateway config" };

export function loadGatewayConfigFromProcessEnv(): GatewayConfigResult {
  return loadGatewayConfig(process.env);
}

export function loadGatewayConfig(source: Readonly<Record<string, string | undefined>>): GatewayConfigResult {
  const env: Record<string, string | undefined> = {};
  for (const key of GatewayEnvKeys) env[key] = source[key];
  const diagnostics = parseDiagnosticConfigResult(env);
  if (!diagnostics.ok) return { ok: false, problem: diagnostics.problem };
  const resource = parseWorkloadResourceConfig(env, 253);
  const httpBindAddress = env.TETRAL_GATEWAY_HTTP_ADDR;
  const roleToken = env.TETRAL_ROLE_TOKEN;
  const rolePublicKey = env.TETRAL_ROLE_PUBLIC_KEY;
  const runtimeBindingTokenHMACKey = env.TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY;
  const agentControllerGrpcAddress = env.TETRAL_AGENT_CONTROLLER_GRPC_ADDR;
  const vaultKeyHex = env.ENGINE_VAULT_KEY;
  const databaseUrl = env.TETRAL_DATABASE_URL;
  const caPath = env.TETRAL_DATABASE_TLS_CA_PATH;
  const serverName = env.TETRAL_DATABASE_TLS_SERVER_NAME;
  const drainTimeoutMs = positiveInteger(env.TETRAL_DRAIN_TIMEOUT_MS, ServiceLifecycleDefaults.drainTimeoutMs);
  const cancelJoinTimeoutMs = positiveInteger(env.TETRAL_SERVICE_CANCEL_JOIN_TIMEOUT_MS, ServiceLifecycleDefaults.cancelJoinTimeoutMs);
  const databasePool = parseDatabasePoolConfig(env, { empty: "default" });
  if (
    resource === undefined ||
    !within(httpBindAddress, 1, 512) ||
    !within(roleToken, 1, 512) ||
    !within(rolePublicKey, 1, 512) ||
    !within(runtimeBindingTokenHMACKey, 32, 4096) ||
    !within(agentControllerGrpcAddress, 1, 512) ||
    vaultKeyHex === undefined || !/^[0-9a-fA-F]{64}$/.test(vaultKeyHex) ||
    !within(databaseUrl, 1, 4096) ||
    (caPath === undefined) !== (serverName === undefined) ||
    (caPath !== undefined && (!within(caPath, 1, 512) || !within(serverName, 1, 512))) ||
    drainTimeoutMs === undefined ||
    cancelJoinTimeoutMs === undefined ||
    !validServiceLifecycle(drainTimeoutMs, cancelJoinTimeoutMs) ||
    databasePool === undefined
  ) return invalid;
  const providerGateway = parseProviderGatewaySettings(env);
  if (!providerGateway.ok) return { ok: false, problem: providerGateway.problem };
  const mcpConnector = parseMcpConnectorSettings(env);
  if (!mcpConnector.ok) return { ok: false, problem: mcpConnector.problem };
  const shared = { roleToken, rolePublicKey, runtimeBindingTokenHMACKey, vaultKeyHex, agentControllerGrpcAddress };
  return {
    ok: true,
    config: {
      deploymentEnvironment: resource.deploymentEnvironment,
      serviceVersion: resource.serviceVersion,
      diagnostics: diagnostics.config,
      httpBindAddress,
      databaseUrl,
      databasePool,
      ...(caPath !== undefined && serverName !== undefined ? { databaseTLS: { caPath, serverName } } : {}),
      drainTimeoutMs,
      cancelJoinTimeoutMs,
      providerGateway: { ...providerGateway.settings, ...shared, drainTimeoutMs, cancelJoinTimeoutMs },
      mcpConnector: { ...mcpConnector.settings, ...shared },
    },
  };
}

function within(value: string | undefined, min: number, max: number): value is string {
  return value !== undefined && value.length >= min && value.length <= max;
}

function positiveInteger(value: string | undefined, fallback: number): number | undefined {
  if (value === undefined || value === "") return fallback;
  if (!/^[1-9][0-9]*$/.test(value)) return undefined;
  const parsed = Number.parseInt(value, 10);
  return Number.isSafeInteger(parsed) ? parsed : undefined;
}
