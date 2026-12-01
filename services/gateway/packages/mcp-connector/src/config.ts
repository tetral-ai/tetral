import { MCP_EXECUTION_TIMEOUT_MS, MCP_FIRST_COMMIT_RESERVE_MS, MCP_CALL_TIMEOUT_MS, MCP_DISCOVERY_TIMEOUT_MS, MCP_SESSION_IDLE_TIMEOUT_MS, MCP_CREDENTIAL_RESOLUTION_TIMEOUT_MS, MCP_CONNECT_TIMEOUT_MS, MCP_CLAIM_LEASE_SECONDS } from "./phase-budgets.js";
import {
  ServiceLifecycleDefaults,
  validServiceLifecycle,
} from "@tetral/gateway-protocol/src/service-lifecycle.js";

import { parseDatabasePoolConfig } from "@tetral/ts-dbconnect";
import { diagnosticEnvKeys, parseDiagnosticConfigResult, parseWorkloadResourceConfig, workloadResourceEnvKeys } from "@tetral/ts-observability";
import type { DiagnosticConfig } from "@tetral/ts-observability";

import type { DatabasePoolConfig } from "@tetral/ts-dbconnect";
export type { DatabasePoolConfig } from "@tetral/ts-dbconnect";

interface McpConnectorConfig {
  readonly deploymentEnvironment: string;
  readonly diagnostics: DiagnosticConfig;
  readonly serviceVersion: string;
  readonly grpcBindAddress: string;
  readonly httpBindAddress: string;
  readonly roleToken: string;
  readonly rolePublicKey: string;
  readonly agentControllerGrpcAddress: string;
  readonly runtimeBindingTokenHMACKey: string;
  readonly databaseUrl: string;
  readonly databasePool: DatabasePoolConfig;
  readonly databaseTLS?: {
    readonly caPath: string;
    readonly serverName: string;
  };
  readonly drainTimeoutMs: number;
  readonly cancelJoinTimeoutMs: number;
  readonly agentControllerPolicies: McpAgentControllerPolicies;
  readonly clientPolicies: McpClientPolicies;
  readonly vaultKeyHex: string;
}

export const McpAgentControllerPolicyDefaults = Object.freeze({
  claimMcpToolResult: 10000,
  commitMcpToolResult: 10000,
  relinquishMcpToolResult: 10000,
});
export const McpClientPolicyDefaults = Object.freeze({
  executionTimeoutMs: MCP_EXECUTION_TIMEOUT_MS,
  callTimeoutMs: MCP_CALL_TIMEOUT_MS,
  credentialTimeoutMs: MCP_CREDENTIAL_RESOLUTION_TIMEOUT_MS,
  connectTimeoutMs: MCP_CONNECT_TIMEOUT_MS,
  idleTimeoutMs: MCP_SESSION_IDLE_TIMEOUT_MS,
  discoveryTimeoutMs: MCP_DISCOVERY_TIMEOUT_MS,
});
export type McpAgentControllerPolicies = Readonly<
  Record<keyof typeof McpAgentControllerPolicyDefaults, number>
>;
export type McpClientPolicies = Readonly<
  Record<keyof typeof McpClientPolicyDefaults, number>
>;
const lifecyclePolicyKeys = {
  claimMcpToolResult: "TETRAL_AGENT_CONTROLLER_CLAIM_MCP_TOOL_RESULT_TIMEOUT_MS",
  commitMcpToolResult: "TETRAL_AGENT_CONTROLLER_COMMIT_MCP_TOOL_RESULT_TIMEOUT_MS",
  relinquishMcpToolResult:
    "TETRAL_AGENT_CONTROLLER_RELINQUISH_MCP_TOOL_RESULT_TIMEOUT_MS",
  executionTimeoutMs: "TETRAL_MCP_EXECUTION_TIMEOUT_MS",
  callTimeoutMs: "TETRAL_MCP_CALL_TIMEOUT_MS",
  credentialTimeoutMs: "TETRAL_MCP_CREDENTIAL_TIMEOUT_MS",
  connectTimeoutMs: "TETRAL_MCP_CONNECT_TIMEOUT_MS",
  idleTimeoutMs: "TETRAL_MCP_SESSION_IDLE_TIMEOUT_MS",
  discoveryTimeoutMs: "TETRAL_MCP_DISCOVERY_TIMEOUT_MS",
} as const;
function parseLifecyclePolicies(
  env: Readonly<Record<string, string | undefined>>,
):
  | {
      readonly agentControllerPolicies: McpAgentControllerPolicies;
      readonly clientPolicies: McpClientPolicies;
    }
  | undefined {
  const parsed: Record<string, number> = {
    ...McpAgentControllerPolicyDefaults,
    ...McpClientPolicyDefaults,
  };
  for (const [method, key] of Object.entries(lifecyclePolicyKeys)) {
    const raw = env[key];
    if (raw === undefined) continue;
    if (
      !/^[1-9][0-9]*$/.test(raw) ||
      !Number.isSafeInteger(Number(raw)) ||
      Number(raw) > 2147483647
    )
      return undefined;
    parsed[method] = Number(raw);
  }
  if (parsed.executionTimeoutMs! > MCP_EXECUTION_TIMEOUT_MS || parsed.commitMcpToolResult! > MCP_FIRST_COMMIT_RESERVE_MS ||
      parsed.executionTimeoutMs! + parsed.commitMcpToolResult! > MCP_CLAIM_LEASE_SECONDS * 1000) return undefined;
  return {
    agentControllerPolicies: {
      claimMcpToolResult: parsed.claimMcpToolResult!,
      commitMcpToolResult: parsed.commitMcpToolResult!,
      relinquishMcpToolResult: parsed.relinquishMcpToolResult!,
    },
    clientPolicies: {
      executionTimeoutMs: parsed.executionTimeoutMs!,
      callTimeoutMs: parsed.callTimeoutMs!,
      credentialTimeoutMs: parsed.credentialTimeoutMs!,
      connectTimeoutMs: parsed.connectTimeoutMs!,
      idleTimeoutMs: parsed.idleTimeoutMs!,
      discoveryTimeoutMs: parsed.discoveryTimeoutMs!,
    },
  };
}

export type McpConnectorConfigResult =
  | { readonly ok: true; readonly config: McpConnectorConfig }
  | { readonly ok: false; readonly error: { readonly kind: "config_error"; readonly message: string } };

const ConfigKeys = [
  ...diagnosticEnvKeys,
  ...Object.values(lifecyclePolicyKeys),
  "TETRAL_MCP_CONNECTOR_GRPC_ADDR",
  "TETRAL_MCP_CONNECTOR_HTTP_ADDR",
  ...workloadResourceEnvKeys,
  "TETRAL_ROLE_TOKEN",
  "TETRAL_ROLE_PUBLIC_KEY",
  "TETRAL_AGENT_CONTROLLER_GRPC_ADDR",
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
] as const;

export function loadMcpConnectorConfigFromProcessEnv(): McpConnectorConfigResult {
  return loadMcpConnectorConfigFromEnv(process.env);
}

export function loadMcpConnectorConfigFromEnv(env: Record<string, string | undefined>): McpConnectorConfigResult {
  const projected: Record<string, string | undefined> = {};
  for (const key of ConfigKeys) {
    projected[key] = env[key];
  }
  return loadMcpConnectorConfig(projected);
}

function loadMcpConnectorConfig(env: Record<string, string | undefined>): McpConnectorConfigResult {
  const diagnosticResult = parseDiagnosticConfigResult(env);
  if (!diagnosticResult.ok) return { ok: false, error: { kind: "config_error", message: diagnosticResult.problem } };
  const diagnostics = diagnosticResult.config;
  const resource = parseWorkloadResourceConfig(env, 4096);
  const caPath = env.TETRAL_DATABASE_TLS_CA_PATH,
    serverName = env.TETRAL_DATABASE_TLS_SERVER_NAME;
  const drainValue =
    env.TETRAL_DRAIN_TIMEOUT_MS ??
    String(ServiceLifecycleDefaults.drainTimeoutMs);
  const drainTimeoutMs = /^[1-9][0-9]*$/.test(drainValue)
    ? Number(drainValue)
    : undefined;
  const joinValue =
    env.TETRAL_SERVICE_CANCEL_JOIN_TIMEOUT_MS ??
    String(ServiceLifecycleDefaults.cancelJoinTimeoutMs);
  const cancelJoinTimeoutMs = /^[1-9][0-9]*$/.test(joinValue)
    ? Number(joinValue)
    : undefined;
  if (
    cancelJoinTimeoutMs === undefined ||
    drainTimeoutMs === undefined ||
    !validServiceLifecycle(drainTimeoutMs, cancelJoinTimeoutMs) ||
    (caPath === undefined) !== (serverName === undefined) ||
    (caPath !== undefined && (!nonEmpty(caPath) || !nonEmpty(serverName))) ||
    !Number.isSafeInteger(drainTimeoutMs)
  )
    return {
      ok: false,
      error: { kind: "config_error", message: "invalid mcp connector config" },
    };
  const policies = parseLifecyclePolicies(env);
  const databasePool = parseDatabasePoolConfig(env, { empty: "reject" });
  if (
    !nonEmpty(env.TETRAL_MCP_CONNECTOR_GRPC_ADDR) ||
    !nonEmpty(env.TETRAL_MCP_CONNECTOR_HTTP_ADDR) ||
    !nonEmpty(env.TETRAL_DEPLOYMENT_ENVIRONMENT) ||
    !nonEmpty(env.TETRAL_SERVICE_VERSION) ||
    !nonEmpty(env.TETRAL_ROLE_TOKEN) ||
    !nonEmpty(env.TETRAL_ROLE_PUBLIC_KEY) ||
    databasePool === undefined ||
    policies === undefined ||
    resource === undefined ||
    !nonEmpty(env.TETRAL_AGENT_CONTROLLER_GRPC_ADDR) ||
    !nonEmpty(env.TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY) ||
    !nonEmpty(env.TETRAL_DATABASE_URL) ||
    !isVaultKey(env.ENGINE_VAULT_KEY)
  ) {
    return { ok: false, error: { kind: "config_error", message: "invalid mcp connector config" } };
  }
  return {
    ok: true,
    config: {
      diagnostics,
      deploymentEnvironment: resource.deploymentEnvironment,
      serviceVersion: resource.serviceVersion,
      grpcBindAddress: env.TETRAL_MCP_CONNECTOR_GRPC_ADDR,
      httpBindAddress: env.TETRAL_MCP_CONNECTOR_HTTP_ADDR,
      roleToken: env.TETRAL_ROLE_TOKEN,
      rolePublicKey: env.TETRAL_ROLE_PUBLIC_KEY,
      agentControllerGrpcAddress: env.TETRAL_AGENT_CONTROLLER_GRPC_ADDR,
      runtimeBindingTokenHMACKey: env.TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY,
      databaseUrl: env.TETRAL_DATABASE_URL,
      databasePool,
      drainTimeoutMs,
      cancelJoinTimeoutMs,
      ...policies,
      ...(caPath !== undefined && serverName !== undefined
        ? { databaseTLS: { caPath, serverName } }
        : {}),
      vaultKeyHex: env.ENGINE_VAULT_KEY,
    },
  };
}

function nonEmpty(value: string | undefined): value is string {
  return value !== undefined && value.length > 0 && value.length <= 4096;
}

function isVaultKey(value: string | undefined): value is string {
  return value !== undefined && /^[0-9a-fA-F]{64}$/.test(value);
}

