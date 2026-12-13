import { MCP_EXECUTION_TIMEOUT_MS, MCP_FIRST_COMMIT_RESERVE_MS, MCP_CALL_TIMEOUT_MS, MCP_DISCOVERY_TIMEOUT_MS, MCP_SESSION_IDLE_TIMEOUT_MS, MCP_CREDENTIAL_RESOLUTION_TIMEOUT_MS, MCP_CONNECT_TIMEOUT_MS, MCP_CLAIM_LEASE_SECONDS, MCP_MAX_CONNECTIONS, MCP_MAX_CALLS } from "./phase-budgets.js";

export interface McpConnectorConfig {
  readonly grpcBindAddress: string;
  readonly agentControllerPolicies: McpAgentControllerPolicies;
  readonly clientPolicies: McpClientPolicies;
  readonly roleToken: string;
  readonly rolePublicKey: string;
  readonly runtimeBindingTokenHMACKey: string;
  readonly vaultKeyHex: string;
  readonly agentControllerGrpcAddress: string;
}

export type McpConnectorSettings = Pick<McpConnectorConfig, "grpcBindAddress" | "agentControllerPolicies" | "clientPolicies">;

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
  maxConnections: MCP_MAX_CONNECTIONS,
  maxCalls: MCP_MAX_CALLS,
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
  maxConnections: "TETRAL_MCP_MAX_CONNECTIONS",
  maxCalls: "TETRAL_MCP_MAX_CALLS",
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
      maxConnections: parsed.maxConnections!,
      maxCalls: parsed.maxCalls!,
    },
  };
}

export type McpConnectorSettingsResult =
  | { readonly ok: true; readonly settings: McpConnectorSettings }
  | { readonly ok: false; readonly problem: string };

export const McpConnectorEnvKeys = [
  ...Object.values(lifecyclePolicyKeys),
  "TETRAL_MCP_CONNECTOR_GRPC_ADDR",
] as const;

export function parseMcpConnectorSettings(env: Readonly<Record<string, string | undefined>>): McpConnectorSettingsResult {
  const grpcBindAddress = env.TETRAL_MCP_CONNECTOR_GRPC_ADDR;
  const policies = parseLifecyclePolicies(env);
  if (grpcBindAddress === undefined || grpcBindAddress.length < 1 || grpcBindAddress.length > 512 || policies === undefined) {
    return { ok: false, problem: "invalid mcp connector config" };
  }
  return { ok: true, settings: { grpcBindAddress, ...policies } };
}
