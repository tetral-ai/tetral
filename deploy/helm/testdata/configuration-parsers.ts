/** Execute owning startup parsers against rendered configuration without starting services. */
import { loadProviderGatewayConfigFromEnv } from "../../../services/gateway/packages/provider-gateway/src/config.ts";
import { loadMcpConnectorConfigFromEnv } from "../../../services/gateway/packages/mcp-connector/src/config.ts";

const rows = JSON.parse(await Bun.stdin.text()) as { role: string; env: Record<string, string> }[];
const results = rows.map(({ role, env }) => {
  const result = role === "provider-gateway" ? loadProviderGatewayConfigFromEnv(env)
    : loadMcpConnectorConfigFromEnv(env);
  if (!result.ok) return { role, ok: false };
  const config = result.config;
  return { role, ok: true, diagnostics: config.diagnostics,
    deploymentEnvironment: config.deploymentEnvironment, serviceVersion: config.serviceVersion,
    ...("databasePool" in config ? { databasePool: config.databasePool } : {}),
    ...("drainTimeoutMs" in config ? { drainTimeoutMs: config.drainTimeoutMs, cancelJoinTimeoutMs: config.cancelJoinTimeoutMs } : {}) };
});
// Emit only configuration policy results. Fixture credentials never enter output.
process.stdout.write(JSON.stringify(results));
