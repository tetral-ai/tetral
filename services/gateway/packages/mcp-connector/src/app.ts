import type { SQLSource } from "@tetral/ts-dbconnect";
import type { MetricSample } from "@tetral/ts-observability";

import { RoleTokenVerifier } from "@tetral/gateway-protocol/src/role-token.js";
import { createRuntimeBindingTokenVerifier } from "@tetral/gateway-protocol/src/binding-token.js";
import { AgentControllerMcpToolResultIdempotencyStore } from "./agent-controller-client.js";
import { McpSDKClient } from "./client.js";
import { SQLMcpServerResolver } from "./server-resolver.js";
import { SQLMcpCredentialResolver } from "./credential.js";
import { recordMcpOAuthRefreshCompleted } from "./logger.js";
import { McpConnectorMetricsRegistry } from "./metrics.js";
import { createMcpConnectorGrpcServer } from "./server.js";
import { McpConnectorServiceShell } from "./service.js";
import type { McpConnectorConfig } from "./config.js";
import type { McpCredentialSQL } from "./credential.js";
import type { McpConnectorLogger } from "./logger.js";
import type { McpConnectorGrpcServer } from "./server.js";
import type { McpClient } from "./service.js";

const McpMethods: ReadonlySet<string> = new Set([
  "/tetral.provider_gateway.v1.McpConnectorService/RunMcpTool",
  "/tetral.provider_gateway.v1.McpConnectorService/ListMcpTools",
]);

export interface McpConnectorAppOptions {
  readonly config: McpConnectorConfig;
  readonly logger: McpConnectorLogger;
  readonly sql: SQLSource<McpCredentialSQL>;
  readonly ready: () => boolean;
  readonly client?: McpClient | undefined;
  readonly serverFactory?: ((service: McpConnectorServiceShell) => McpConnectorGrpcServer) | undefined;
}

export interface McpConnectorApp {
  readonly service: McpConnectorServiceShell;
  readonly ownMetricsText: () => string;
  readonly operationSamples: () => MetricSample[];
  readonly start: () => Promise<{ readonly grpcPort: number }>;
  readonly shutdown: (deadline: Date, drainDeadline: Date) => Promise<void>;
}

export function createMcpConnectorApp(options: McpConnectorAppOptions): McpConnectorApp {
  let stopped = false;
  const { config, logger } = options;
  const metrics = new McpConnectorMetricsRegistry();
  const client =
    options.client ??
    new McpSDKClient({
      ...config.clientPolicies,
      serverResolver: new SQLMcpServerResolver(options.sql),
      credentialResolver: new SQLMcpCredentialResolver(
        options.sql,
        config.vaultKeyHex,
        undefined,
        undefined,
        undefined,
        undefined,
        (event) =>
          recordMcpOAuthRefreshCompleted(
            logger,
            (outcome) => metrics.recordRefreshAttempt(outcome),
            event,
          ),
      ),
      logger,
    });
  const roles = new RoleTokenVerifier(config.rolePublicKey);
  const idempotencyStore = new AgentControllerMcpToolResultIdempotencyStore({
    logger,
    address: config.agentControllerGrpcAddress,
    roleToken: config.roleToken,
    claimTimeoutMs: config.agentControllerPolicies.claimMcpToolResult,
    commitTimeoutMs: config.agentControllerPolicies.commitMcpToolResult,
    relinquishTimeoutMs: config.agentControllerPolicies.relinquishMcpToolResult,
  });
  const service = new McpConnectorServiceShell({
    ready: () => !stopped && options.ready(),
    client,
    logger,
    runtimeBindingTokenVerifier: createRuntimeBindingTokenVerifier({
      hmacKey: config.runtimeBindingTokenHMACKey,
    }),
    metrics,
    idempotencyStore,
    executionTimeoutMs: config.clientPolicies.executionTimeoutMs,
    activeSessionCount: () => typeof client.connectionCount === "function" ? client.connectionCount() : 0,
    authenticator: {
      authenticate: ({ metadata, method }) => roles.runtimeCaller(metadata, method, McpMethods),
    },
  });
  const server = (options.serverFactory ?? createMcpConnectorGrpcServer)(service);
  return {
    service,
    ownMetricsText: () => service.ownMetricsText(),
    operationSamples: () => service.operationSamples(),
    start: async () => ({ grpcPort: await server.bind(config.grpcBindAddress) }),
    shutdown: async (deadline, drainDeadline) => {
      stopped = true;
      let failed = false,
        firstFailure: unknown;
      for (const close of [
        () => {
          idempotencyStore.beginDrain(deadline);
          return service.shutdown(deadline, drainDeadline);
        },
        () => server.shutdown(deadline),
        () => idempotencyStore.close(),
        () => client instanceof McpSDKClient ? client.closeAll(deadline) : undefined,
      ]) {
        try {
          await close();
        } catch (error) {
          if (!failed) firstFailure = error;
          failed = true;
        }
      }
      if (failed) throw firstFailure;
    },
  };
}
