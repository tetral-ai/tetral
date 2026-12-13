import { createTetralJsonLogger, serviceDeclarations } from "@tetral/ts-observability";
import type { DiagnosticConfig, TetralDiagnosticLogger, TetralJsonLogger, TetralLogRecord, UndeclaredNamePolicy } from "@tetral/ts-observability";
import observabilityTable from "../../../observability.json";
import type { McpOAuthRefreshCompletedEvent } from "./credential-update-path.js";

export const mcpConnectorDeclarations = serviceDeclarations(observabilityTable);

export type McpConnectorLogRecord = TetralLogRecord;

export type McpConnectorLogger = TetralJsonLogger<McpConnectorLogRecord> & Partial<Pick<TetralDiagnosticLogger<McpConnectorLogRecord>, "warn">>;

export function createJsonLogger(options: {
  readonly write: (line: string) => unknown;
  readonly sinkFailures?: (() => number) | undefined;
  readonly diagnostics?: DiagnosticConfig;
  readonly deploymentEnvironment?: string | undefined;
  readonly serviceVersion?: string | undefined;
  readonly undeclared?: UndeclaredNamePolicy;
}): TetralDiagnosticLogger<McpConnectorLogRecord> {
  return createTetralJsonLogger<McpConnectorLogRecord>({
    write: options.write,
    sinkFailures: options.sinkFailures,
    diagnostics: options.diagnostics,
    serviceName: "gateway",
    deploymentEnvironment: options.deploymentEnvironment,
    serviceVersion: options.serviceVersion,
    declarations: mcpConnectorDeclarations,
    undeclared: options.undeclared,
  });
}

export function mcpOAuthRefreshCompletedLogRecord(event: McpOAuthRefreshCompletedEvent): McpConnectorLogRecord {
  return {
    event: "mcp_oauth_refresh_completed", "event.kind": "mcp_oauth_refresh_completed",
    operation: "mcp_oauth_refresh", component: "mcp-connector",
    message: "MCP OAuth refresh owner completed",
    "workspace.id": event.workspaceId, "session.id": event.sessionId,
    "mcp.server.name": event.mcpServerName, "credential.id": event.credentialId,
    outcome: event.outcome,
    ...(event.failureKind !== undefined ? { "failure.kind": event.failureKind } : {}),
    ...(event.httpStatusClass !== undefined ? { "http.status_class": event.httpStatusClass } : {}),
    "durable_write.disposition": event.durableWrite, "duration.ms": event.durationMs,
  };
}

export function recordMcpOAuthRefreshCompleted(
  logger: Pick<McpConnectorLogger, "info"> | undefined,
  recordRefreshAttempt: ((outcome: "success" | "failed") => void) | undefined,
  event: McpOAuthRefreshCompletedEvent,
): void {
  try {
    if (event.refreshAttemptMetric !== undefined) recordRefreshAttempt?.(event.refreshAttemptMetric);
    logger?.info(mcpOAuthRefreshCompletedLogRecord(event));
  } catch {
  }
}

export interface McpExecutionObservation {
  readonly claimId: string; readonly toolUseEventId: string;
  readonly elapsedMs: number; readonly remainingMs: number;
}

export function mcpPhaseCompletedLogRecord(input: {
  readonly workspaceId: string; readonly sessionId: string; readonly mcpServerName?: string;
  readonly phase: string; readonly outcome: string; readonly durationMs: number;
  readonly claimId?: string; readonly toolUseEventId?: string;
  readonly elapsedMs?: number; readonly remainingMs?: number; readonly attempt?: number;
}): McpConnectorLogRecord {
  return {event: `mcp_${input.phase}_completed`, "event.kind": `mcp_${input.phase}_completed`,
    operation: `mcp_${input.phase}`, component: "mcp-connector", phase: input.phase,
    outcome: input.outcome, "duration.ms": Math.max(0,input.durationMs),
    "workspace.id": input.workspaceId, "session.id": input.sessionId,
    ...(input.mcpServerName === undefined ? {} : {"mcp.server.name": input.mcpServerName}),
    ...(input.claimId === undefined ? {} : {"request.id": input.claimId}),
    ...(input.toolUseEventId === undefined ? {} : {"mcp.tool_use_event_id": input.toolUseEventId}),
    ...(input.elapsedMs === undefined ? {} : {"timeout.elapsed_ms": Math.max(0,input.elapsedMs)}),
    ...(input.remainingMs === undefined ? {} : {"timeout.remaining_ms": Math.max(0,input.remainingMs)}),
    ...(input.attempt === undefined ? {} : {attempt: input.attempt}),
    "diagnostic.repeat": input.claimId === undefined};
}
