import { McpErrorKind } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { causeOf } from "@tetral/ts-observability";
import type { FailureCause } from "@tetral/ts-observability";

export type McpConnectorErrorCode =
  | "mcp_invalid_input"
  | "mcp_connection_failed"
  | "mcp_authentication_failed"
  | "mcp_credential_required"
  | "mcp_timeout"
  | "mcp_claim_conflict"
  | "mcp_in_flight"
  | "mcp_commit_failed"
  | "mcp_custody_lost"
  | "mcp_internal_error"
  | "mcp_result_too_large";

export function mcpErrorKind(code: McpConnectorErrorCode): McpErrorKind {
  switch (code) {
    case "mcp_invalid_input":
      return McpErrorKind.MCP_ERROR_KIND_INVALID_INPUT;
    case "mcp_connection_failed":
      return McpErrorKind.MCP_ERROR_KIND_CONNECTION_FAILED;
    case "mcp_authentication_failed":
      return McpErrorKind.MCP_ERROR_KIND_AUTHENTICATION_FAILED;
    case "mcp_credential_required":
      return McpErrorKind.MCP_ERROR_KIND_CREDENTIAL_REQUIRED;
    case "mcp_timeout":
      return McpErrorKind.MCP_ERROR_KIND_TIMEOUT;
    case "mcp_claim_conflict":
      return McpErrorKind.MCP_ERROR_KIND_CLAIM_CONFLICT;
    case "mcp_in_flight":
      return McpErrorKind.MCP_ERROR_KIND_IN_FLIGHT;
    case "mcp_commit_failed":
      return McpErrorKind.MCP_ERROR_KIND_COMMIT_FAILED;
    case "mcp_custody_lost":
      return McpErrorKind.MCP_ERROR_KIND_CUSTODY_LOST;
    case "mcp_internal_error":
      return McpErrorKind.MCP_ERROR_KIND_INTERNAL;
    case "mcp_result_too_large":
      return McpErrorKind.MCP_ERROR_KIND_RESULT_TOO_LARGE;
  }
}

export class McpConnectorError extends Error {
  constructor(
    readonly code: McpConnectorErrorCode,
    message: string,
    readonly retryStatus?: "retrying" | "exhausted" | "terminal" | undefined,
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = "McpConnectorError";
  }
}

export class McpAgentNotListedError extends Error {
  constructor() {
    super("agent_name names no agent the session lists");
    this.name = "McpAgentNotListedError";
  }
}

export function mcpFailureCause(error: unknown, own: (error: unknown) => boolean = () => false): FailureCause {
  if (error instanceof McpConnectorError || error instanceof McpAgentNotListedError || own(error) || isEngineDependencyError(error)) return causeOf(error);
  return causeOf(`an unclassified ${error instanceof Error ? error.name : typeof error} ended the MCP operation`);
}

export function isEngineDependencyError(error: unknown): boolean {
  return typeof error === "object" && error !== null && engineDependencyErrors.has(error);
}

const engineDependencyErrors = new WeakSet<object>();

export async function fromEngineDependency<T>(call: () => T | PromiseLike<T>): Promise<T> {
  try { return await call(); }
  catch (error) {
    if (typeof error === "object" && error !== null) engineDependencyErrors.add(error);
    throw error;
  }
}
