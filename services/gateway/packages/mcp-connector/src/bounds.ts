import { McpErrorKind, RunMcpToolStatus } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import {
  MaxBindingGeneration,
  MaxIdBytes,
  MaxMcpToolInputJsonBytes,
  MaxSchemaBytes,
  MaxTextBytes,
  MaxTokenBytes,
} from "@tetral/gateway-protocol/src/bounds.js";
import type { ListMcpToolsRequest, ListMcpToolsResponse, RunMcpToolRequest, RunMcpToolResponse } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { ValidationResult } from "@tetral/gateway-protocol/src/bounds.js";
import type { McpExecutorPayload } from "./idempotency.js";

export function validateRunMcpToolRequest(request: RunMcpToolRequest): ValidationResult {
  if (
    invalidBytes(request.workspaceId, MaxIdBytes) ||
    invalidBytes(request.sessionId, MaxIdBytes) ||
    invalidBytes(request.sessionThreadId, MaxIdBytes) ||
    invalidBytes(request.toolUseEventId, MaxIdBytes) ||
    invalidBytes(request.bindingId, MaxIdBytes) ||
    invalidBytes(request.runtimeProcessId, MaxIdBytes) ||
    invalidBytesAllowEmpty(request.agentName, MaxIdBytes) ||
    invalidBindingGeneration(request.bindingGeneration) ||
    invalidBytes(request.runtimeBindingToken, MaxTokenBytes)
  ) {
    return invalidRequest();
  }
  return { ok: true };
}

export function refusedMcpExecutorPayload(payload: McpExecutorPayload): string | undefined {
  if (invalidBytes(payload.mcpServerName, MaxIdBytes) || invalidBytes(payload.toolName, MaxIdBytes)) {
    return "tool not available";
  }
  if (new TextEncoder().encode(payload.inputJson).byteLength > MaxMcpToolInputJsonBytes) {
    return `Invalid input: arguments is larger than the limit of ${MaxMcpToolInputJsonBytes} bytes.`;
  }
  if (!validJsonObject(payload.inputJson, MaxMcpToolInputJsonBytes)) {
    return "Invalid input: arguments is not a JSON object.";
  }
  return undefined;
}

export function validateListMcpToolsRequest(request: ListMcpToolsRequest): ValidationResult {
  if (
    invalidBytes(request.workspaceId, MaxIdBytes) ||
    invalidBytes(request.sessionId, MaxIdBytes) ||
    invalidBytes(request.mcpServerName, MaxIdBytes) ||
    invalidBytesAllowEmpty(request.agentName, MaxIdBytes)
  ) {
    return invalidRequest();
  }
  return { ok: true };
}

export function validateRunMcpToolResponse(response: RunMcpToolResponse): ValidationResult {
  if (invalidBytesAllowEmpty(response.errorMessage, MaxTextBytes)) {
    return invalidRequest();
  }
  if (response.status === RunMcpToolStatus.RUN_MCP_TOOL_STATUS_COMPLETED) {
    return response.resultJson !== undefined && validJsonObject(response.resultJson, Infinity) && response.errorKind === undefined && response.errorMessage === "" && !response.callSent ? { ok: true } : invalidRequest();
  }
  if (
    response.status !== RunMcpToolStatus.RUN_MCP_TOOL_STATUS_RUNTIME_ERROR ||
    response.resultJson !== undefined ||
    response.errorKind === undefined ||
    response.errorKind === McpErrorKind.MCP_ERROR_KIND_UNSPECIFIED ||
    McpErrorKind[response.errorKind] === undefined ||
    (response.callSent && response.errorKind !== McpErrorKind.MCP_ERROR_KIND_CONNECTION_FAILED && response.errorKind !== McpErrorKind.MCP_ERROR_KIND_TIMEOUT && response.errorKind !== McpErrorKind.MCP_ERROR_KIND_INVALID_INPUT)
  ) {
    return invalidRequest();
  }
  return { ok: true };
}

export function validateListMcpToolsResponse(response: ListMcpToolsResponse): ValidationResult {
  if (invalidBytesAllowEmpty(response.serverTitle, MaxTextBytes)) {
    return invalidRequest();
  }
  for (const tool of response.tools) {
    if (
      invalidBytes(tool.name, MaxIdBytes) ||
      invalidBytesAllowEmpty(tool.title, MaxTextBytes) ||
      invalidBytesAllowEmpty(tool.description, MaxTextBytes) ||
      !validJsonObject(tool.inputSchemaJson, MaxSchemaBytes) ||
      (tool.outputSchemaJson !== undefined && !validJsonObject(tool.outputSchemaJson, MaxSchemaBytes))
    ) {
      return invalidRequest();
    }
  }
  for (const omitted of response.omittedTools) {
    if (invalidBytes(omitted.name, MaxIdBytes) || omitted.reason !== "builtin_name_collision") {
      return invalidRequest();
    }
  }
  return { ok: true };
}

function invalidBytes(value: string, limit: number): boolean {
  return value.length === 0 || new TextEncoder().encode(value).byteLength > limit;
}

function invalidBindingGeneration(value: number): boolean {
  return !Number.isInteger(value) || value <= 0 || value > MaxBindingGeneration;
}

function invalidBytesAllowEmpty(value: string, limit: number): boolean {
  return new TextEncoder().encode(value).byteLength > limit;
}

function validJsonObject(value: string, limit: number): boolean {
  if (invalidBytes(value, limit)) {
    return false;
  }
  try {
    const parsed = JSON.parse(value) as unknown;
    return typeof parsed === "object" && parsed !== null && !Array.isArray(parsed);
  } catch {
    return false;
  }
}

function invalidRequest(): ValidationResult {
  return { ok: false, message: "invalid internal request" };
}
