import { describe, expect, test } from "bun:test";
import { McpErrorKind, RunMcpToolStatus } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { MaxIdBytes, MaxMcpToolInputJsonBytes } from "@tetral/gateway-protocol/src/bounds.js";
import { validateListMcpToolsRequest, validateListMcpToolsResponse, refusedMcpExecutorPayload, validateRunMcpToolRequest, validateRunMcpToolResponse } from "../../src/bounds.js";

const invalid = { ok: false, message: "invalid internal request" } as const;

describe("MCP connector bounds", () => {
  test("accepts exact 64 KiB input JSON and rejects one byte over", () => {
    const request = {
      workspaceId: "workspace-1",
      sessionId: "session-1",
      sessionThreadId: "thread-1",
      toolUseEventId: "event-1",
      bindingId: "binding-1",
      bindingGeneration: 1,
      runtimeProcessId: "process-test",
      runtimeBindingToken: "token-1",
      agentName: "",
    };
    expect(validateRunMcpToolRequest(request)).toEqual({ ok: true });
    expect(validateRunMcpToolRequest({ ...request, agentName: "reviewer" })).toEqual({ ok: true });
    expect(validateRunMcpToolRequest({ ...request, agentName: "a".repeat(MaxIdBytes + 1) })).toEqual(invalid);
    const executor = { mcpServerName: "server-1", toolName: "tool-1", inputJson: jsonObjectAtBytes(MaxMcpToolInputJsonBytes) };
    expect(Buffer.byteLength(executor.inputJson, "utf8")).toBe(MaxMcpToolInputJsonBytes);
    expect(refusedMcpExecutorPayload(executor)).toBeUndefined();
    expect(refusedMcpExecutorPayload({
      ...executor,
      inputJson: jsonObjectAtBytes(MaxMcpToolInputJsonBytes + 1),
    })).toBe("Invalid input: arguments is larger than the limit of 65536 bytes.");
  });

  test("accepts a listing request with or without an agent name", () => {
    const request = { workspaceId: "workspace-1", sessionId: "session-1", mcpServerName: "github", agentName: "", refresh: false };
    expect(validateListMcpToolsRequest(request)).toEqual({ ok: true });
    expect(validateListMcpToolsRequest({ ...request, agentName: "reviewer", refresh: true })).toEqual({ ok: true });
    expect(validateListMcpToolsRequest({ ...request, mcpServerName: "" })).toEqual(invalid);
  });

  test("accepts a completed answer only with an object result and no error", () => {
    const completed = { status: RunMcpToolStatus.RUN_MCP_TOOL_STATUS_COMPLETED, resultJson: "{\"content\":[]}", errorMessage: "", callSent: false };
    expect(validateRunMcpToolResponse(completed)).toEqual({ ok: true });
    expect(validateRunMcpToolResponse({ ...completed, resultJson: "[]" })).toEqual(invalid);
    expect(validateRunMcpToolResponse({ ...completed, resultJson: undefined })).toEqual(invalid);
    expect(validateRunMcpToolResponse({ ...completed, errorKind: McpErrorKind.MCP_ERROR_KIND_INTERNAL })).toEqual(invalid);
    expect(validateRunMcpToolResponse({ ...completed, callSent: true })).toEqual(invalid);
  });

  test("accepts call_sent only on connection failures, timeouts and invalid input", () => {
    const failed = { status: RunMcpToolStatus.RUN_MCP_TOOL_STATUS_RUNTIME_ERROR, errorMessage: "failed", callSent: true };
    expect(validateRunMcpToolResponse({ ...failed, errorKind: McpErrorKind.MCP_ERROR_KIND_CONNECTION_FAILED })).toEqual({ ok: true });
    expect(validateRunMcpToolResponse({ ...failed, errorKind: McpErrorKind.MCP_ERROR_KIND_TIMEOUT })).toEqual({ ok: true });
    expect(validateRunMcpToolResponse({ ...failed, errorKind: McpErrorKind.MCP_ERROR_KIND_INVALID_INPUT })).toEqual({ ok: true });
    expect(validateRunMcpToolResponse({ ...failed, errorKind: McpErrorKind.MCP_ERROR_KIND_INTERNAL })).toEqual(invalid);
    expect(validateRunMcpToolResponse({ ...failed, callSent: false, errorKind: McpErrorKind.MCP_ERROR_KIND_INTERNAL })).toEqual({ ok: true });
    expect(validateRunMcpToolResponse({ ...failed, errorKind: McpErrorKind.MCP_ERROR_KIND_RESULT_TOO_LARGE })).toEqual(invalid);
    expect(validateRunMcpToolResponse({ ...failed, callSent: false, errorKind: McpErrorKind.MCP_ERROR_KIND_RESULT_TOO_LARGE })).toEqual({ ok: true });
    expect(validateRunMcpToolResponse({ ...failed, callSent: false, errorKind: undefined })).toEqual(invalid);
    expect(validateRunMcpToolResponse({ ...failed, callSent: false, errorKind: McpErrorKind.MCP_ERROR_KIND_INTERNAL, resultJson: "{}" })).toEqual(invalid);
  });

  test("accepts only the literal platform-collision omission reason", () => {
    const response = {
      tools: [],
      serverTitle: "",
      omittedTools: [{ name: "memory", reason: "builtin_name_collision" }],
    };

    expect(validateListMcpToolsResponse(response)).toEqual({ ok: true });
    expect(validateListMcpToolsResponse({
      ...response,
      omittedTools: [{ name: "memory", reason: "some_other_reason" }],
    })).toEqual(invalid);
  });

  test("accepts tools without a title or description and checks the output schema", () => {
    const tool = { name: "read", title: "", description: "", inputSchemaJson: "{\"type\":\"object\"}" };
    expect(validateListMcpToolsResponse({ tools: [tool], omittedTools: [], serverTitle: "GitHub" })).toEqual({ ok: true });
    expect(validateListMcpToolsResponse({ tools: [{ ...tool, outputSchemaJson: "{\"type\":\"object\"}" }], omittedTools: [], serverTitle: "" })).toEqual({ ok: true });
    expect(validateListMcpToolsResponse({ tools: [{ ...tool, outputSchemaJson: "\"text\"" }], omittedTools: [], serverTitle: "" })).toEqual(invalid);
  });
});

function jsonObjectAtBytes(bytes: number): string {
  return `{"value":"${"x".repeat(bytes - Buffer.byteLength('{"value":""}', "utf8"))}"}`;
}
