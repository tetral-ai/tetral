import { describe, expect, test } from "bun:test";
import { createHmac } from "node:crypto";
import { Metadata, status } from "@grpc/grpc-js";
import type { CallOptions, ServiceError } from "@grpc/grpc-js";
import { McpErrorKind, RunMcpToolStatus } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { RunMcpToolRequest } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { createRuntimeBindingTokenVerifier } from "@tetral/gateway-protocol/src/binding-token.js";
import { AgentControllerMcpToolResultIdempotencyStore } from "../../src/agent-controller-client.js";
import { McpAgentNotListedError, McpConnectorError } from "../../src/errors.js";
import { diagnosticDefaults } from "@tetral/ts-observability";
import { createJsonLogger } from "../../src/logger.js";
import type { McpConnectorLogRecord } from "../../src/logger.js";
import { McpConnectorMetricsRegistry } from "../../src/metrics.js";
import { MCP_FAILURE_KIND_METADATA_KEY, McpConnectorServiceShell, GrpcStatusError } from "../../src/service.js";
import type { ClaimMcpToolResultRequest, ClaimMcpToolResultResponse, CommitMcpToolResultRequest, CommitMcpToolResultResponse, RelinquishMcpToolResultRequest, RelinquishMcpToolResultResponse } from "@tetral/gateway-protocol/src/gen-agent-controller/tetral/agent_controller/v1/agent_controller.js";
import type { McpAuthenticator, McpCallProgress, McpClient, McpClientTool, McpConnectorLogger, McpToolList } from "../../src/service.js";
import { InMemoryMcpIdempotencyStore } from "../fixtures/in-memory-idempotency.js";
import type { McpExecutorPayload, McpIdempotencyContext, McpIdempotencyStore } from "../../src/idempotency.js";
import type { McpCallToolResult } from "../../src/formatter.js";
import { base64, pngBytes } from "../fixtures/images.js";
import type { RuntimeBindingRequestIdentity } from "@tetral/gateway-protocol/src/binding-token.js";

const RuntimeId = "runtime_mcp_connector";
const BindingTokenKey = "gateway-runtime-binding-token-test-key-32";

describe("McpConnectorServiceShell", () => {
  test("shutdown rejects an unjoined list worker and keeps its completion owned", async () => {
    const lines: string[] = [];
    const logger = createJsonLogger({ write: line => lines.push(line) });
    let release!: () => void;
    const held=new Promise<void>(resolve=>{release=resolve;});
    const client=new RecordingMcpClient();
    const original=client.listTools.bind(client);
    client.listTools=async (...args)=>{await held;return original(...args);};
    const service=createService(client,logger);
    const worker=service.listMcpTools(validListRequest(),new Metadata());
    await new Promise(resolve=>setTimeout(resolve,1));
    let completed=false;
    const shutdown=service.shutdown(new Date(Date.now()+30));
    const observed=shutdown.then(()=>{completed=true;},error=>{completed=true;return error;});
    await new Promise(resolve=>setTimeout(resolve,45));expect(completed).toBe(false);
    release();
expect(await observed).toBeInstanceOf(Error);
    expect(service.metricsText()).toContain('operation="shutdown_drain",outcome="timeout"} 1');
    expect(service.metricsText()).toContain('operation="shutdown_cancel_join",outcome="timeout"} 1');await worker;
    const phases = lines.map(line => JSON.parse(line)).filter(record => record.event === "workload.shutdown.phase_completed");
    expect(phases.map(record => record.operation)).toEqual(["shutdown_drain", "shutdown_cancel_join"]);
    for (const record of phases) {
      expect(record["service.instance.id"]).toBeString();
      expect(record["metric.observation.count"]).toBe(1);
      expect(record["duration.seconds"]).toBeGreaterThan(0);
      expect(service.metricsText()).toContain(`tetral_long_operation_duration_seconds_sum{service="mcp-connector",operation="${record.operation}",outcome="timeout"} ${record["duration.seconds"]}`);
    }
    logger.close();
    await service.shutdown(new Date(Date.now()+30));
    const operationCounts=(text:string)=>Object.fromEntries(text.split("\n")
      .filter(line=>line.startsWith("tetral_long_operation_duration_seconds_count{")&&/operation="(ListMcpTools|RunMcpTool)"/.test(line))
      .map(line=>[line.slice(0,line.lastIndexOf(" ")),Number(line.slice(line.lastIndexOf(" ")+1))]));
    const countsBefore=operationCounts(service.metricsText());
    expect(Object.keys(countsBefore).filter(series=>series.includes('outcome="rejected"'))).toEqual([]);
    const callsBefore=client.calls.length;
    await expect(service.listMcpTools(validListRequest(),new Metadata())).rejects.toMatchObject({code:status.UNAVAILABLE});
    await expect(service.runMcpTool(validRunRequest(),new Metadata())).rejects.toMatchObject({code:status.UNAVAILABLE});
    expect(client.calls).toHaveLength(callsBefore);
    expect(operationCounts(service.metricsText())).toEqual({
      ...countsBefore,
      'tetral_long_operation_duration_seconds_count{service="mcp-connector",operation="ListMcpTools",outcome="rejected"}':1,
      'tetral_long_operation_duration_seconds_count{service="mcp-connector",operation="RunMcpTool",outcome="rejected"}':1,
    });
  });
  test("surfaces configured-server resolution rejection from the client owner", async () => {
    const client = new RecordingMcpClient();
    client.listToolsError = new McpConnectorError("mcp_invalid_input", "Configured MCP server is unsupported.");
    const service = createService(client);

    await expect(service.listMcpTools(validListRequest({ mcpServerName: "not-github" }), new Metadata())).rejects.toMatchObject({ code: "mcp_invalid_input" });

    expect(client.calls).toEqual(["listTools"]);
  });

  test("omits platform collisions while leaving family collisions to AgentController", async () => {
    const client = new RecordingMcpClient();
    const platformNames = [
      "memory",
      "spawn_agent",
      "send_message",
      "wait_agent",
      "interrupt_agent",
      "close_agent",
      "resume_agent",
      "list_agents",
    ];
    const familyNames = ["Bash", "Read", "Write", "Edit", "Glob", "Grep", "exec_command", "write_stdin", "view_image", "apply_patch"];
    const passingTools = [
      { name: "create_issue", description: "Create an issue.", inputSchema: { required: ["title"], type: "object" } },
      ...familyNames.map((name) => ({ name, description: `${name} family collision.`, inputSchema: { type: "object" } })),
    ];
    client.tools = [
      ...passingTools,
      { name: "disabled_tool", description: "Hidden.", inputSchema: { type: "object" }, enabled: false },
      ...platformNames.map((name) => ({ name, description: `${name} platform collision.`, inputSchema: { type: "object" } })),
    ];
    const logger = new MemoryLogger();
    const service = createService(client, logger);

    const response = await service.listMcpTools(validListRequest(), new Metadata());

    expect(response.tools.map((tool) => tool.name)).toEqual(passingTools.map((tool) => tool.name));
    expect(response.omittedTools).toEqual(platformNames.map((name) => ({ name, reason: "builtin_name_collision" })));
    expect(Object.keys(response).sort()).toEqual(["omittedTools", "serverTitle", "tools"]);
    const omittedIndexes = (logger.records as Array<Record<string, unknown>>)
      .map((record, index) => (record["event.kind"] === "mcp_manifest_tool_omitted" ? index : -1))
      .filter((index) => index >= 0);
    const warningRecords = omittedIndexes.map((index) => logger.records[index] as Record<string, unknown>);
    expect(warningRecords).toHaveLength(platformNames.length);
    expect(omittedIndexes.map((index) => logger.levels[index])).toEqual(platformNames.map(() => "warn"));
    expect(warningRecords.map((record) => record["mcp.tool.name"])).toEqual(platformNames);
    for (const record of warningRecords) {
      expect(record).toMatchObject({
        operation: "mcp_manifest_list",
        component: "mcp-connector",
        "workspace.id": "wksp_1",
        "session.id": "sesn_1",
        "mcp.server.name": "github",
        reason: "builtin_name_collision",
        "mcp.omission.reason": "builtin_name_collision",
      });
      expect(record).not.toHaveProperty("severity");
    }
    expect(logger.records).toContainEqual(expect.objectContaining({
      event: "mcp_manifest_listed",
      "event.kind": "mcp_manifest_listed",
      operation: "mcp_manifest_list",
      component: "mcp-connector",
      "workspace.id": "wksp_1",
      "session.id": "sesn_1",
      "mcp.server.name": "github",
      "mcp.tool_count": passingTools.length,
    }));
    expect(JSON.stringify(logger.records)).not.toContain("Authorization");
    expect(JSON.stringify(logger.records)).not.toContain("Bearer");
    expect(JSON.stringify(logger.records)).not.toContain("manifest_etag");
  });

  test("answers each listed tool with its title, schemas and hints and the server title", async () => {
    const client = new RecordingMcpClient();
    client.serverTitle = "GitHub";
    client.tools = [
      { name: "create_issue", title: "Create issue", description: "Create an issue.", inputSchema: { type: "object", properties: { title: { type: "string" } } }, outputSchema: { type: "object", properties: { number: { type: "integer" } } }, readOnlyHint: false, destructiveHint: false, idempotentHint: true, openWorldHint: true },
      { name: "tree", description: "", inputSchema: { $defs: { node: { type: "object", properties: { child: { $ref: "#/$defs/node" } } } }, $ref: "#/$defs/node" } },
    ];
    const service = createService(client);

    const response = await service.listMcpTools(validListRequest(), new Metadata());

    expect(response).toEqual({
      serverTitle: "GitHub",
      omittedTools: [],
      tools: [
        { name: "create_issue", title: "Create issue", description: "Create an issue.", inputSchemaJson: '{"properties":{"title":{"type":"string"}},"type":"object"}', outputSchemaJson: '{"properties":{"number":{"type":"integer"}},"type":"object"}', readOnlyHint: false, destructiveHint: false, idempotentHint: true, openWorldHint: true },
        { name: "tree", title: "", description: "", inputSchemaJson: '{"$defs":{"node":{"properties":{"child":{"$ref":"#/$defs/node"}},"type":"object"}},"$ref":"#/$defs/node"}' },
      ],
    });
  });

  test("passes the agent name and refresh to the client and answers an unlisted agent as an invalid argument", async () => {
    const client = new RecordingMcpClient();
    const service = createService(client);

    await service.listMcpTools(validListRequest({ agentName: "reviewer", refresh: true }), new Metadata());
    expect(client.listInputs).toEqual([{ workspaceId: "wksp_1", sessionId: "sesn_1", mcpServerName: "github", agentName: "reviewer", refresh: true }]);

    client.listToolsError = new McpAgentNotListedError();
    await expect(service.listMcpTools(validListRequest({ agentName: "stranger" }), new Metadata())).rejects.toMatchObject({
      code: status.INVALID_ARGUMENT,
      message: "agent_name names no agent the session lists",
    });

    const store = new InMemoryMcpIdempotencyStore(durableExecutor());
    client.callToolError = new McpAgentNotListedError();
    const running = createService(client, new MemoryLogger(), undefined, store);
    await expect(running.runMcpTool(validRunRequest({ agentName: "stranger" }), new Metadata())).rejects.toMatchObject({
      code: status.INVALID_ARGUMENT,
      message: "agent_name names no agent the session lists",
    });
    expect(client.callToolInputs.at(-1)).toEqual({ toolName: "create_issue", agentName: "stranger", input: {} });
    expect(store.relinquished).toEqual(["sevt_tool_1"]);
  });

  test("preserves default tools and all four Actions tools through manifest composition", async () => {
    const client = new RecordingMcpClient();
    const defaultTools = ["create_issue", "create_pull_request", "get_file_contents"];
    const actionsTools = ["actions_list", "actions_get", "get_job_logs", "actions_run_trigger"];
    client.tools = [...defaultTools, ...actionsTools].map((name) => ({
      name,
      description: `${name} tool.`,
      inputSchema: { type: "object" },
    }));
    const service = createService(client);

    const response = await service.listMcpTools(validListRequest(), new Metadata());

    expect(response.tools.map((tool) => tool.name)).toEqual([...defaultTools, ...actionsTools]);
    expect(response.omittedTools).toEqual([]);
  });

  test("runs a controlled Actions trigger call through the normal MCP execution route", async () => {
    const client = new RecordingMcpClient();
    client.callToolResult = { content: [{ type: "text", text: "workflow queued" }] };
    const store = new InMemoryMcpIdempotencyStore({
      mcpServerName: "github",
      toolName: "actions_run_trigger",
      inputJson: JSON.stringify({ method: "run_workflow", owner: "tetral-ai", repo: "tetral", workflow_id: "ci.yaml", ref: "main" }),
    });
    const service = createService(client, new MemoryLogger(), undefined, store);

    const response = await service.runMcpTool(validRunRequest(), new Metadata());

    expect(response).toEqual(completed({ content: [{ type: "text", text: "workflow queued" }] }));
    expect(client.callToolInputs).toEqual([
      { toolName: "actions_run_trigger", agentName: "", input: { method: "run_workflow", owner: "tetral-ai", repo: "tetral", workflow_id: "ci.yaml", ref: "main" } },
    ]);
  });

  test("delivers a permission-denied Actions call as a completed result that carries isError", async () => {
    const client = new RecordingMcpClient();
    client.callToolResult = {
      isError: true,
      content: [{ type: "text", text: "Resource not accessible by integration" }],
    };
    const store = new InMemoryMcpIdempotencyStore({
      mcpServerName: "github",
      toolName: "actions_run_trigger",
      inputJson: JSON.stringify({ method: "run_workflow", owner: "tetral-ai", repo: "tetral", workflow_id: "ci.yaml", ref: "main" }),
    });
    const service = createService(client, new MemoryLogger(), undefined, store);

    const response = await service.runMcpTool(validRunRequest(), new Metadata());

    expect(response).toEqual(completed({ content: [{ type: "text", text: "Resource not accessible by integration" }], isError: true }));
  });

  test("keeps discovery, notification, and Tool settlement independent of logger failure", async () => {
    const client = new RecordingMcpClient();
    const throwingLogger: McpConnectorLogger = {
      info: () => { throw new Error("telemetry sink unavailable"); },
      error: () => { throw new Error("telemetry sink unavailable"); },
    };
    const service = createService(client, throwingLogger);

    const listed = await service.listMcpTools(validListRequest(), new Metadata());
    expect(listed.tools.map((tool) => tool.name)).toEqual(["create_issue"]);

    await expect(service.runMcpTool(validRunRequest(), authorizationMetadata())).resolves.toEqual(completed({ content: [{ type: "text", text: "ok" }] }));
    await expect(service.runMcpTool(validRunRequest({
      toolUseEventId: "sevt_tool_rejected",
      runtimeBindingToken: "invalid-binding-token",
    }), authorizationMetadata())).rejects.toMatchObject({ code: status.PERMISSION_DENIED });
  });

  test("classifies only bounded initial discovery failures with private metadata", async () => {
    const cases = [
      [new McpConnectorError("mcp_credential_required", "MCP server requires a configured credential.", "terminal"), status.FAILED_PRECONDITION, "credential_unavailable"],
      [new McpConnectorError("mcp_authentication_failed", "MCP authentication failed after refresh.", "terminal"), status.FAILED_PRECONDITION, "credential_unavailable"],
      [new McpConnectorError("mcp_connection_failed", "MCP connection retries exhausted.", "exhausted"), status.UNAVAILABLE, "server_unavailable"],
      [new McpConnectorError("mcp_connection_failed", "MCP credential refresh is unavailable.", "terminal"), status.UNAVAILABLE, "server_unavailable"],
      [new McpConnectorError("mcp_timeout", "MCP tool discovery timed out."), status.DEADLINE_EXCEEDED, "discovery_timeout"],
    ] as const;
    for (const [failure, code, kind] of cases) {
      const client = new RecordingMcpClient();
      const logger = new MemoryLogger();
      client.listToolsError = failure;

      const error = await createService(client, logger)
        .listMcpTools(validListRequest(), new Metadata())
        .then(() => undefined, (caught: unknown) => caught);

      expect(error).toBeInstanceOf(GrpcStatusError);
      expect(error).toMatchObject({ code, message: "mcp manifest discovery failed" });
      expect((error as GrpcStatusError).metadata.get(MCP_FAILURE_KIND_METADATA_KEY)).toEqual([kind]);
      expect(logger.records).toEqual([expect.objectContaining({
        event: "mcp_manifest_discovery_failed",
        "workspace.id": "wksp_1",
        "session.id": "sesn_1",
        "mcp.server.name": "github",
        "mcp.failure.kind": kind,
        "error.code": kind,
        "error.message": failure.message,
      })]);
      expect((error as GrpcStatusError).message).not.toContain(failure.message);
    }

    const retrying = new RecordingMcpClient();
    retrying.listToolsError = new McpConnectorError("mcp_connection_failed", "still reconnecting", "retrying");
    const error = await createService(retrying).listMcpTools(validListRequest(), new Metadata())
      .then(() => undefined, (caught: unknown) => caught);
    expect(error).toBe(retrying.listToolsError);
  });

  test("runs tools through result preparation and replays the same durable Tool without re-calling the client", async () => {
    const client = new RecordingMcpClient();
    client.resultText = "created";
    const service = createService(client);
    const request = validRunRequest();

    const first = await service.runMcpTool(request, new Metadata());
    const second = await service.runMcpTool(request, new Metadata());

    expect(first).toEqual(completed({ content: [{ type: "text", text: "created" }] }));
    expect(second).toEqual(first);
    expect(client.calls).toEqual(["callTool"]);
  });

  test("cold MCP manifest restores approved pending call after binding replacement", async () => {
    const client = new RecordingMcpClient();
    client.resultText = "cold approved result";
    const service = createService(client);
    const replacementIdentity: RuntimeBindingRequestIdentity = {
      workspaceId: "wksp_1",
      sessionId: "sesn_1",
      sessionThreadId: "thrd_1",
      bindingId: "bind_2",
      bindingGeneration: 43,
      runtimeProcessId: "process-test",
    };

    const response = await service.runMcpTool(validRunRequest({
      bindingId: replacementIdentity.bindingId,
      bindingGeneration: replacementIdentity.bindingGeneration,
      runtimeProcessId: replacementIdentity.runtimeProcessId,
      runtimeBindingToken: signedRuntimeBindingToken(replacementIdentity, RuntimeId),
    }), new Metadata());

    expect(response).toEqual(completed({ content: [{ type: "text", text: "cold approved result" }] }));
    expect(client.calls.filter((call) => call === "callTool")).toHaveLength(1);
    expect(client.calls.filter((call) => call === "listTools")).toHaveLength(0);
  });

  test("answers a concurrent same-Tool retry as in flight without a second call", async () => {
    const client = new RecordingMcpClient();
    client.resultText = "created";
    const gate = deferred<void>();
    client.callToolDelay = gate.promise;
    const service = createService(client);
    const request = validRunRequest();

    const first = service.runMcpTool(request, new Metadata());
    await waitFor(() => client.calls.length === 1);
    const second = await service.runMcpTool(request, new Metadata());

    expect(second).toEqual(inFlight());
    gate.resolve();
    expect(await first).toEqual(completed({ content: [{ type: "text", text: "created" }] }));
    expect(client.calls).toEqual(["callTool"]);
  });

  test("commits images through Agent Controller and answers its stored result with refs only", async () => {
    const agentController = new RecordingMcpToolResultAgentControllerClient();
    const client = new RecordingMcpClient();
    const image = pngBytes(2, 3);
    client.callToolResult = { content: [{ type: "image", data: base64(image), mimeType: "image/png" }] };
    const service = createService(client, new MemoryLogger(), undefined, agentControllerBackedStore(agentController));

    const response = await service.runMcpTool(validRunRequest(), authorizationMetadata());

    expect(response).toEqual(completed({ content: [{ type: "image", attachment_ref: "att_agent_controller_1", size_bytes: image.byteLength, mimeType: "image/png" }] }));
    expect(agentController.commitCalls).toHaveLength(1);
    expect(agentController.commitCalls[0]?.inlineMedia).toEqual([{ data: image, mime: "image/png", suggestedFilename: "mcp-image-1.png" }]);
    expect(agentController.commitCalls[0]?.resultJson).toBe(JSON.stringify({ content: [{ type: "image", attachment_ref: "", size_bytes: image.byteLength, mimeType: "image/png" }] }));
  });

  test("stores two images and an image blob, omits audio, and answers the committed result", async () => {
    const client = new RecordingMcpClient();
    const first = pngBytes(10, 10);
    const second = pngBytes(20, 20);
    const blob = pngBytes(30, 30);
    client.callToolResult = {
      content: [
        { type: "image", data: base64(first), mimeType: "image/png" },
        { type: "image", data: base64(second), mimeType: "image/png" },
        { type: "resource", resource: { uri: "file:///chart.png", mimeType: "image/png", blob: base64(blob) } },
        { type: "audio", data: base64(new Uint8Array(4)), mimeType: "audio/wav" },
      ],
      structuredContent: { charts: 3 },
    };
    const store = new InMemoryMcpIdempotencyStore(durableExecutor());
    const service = createService(client, new MemoryLogger(), undefined, store);

    const response = await service.runMcpTool(validRunRequest(), new Metadata());

    expect(response).toEqual(completed({
      content: [
        { type: "image", attachment_ref: "att_1", size_bytes: first.byteLength, mimeType: "image/png" },
        { type: "image", attachment_ref: "att_2", size_bytes: second.byteLength, mimeType: "image/png" },
        { type: "resource", resource: { uri: "file:///chart.png", mimeType: "image/png", attachment_ref: "att_3", size_bytes: blob.byteLength } },
        { type: "text", text: "[Binary MCP content omitted: audio/wav, 4 bytes]" },
      ],
      structuredContent: { charts: 3 },
    }));
    expect(store.media).toEqual([
      { attachmentRef: "att_1", media: { data: first, mime: "image/png", suggestedFilename: "mcp-image-1.png" } },
      { attachmentRef: "att_2", media: { data: second, mime: "image/png", suggestedFilename: "mcp-image-2.png" } },
      { attachmentRef: "att_3", media: { data: blob, mime: "image/png", suggestedFilename: "chart.png" } },
    ]);
  });

  test("answers a result over a bound as too large, stores nothing and keeps the claim", async () => {
    const client = new RecordingMcpClient();
    client.sendBeforeAnswer = true;
    client.callToolResult = { content: [{ type: "resource", resource: { uri: "https://example.com/big.bin", mimeType: "application/octet-stream", blob: base64(new Uint8Array(10_485_761)) } }] };
    const store = new InMemoryMcpIdempotencyStore(durableExecutor());
    const service = createService(client, new MemoryLogger(), undefined, store);

    const response = await service.runMcpTool(validRunRequest(), new Metadata());

    expect(response).toEqual({
      status: RunMcpToolStatus.RUN_MCP_TOOL_STATUS_RUNTIME_ERROR,
      errorKind: McpErrorKind.MCP_ERROR_KIND_RESULT_TOO_LARGE,
      errorMessage: "MCP tool result is too large: the result's media decode to 10485761 bytes; the limit is 10485760 bytes.",
      callSent: false,
    });
    expect(store.commits).toEqual([]);
    expect(store.relinquished).toEqual([]);
    expect(store.keptClaims).toEqual(["sevt_tool_1"]);
  });

  test("tells its store of the claim it keeps when a call failed after it was sent, and of none when the call failed before", async () => {
    const client = new RecordingMcpClient();
    client.sendBeforeAnswer = true;
    client.callToolError = new McpConnectorError("mcp_connection_failed", "The MCP connection closed before the tool answered.", "terminal");
    const store = new InMemoryMcpIdempotencyStore(durableExecutor());
    const service = createService(client, new MemoryLogger(), undefined, store);

    await expect(service.runMcpTool(validRunRequest(), new Metadata())).resolves.toEqual(runtimeError(McpErrorKind.MCP_ERROR_KIND_CONNECTION_FAILED, "The MCP connection closed before the tool answered.", true));
    expect([store.keptClaims, store.relinquished, store.commits]).toEqual([["sevt_tool_1"], [], []]);

    const unsent = new RecordingMcpClient();
    unsent.callToolError = new McpConnectorError("mcp_connection_failed", "The MCP server could not be reached.", "terminal");
    const other = new InMemoryMcpIdempotencyStore(durableExecutor());
    await expect(createService(unsent, new MemoryLogger(), undefined, other).runMcpTool(validRunRequest(), new Metadata())).resolves.toEqual(runtimeError(McpErrorKind.MCP_ERROR_KIND_CONNECTION_FAILED, "The MCP server could not be reached."));
    expect([other.keptClaims, other.relinquished, other.commits]).toEqual([[], ["sevt_tool_1"], []]);
  });

  test("drops the result of a commit Agent Controller answers as stale", async () => {
    const client = new RecordingMcpClient();
    const store = new InMemoryMcpIdempotencyStore(durableExecutor());
    store.staleOnStore = true;
    const service = createService(client, new MemoryLogger(), undefined, store);

    await expect(service.runMcpTool(validRunRequest(), new Metadata())).resolves.toEqual(runtimeError(McpErrorKind.MCP_ERROR_KIND_CUSTODY_LOST, "MCP tool execution lost runtime custody."));
    expect(store.commits).toEqual([]);
    expect(store.relinquished).toEqual([]);
  });

  test("relinquishes the claim of a call that failed before it was sent so a retry runs it", async () => {
    const agentController = new RecordingMcpToolResultAgentControllerClient();
    const client = new RecordingMcpClient();
    client.callToolError = new McpConnectorError("mcp_connection_failed", "The MCP server could not be reached.", "terminal");
    const service = createService(client, new MemoryLogger(), undefined, agentControllerBackedStore(agentController));

    await expect(service.runMcpTool(validRunRequest(), authorizationMetadata())).resolves.toEqual(runtimeError(McpErrorKind.MCP_ERROR_KIND_CONNECTION_FAILED, "The MCP server could not be reached."));
    expect(agentController.relinquishCalls).toHaveLength(1);
    expect(agentController.claims.size).toBe(0);
    expect(agentController.commitCalls).toEqual([]);

    client.callToolError = undefined;
    client.resultText = "reacquired";
    await expect(service.runMcpTool(validRunRequest(), authorizationMetadata())).resolves.toEqual(completed({ content: [{ type: "text", text: "reacquired" }] }));
    expect(client.calls).toEqual(["callTool", "callTool"]);
  });

  test("keeps the claim of a call that failed after it was sent and reports it sent", async () => {
    const agentController = new RecordingMcpToolResultAgentControllerClient();
    const client = new RecordingMcpClient();
    client.sendBeforeAnswer = true;
    client.callToolError = new McpConnectorError("mcp_connection_failed", "The MCP connection closed before the tool answered.", "terminal");
    const service = createService(client, new MemoryLogger(), undefined, agentControllerBackedStore(agentController));

    await expect(service.runMcpTool(validRunRequest(), authorizationMetadata())).resolves.toEqual(runtimeError(McpErrorKind.MCP_ERROR_KIND_CONNECTION_FAILED, "The MCP connection closed before the tool answered.", true));
    expect(agentController.relinquishCalls).toEqual([]);
    expect(agentController.commitCalls).toEqual([]);
    await expect(service.runMcpTool(validRunRequest(), authorizationMetadata())).resolves.toEqual(inFlight());
    expect(client.calls).toEqual(["callTool"]);
  });

  test("maps a live AgentController MCP claim to retryable runtime_error without client I/O", async () => {
    const agentController = new RecordingMcpToolResultAgentControllerClient();
    agentController.inFlight = true;
    const client = new RecordingMcpClient();
    const service = createService(client, new MemoryLogger(), undefined, agentControllerBackedStore(agentController));

    const response = await service.runMcpTool(validRunRequest(), authorizationMetadata());

    expect(response).toEqual(inFlight());
    expect(client.calls).toEqual([]);
    expect(agentController.claimCalls).toHaveLength(1);
    expect(agentController.commitCalls).toHaveLength(0);
  });

  test("stops stale-custody MCP claims before external tool execution", async () => {
    const client = new RecordingMcpClient();
    const service = createService(
      client,
      new MemoryLogger(),
      undefined,
      new StaleCustodyIdempotencyStore(),
    );

    const response = await service.runMcpTool(validRunRequest(), authorizationMetadata());

    expect(response).toEqual(runtimeError(McpErrorKind.MCP_ERROR_KIND_CUSTODY_LOST, "MCP tool execution lost runtime custody."));
    expect(client.calls).toEqual([]);
  });

  test("relinquishes the exact claim on a rejected executor or configured-server resolution and stores nothing", async () => {
    for (const executor of [
      { ...durableExecutor(), inputJson: "[]" },
      { ...durableExecutor(), toolName: "" },
      { ...durableExecutor(), mcpServerName: "unsupported-installed" },
    ]) {
      const store = new RecordingExecutorRejectionStore(executor);
      const client = new RecordingMcpClient();
      const resolutionRejected=executor.mcpServerName==="unsupported-installed";
      if(resolutionRejected)client.callToolError=new McpConnectorError("mcp_invalid_input","Configured MCP server is unavailable or unsupported.");
      const response = await createService(
        client,
        new MemoryLogger(),
        undefined,
        store,
      ).runMcpTool(validRunRequest(), authorizationMetadata());

      expect(response).toEqual(resolutionRejected
        ? runtimeError(McpErrorKind.MCP_ERROR_KIND_INVALID_INPUT, "Configured MCP server is unavailable or unsupported.")
        : runtimeError(McpErrorKind.MCP_ERROR_KIND_INTERNAL, "internal error"));
      expect(client.calls).toEqual(resolutionRejected?["callTool"]:[]);
      expect(store.stores).toEqual([]);
      expect(store.failures.map(context => context.claimId)).toEqual([store.claimContext!.claimId]);
      expect(store.claimKey).toEqual({toolUseEventId:validRunRequest().toolUseEventId});
    }
  });

  test("fences same-replica concurrent AgentController-backed delivery before second MCP call", async () => {
    const agentController = new RecordingMcpToolResultAgentControllerClient();
    const client = new RecordingMcpClient();
    const gate = deferred<void>();
    client.callToolDelay = gate.promise;
    const service = createService(client, new MemoryLogger(), undefined, agentControllerBackedStore(agentController));
    const request = validRunRequest();

    const first = service.runMcpTool(request, authorizationMetadata());
    await waitFor(() => client.calls.length === 1);
    const second = await service.runMcpTool(request, authorizationMetadata());

    expect(second).toEqual(inFlight());
    expect(client.calls).toEqual(["callTool"]);
    expect(agentController.claimCalls).toHaveLength(2);
    expect(agentController.commitCalls).toHaveLength(0);

    gate.resolve();
    await first;
    expect(agentController.commitCalls).toHaveLength(1);
  });

  test("records exactly one terminal RunMcpTool outcome for every early exit", async () => {
    const cases: Array<{
      readonly name: string;
      readonly request?: ReturnType<typeof validRunRequest>;
      readonly authenticator?: McpAuthenticator;
      readonly ready?: boolean;
      readonly idempotencyStore?: McpIdempotencyStore;
      readonly errorKind: string;
      readonly cause: string;
    }> = [
      {
        name: "authentication",
        authenticator: {
          authenticate: async () => ({ ok: false, code: "Unauthenticated", message: "unauthenticated" }),
        },
        errorKind: "mcp_unauthenticated", cause: "unauthenticated",
      },
      { name: "readiness", ready: false, errorKind: "mcp_not_ready", cause: "mcp connector not ready" },
      { name: "validation", request: validRunRequest({ toolUseEventId: "" }), errorKind: "mcp_invalid_input", cause: "invalid internal request" },
      { name: "claim transport", idempotencyStore: new ThrowingClaimIdempotencyStore(), errorKind: "mcp_connection_failed", cause: "claim transport unavailable" },
    ];

    for (const testCase of cases) {
      const logger = new MemoryLogger();
      const client = new RecordingMcpClient();
      const service = new McpConnectorServiceShell({
        authenticator: testCase.authenticator ?? new AllowingAuthenticator(),
        client,
        logger,
        runtimeBindingTokenVerifier: createRuntimeBindingTokenVerifier({
          hmacKey: BindingTokenKey,
          now: () => new Date("2026-01-01T00:00:00Z"),
        }),
        ready: () => testCase.ready ?? true,
        idempotencyStore: testCase.idempotencyStore ?? new InMemoryMcpIdempotencyStore(durableExecutor()),
      });

      await expect(service.runMcpTool(testCase.request ?? validRunRequest(), authorizationMetadata()), testCase.name).rejects.toBeDefined();
      expect(logger.terminalRecords, testCase.name).toHaveLength(1);
      expect(logger.terminalRecords[0], testCase.name).toMatchObject({
        operation: "run_mcp_tool",
        "event.kind": "mcpconnector.call",
        status: "runtime_error",
        "error.code": testCase.errorKind,
        "error.message": testCase.cause,
      });
    }
  });

  test("does not classify an invalid scoped discovery request as external degradation", async () => {
    const client = new RecordingMcpClient();
    const logger = new MemoryLogger();
    const invalid = new McpConnectorError("mcp_invalid_input", "invalid upstream schema");
    client.listToolsError = invalid;

    const error = await createService(client, logger)
      .listMcpTools(validListRequest(), new Metadata())
      .then(() => undefined, (caught: unknown) => caught);

    expect(error).toBe(invalid);
    expect(error).not.toBeInstanceOf(GrpcStatusError);
    expect(logger.records).toEqual([expect.objectContaining({
      event: "mcp_manifest_discovery_failed",
      "mcp.failure.kind": "internal",
      "error.code": "internal",
      "error.message": "invalid upstream schema",
    })]);
  });

  test("does not execute the MCP tool when the durable Claim reaches its deadline", async () => {
    const client = new RecordingMcpClient();
    const agentController = new DeadlineClaimAgentControllerClient();
    const store = new AgentControllerMcpToolResultIdempotencyStore({
      address: "agent-controller.internal.example:9090",
      roleToken: "role-token",
      client: agentController,
      claimTimeoutMs: 1_234,
      now: () => 1_000,
    });
    const service = createService(client, new MemoryLogger(), undefined, store);

    await expect(service.runMcpTool(validRunRequest(), new Metadata())).rejects.toMatchObject({
      code: status.DEADLINE_EXCEEDED,
    });

    expect(agentController.claimOptions).toEqual([{ deadline: new Date(2_234) }]);
    expect(client.calls).toEqual([]);
  });

  test("logs RunMcpTool without credential material", async () => {
    const client = new RecordingMcpClient();
    client.callToolResult = {
      refreshTriggered: true,
      content: [
        { type: "text", text: "created" },
        { type: "image", data: base64(pngBytes(4, 4)), mimeType: "image/png" },
      ],
    };
    const lines: string[] = [];
    const logger = createJsonLogger({ write: (line) => lines.push(line) });
    const service = createService(
      client,
      logger,
      undefined,
      agentControllerBackedStore(new RecordingMcpToolResultAgentControllerClient()),
    );
    const request = validRunRequest({
      runtimeBindingToken: signedRuntimeBindingToken(validRunIdentity(), RuntimeId),
    });

    const response = await service.runMcpTool(request, authorizationMetadata());
    await service.runMcpTool(request, authorizationMetadata());

    expect(response.status).toBe(RunMcpToolStatus.RUN_MCP_TOOL_STATUS_COMPLETED);
    const records = lines
      .map((line) => JSON.parse(line) as Record<string, unknown>)
      .filter((record) => record["event.kind"] === "mcpconnector.call");
    expect(records).toHaveLength(2);
    for (const [index, record] of records.entries()) {
      expect(record).toMatchObject({
        level: "INFO",
        "service.name": "gateway",
        "request.id": expect.stringMatching(/^mcpclaim_/),
        "workspace.id": "wksp_1",
        "session.id": "sesn_1",
        "thread.id": "thrd_1",
        "tool.use.event.id": "sevt_tool_1",
        operation: "run_mcp_tool",
        "event.kind": "mcpconnector.call",
        component: "mcp-connector",
        "mcp.server.name": index === 0 ? "github" : "",
        "mcp.tool.name": index === 0 ? "create_issue" : "",
        status: "completed",
        "mcp.credential.refresh_triggered": index === 0,
        "mcp.result.content_count": 2,
        "mcp.result.attachment_count": 1,
      });
      expect(typeof record["duration.ms"]).toBe("number");
      for (const removed of ["mcp_server_name", "tool_name", "error_kind", "refresh_triggered", "content_items", "attachment_count", "severity", "error.code"]) {
        expect(record).not.toHaveProperty(removed);
      }
      expect(Object.values(record)).not.toContain("[REDACTED]");
    }
    const serialized = lines.join("");
    expect(serialized).not.toContain("Authorization");
    expect(serialized).not.toContain("Bearer");
    expect(serialized).not.toContain("rtbt_v1");
  });

  test("maps invalid MCP arguments to an invalid-input runtime error", async () => {
    const client = new RecordingMcpClient();
    client.callToolError = new McpConnectorError("mcp_invalid_input", "MCP server rejected the arguments.");
    const logger = new MemoryLogger();
    const service = createService(client, logger);

    const response = await service.runMcpTool(validRunRequest(), new Metadata());

    expect(response).toEqual(runtimeError(McpErrorKind.MCP_ERROR_KIND_INVALID_INPUT, "MCP server rejected the arguments."));
    expect(logger.terminalRecords).toHaveLength(1);
    expect(logger.terminalRecords[0]).toMatchObject({
      "request.id": expect.stringMatching(/^mcpclaim_/),
      "workspace.id": "wksp_1",
      "session.id": "sesn_1",
      "thread.id": "thrd_1",
      operation: "run_mcp_tool",
      "event.kind": "mcpconnector.call",
      component: "mcp-connector",
      "mcp.server.name": "github",
      "mcp.tool.name": "create_issue",
      status: "runtime_error",
      "error.class": "mcp_invalid_input",
      "error.code": "mcp_invalid_input",
      "error.message_safe": "MCP connector call failed.",
      "error.message": "MCP server rejected the arguments.",
    });
    expect(Object.keys(logger.terminalRecords[0] as Record<string, unknown>).sort()).toEqual([
      "component",
      "deployment.environment",
      "duration.ms",
      "error.class",
      "error.code",
      "error.message",
      "error.message_safe",
      "event",
      "event.kind",
      "level",
      "log.type",
      "msg",
      "process.pid",
      "service.instance.id",
      "service.name",
      "service.version",
      "time",
      "mcp.credential.refresh_triggered",
      "mcp.result.attachment_count",
      "mcp.result.content_count",
      "mcp.server.name",
      "mcp.tool.name",
      "operation",
      "request.id",
      "session.id",
      "status",
      "thread.id",
      "tool.use.event.id",
      "workspace.id",
    ].sort());
    expect((logger.terminalRecords[0] as Record<string, unknown>)["error.message"]).toBe("MCP server rejected the arguments.");
  });

  test("maps terminal MCP authentication failure into the event envelope fields", async () => {
    const client = new RecordingMcpClient();
    client.callToolError = new McpConnectorError("mcp_authentication_failed", "MCP authentication failed after refresh.", "terminal");
    const service = createService(client);

    const response = await service.runMcpTool(validRunRequest(), new Metadata());

    expect(response).toEqual(runtimeError(McpErrorKind.MCP_ERROR_KIND_AUTHENTICATION_FAILED, "MCP authentication failed after refresh."));
  });

  test("surfaces credential_required MCP delivery failures without client success", async () => {
    const client = new RecordingMcpClient();
    client.callToolError = new McpConnectorError("mcp_credential_required", "MCP server github requires a configured credential.", "terminal");
    const service = createService(client);

    const response = await service.runMcpTool(validRunRequest(), new Metadata());

    expect(response).toEqual(runtimeError(McpErrorKind.MCP_ERROR_KIND_CREDENTIAL_REQUIRED, "MCP server github requires a configured credential."));
  });

  test("maps reconnect-in-progress failures into a connection failure", async () => {
    const client = new RecordingMcpClient();
    client.callToolError = new McpConnectorError("mcp_connection_failed", "MCP connection retrying.", "retrying");
    const service = createService(client);

    const response = await service.runMcpTool(validRunRequest(), new Metadata());

    expect(response).toEqual(runtimeError(McpErrorKind.MCP_ERROR_KIND_CONNECTION_FAILED, "MCP connection retrying."));
  });

  test("answers, logs and meters unclassified failures as internal error and commits nothing", async () => {
    const agentController = new RecordingMcpToolResultAgentControllerClient();
    const logger = new MemoryLogger();
    const metrics = new McpConnectorMetricsRegistry();
    const firstClient = new RecordingMcpClient();
    firstClient.callToolError = new Error("unclassified connector exception");
    const first = createService(firstClient, logger, metrics, agentControllerBackedStore(agentController));
    const request = validRunRequest();

    const firstResponse = await first.runMcpTool(request, authorizationMetadata());

    expect(firstResponse).toEqual(runtimeError(McpErrorKind.MCP_ERROR_KIND_INTERNAL, "internal error"));
    expect(agentController.commitCalls).toEqual([]);
    expect(agentController.relinquishCalls).toHaveLength(1);
    expect(logger.records).toContainEqual(expect.objectContaining({
      status: "runtime_error",
      "error.code": "mcp_internal_error",
      "error.class": "mcp_internal_error",
      "error.message": "internal error",
    }));
    expect(metrics.render()).toContain('mcpconnector_calls_total{tool="create_issue",status="runtime_error",error_kind="mcp_internal_error"} 1');
  });

  test("keeps genuine reconnect exhaustion distinct from unclassified failures", async () => {
    const client = new RecordingMcpClient();
    client.callToolError = new McpConnectorError("mcp_connection_failed", "MCP connection failed.", "exhausted");
    const service = createService(client);

    const response = await service.runMcpTool(validRunRequest(), new Metadata());

    expect(response).toEqual(runtimeError(McpErrorKind.MCP_ERROR_KIND_CONNECTION_FAILED, "MCP connection failed."));
  });

  test("maps a call timeout after the call was sent into a sent timeout", async () => {
    const client = new RecordingMcpClient();
    client.sendBeforeAnswer = true;
    client.callToolError = new McpConnectorError("mcp_timeout", "MCP tool call timed out.");
    const service = createService(client);

    const response = await service.runMcpTool(validRunRequest(), new Metadata());

    expect(response).toEqual(runtimeError(McpErrorKind.MCP_ERROR_KIND_TIMEOUT, "MCP tool call timed out.", true));
  });

  test("maps a durable Tool identity conflict without provider I/O", async () => {
    const client = new RecordingMcpClient();
    const service = createService(client, new MemoryLogger(), undefined, new ConflictIdempotencyStore());

    await expect(service.runMcpTool(validRunRequest(), new Metadata())).resolves.toMatchObject({
      status: RunMcpToolStatus.RUN_MCP_TOOL_STATUS_RUNTIME_ERROR,
      errorKind: McpErrorKind.MCP_ERROR_KIND_CLAIM_CONFLICT,
    });
    expect(client.calls).toEqual([]);
  });

  test("exports MCP connector metrics for calls, latency, sessions, manifests, and refresh attempts", async () => {
    const client = new RecordingMcpClient();
    client.connectionCountValue = 2;
    client.callToolResult = {
      refreshTriggered: true,
      content: [{ type: "text", text: "created" }],
    };
    const metrics = new McpConnectorMetricsRegistry();
    const service = createService(client, new MemoryLogger(), metrics);

    await service.listMcpTools(validListRequest(), new Metadata());
    await service.runMcpTool(validRunRequest(), new Metadata());
    metrics.recordRefreshAttempt("success");

    const rendered = service.metricsText();
    expect(rendered).toContain('mcpconnector_calls_total{tool="create_issue",status="completed",error_kind=""} 1');
    expect(rendered).toContain('mcpconnector_call_latency_seconds_count{tool="create_issue",status="completed",error_kind=""} 1');
    expect(rendered).toContain("mcpconnector_sessions_active 2");
    expect(rendered).toContain('mcpconnector_refresh_attempts_total{outcome="success"} 1');
    expect(rendered).toContain('mcpconnector_refresh_attempts_total{outcome="failed"} 0');
  });

  test("rejects RunMcpTool before idempotency or client I/O when the binding token is stale", async () => {
    for (const request of [
      validRunRequest({
        runtimeBindingToken: signedRuntimeBindingToken({ ...validRunIdentity(), sessionId: "sesn_other" }, RuntimeId),
      }),
      validRunRequest({
        runtimeBindingToken: signedRuntimeBindingToken(validRunIdentity(), "runtime_other"),
      }),
      validRunRequest({
        runtimeBindingToken: signedRuntimeBindingToken(validRunIdentity(), RuntimeId, "2025-12-31T23:59:59Z"),
      }),
    ]) {
      const client = new RecordingMcpClient();
      const logger = new MemoryLogger();
      const service = createService(client, logger);

      await expect(service.runMcpTool(request, new Metadata())).rejects.toMatchObject({
        code: status.PERMISSION_DENIED,
      });
      expect(client.calls).toEqual([]);
      expect(logger.records).toHaveLength(1);
      expect(logger.records[0]).toMatchObject({
        "request.id": expect.stringMatching(/^mcpclaim_/),
        "workspace.id": "wksp_1",
        "session.id": "sesn_1",
        "thread.id": "thrd_1",
        operation: "run_mcp_tool",
        "event.kind": "mcpconnector.call",
        component: "mcp-connector",
        "mcp.server.name": "",
        "mcp.tool.name": "",
        status: "runtime_error",
        "mcp.credential.refresh_triggered": false,
        "mcp.result.content_count": 0,
        "mcp.result.attachment_count": 0,
        "error.class": "runtime_binding_token_rejected",
        "error.code": "runtime_binding_token_rejected",
        "error.message": "runtime binding token rejected",
        "error.message_safe": "MCP connector call failed.",
      });
      expect(Object.keys(logger.records[0] as Record<string, unknown>).sort()).toEqual([
        "component",
        "deployment.environment",
        "duration.ms",
        "error.class",
        "error.code",
        "error.message",
        "error.message_safe",
        "event",
        "event.kind",
        "level",
        "log.type",
        "msg",
        "process.pid",
        "service.instance.id",
        "service.name",
        "service.version",
        "time",
        "mcp.credential.refresh_triggered",
        "mcp.result.attachment_count",
        "mcp.result.content_count",
        "mcp.server.name",
        "mcp.tool.name",
        "operation",
        "request.id",
        "session.id",
        "status",
        "thread.id",
        "tool.use.event.id",
        "workspace.id",
      ].sort());
      expect(JSON.stringify(logger.records[0])).not.toContain("rtbt_v1");
    }
  });
});

function createService(
  client: RecordingMcpClient,
  logger: McpConnectorLogger = new MemoryLogger(),
  metrics?: McpConnectorMetricsRegistry,
  idempotencyStore: McpIdempotencyStore = new InMemoryMcpIdempotencyStore(durableExecutor()),
): McpConnectorServiceShell {
  return new McpConnectorServiceShell({
    authenticator: new AllowingAuthenticator(),
    client,
    logger,
    runtimeBindingTokenVerifier: createRuntimeBindingTokenVerifier({
      hmacKey: BindingTokenKey,
      now: () => new Date("2026-01-01T00:00:00Z"),
    }),
    ready: () => true,
    metrics,
    idempotencyStore,
    activeSessionCount: () => client.connectionCount(),
  });
}

function agentControllerBackedStore(client: RecordingMcpToolResultAgentControllerClient): AgentControllerMcpToolResultIdempotencyStore {
  return new AgentControllerMcpToolResultIdempotencyStore({
    address: "agent-controller.internal.example:9090",
    roleToken: "role-token",
    client,
    sleep: async () => undefined,
  });
}

function validListRequest(overrides: Partial<{ mcpServerName: string; agentName: string; refresh: boolean }> = {}) {
  return {
    workspaceId: "wksp_1",
    sessionId: "sesn_1",
    mcpServerName: "github",
    agentName: "",
    refresh: false,
    ...overrides,
  };
}

function completed(result: Record<string, unknown>) {
  return { status: RunMcpToolStatus.RUN_MCP_TOOL_STATUS_COMPLETED, resultJson: JSON.stringify(result), errorMessage: "", callSent: false };
}

function runtimeError(errorKind: McpErrorKind, errorMessage: string, callSent = false) {
  return { status: RunMcpToolStatus.RUN_MCP_TOOL_STATUS_RUNTIME_ERROR, errorKind, errorMessage, callSent };
}

function inFlight() {
  return runtimeError(McpErrorKind.MCP_ERROR_KIND_IN_FLIGHT, "MCP tool result is already in flight.");
}

function validRunRequest(overrides: Partial<RunMcpToolRequest> = {}): RunMcpToolRequest {
  return {
    workspaceId: "wksp_1",
    sessionId: "sesn_1",
    sessionThreadId: "thrd_1",
    toolUseEventId: "sevt_tool_1",
    bindingId: "bind_1",
    bindingGeneration: 42,
    runtimeProcessId: "process-test",
    runtimeBindingToken: signedRuntimeBindingToken(validRunIdentity(), RuntimeId),
    agentName: "",
    ...overrides,
  };
}

function authorizationMetadata(): Metadata {
  const metadata = new Metadata();
  metadata.set("authorization", "Bearer bearer-secret-must-not-log");
  return metadata;
}

function validRunIdentity(): RuntimeBindingRequestIdentity {
  return {
    workspaceId: "wksp_1",
    sessionId: "sesn_1",
    sessionThreadId: "thrd_1",
    bindingId: "bind_1",
    bindingGeneration: 42,
    runtimeProcessId: "process-test",
  };
}

function signedRuntimeBindingToken(request: RuntimeBindingRequestIdentity, runtimeId: string, expiresAt = "2026-01-01T00:05:00Z"): string {
  const payload = {
    v: 1,
    workspace_id: request.workspaceId,
    session_id: request.sessionId,
    session_thread_id: request.sessionThreadId,
    binding_id: request.bindingId,
    binding_generation: request.bindingGeneration,
    runtime_id: runtimeId,
    runtime_process_id: "process-test",
    exp: Math.floor(new Date(expiresAt).getTime() / 1000),
  };
  const payloadPart = Buffer.from(JSON.stringify(payload)).toString("base64url");
  const signaturePart = createHmac("sha256", BindingTokenKey).update(payloadPart).digest("base64url");
  return `rtbt_v1.${payloadPart}.${signaturePart}`;
}

class RecordingMcpClient implements McpClient {
  calls: string[] = [];
  callToolInputs: Array<{ readonly toolName: string; readonly agentName: string; readonly input: Record<string, unknown> }> = [];
  listInputs: unknown[] = [];
  resultText = "ok";
  serverTitle = "";
  connectionCountValue = 0;
  sendBeforeAnswer = false;
  callToolDelay: Promise<void> | undefined;
  callToolResult: McpCallToolResult | undefined;
  callToolError: unknown;
  listToolsError: unknown;
  tools: McpClientTool[] = [{ name: "create_issue", description: "Create an issue.", inputSchema: { type: "object" } }];

  async listTools(input: Parameters<McpClient["listTools"]>[0]): Promise<McpToolList> {
    this.calls.push("listTools");
    this.listInputs.push(input);
    if (this.listToolsError !== undefined) throw this.listToolsError;
    return { serverTitle: this.serverTitle, tools: this.tools };
  }

  async callTool(input: Parameters<McpClient["callTool"]>[0], options?: { readonly progress?: McpCallProgress }) {
    this.calls.push("callTool");
    this.callToolInputs.push({ toolName: input.toolName, agentName: input.agentName, input: input.input });
    if (this.sendBeforeAnswer && options?.progress !== undefined) options.progress.sent = true;
    await this.callToolDelay;
    if (this.callToolError !== undefined) {
      throw this.callToolError;
    }
    if (this.callToolResult !== undefined) {
      return this.callToolResult;
    }
    return { content: [{ type: "text", text: this.resultText }] };
  }

  connectionCount(): number {
    return this.connectionCountValue;
  }
}

class ConflictIdempotencyStore implements McpIdempotencyStore {
  claim(): ReturnType<McpIdempotencyStore["claim"]> {
    return { status: "conflict" };
  }

  store(): ReturnType<McpIdempotencyStore["store"]> {
    throw new Error("conflicting durable Tool must not store");
  }

  fail(): ReturnType<McpIdempotencyStore["fail"]> {
    return undefined;
  }

  kept(): void {
    throw new Error("unexpected kept claim");
  }
}

class ThrowingClaimIdempotencyStore implements McpIdempotencyStore {
  constructor(private readonly fault: () => unknown = () => { throw new Error("claim transport unavailable"); }) {}

  claim(): ReturnType<McpIdempotencyStore["claim"]> {
    this.fault();
    throw new Error("the fault did not throw");
  }

  store(): ReturnType<McpIdempotencyStore["store"]> {
    throw new Error("unexpected store");
  }

  fail(): ReturnType<McpIdempotencyStore["fail"]> {
    return undefined;
  }

  kept(): void {
    throw new Error("unexpected kept claim");
  }
}

class StaleCustodyIdempotencyStore implements McpIdempotencyStore {
  claim(): ReturnType<McpIdempotencyStore["claim"]> {
    return { status: "stale_custody" };
  }

  store(): ReturnType<McpIdempotencyStore["store"]> {
    throw new Error("stale custody must not execute or store");
  }

  fail(): ReturnType<McpIdempotencyStore["fail"]> {
    return undefined;
  }

  kept(): void {
    throw new Error("unexpected kept claim");
  }
}

class RecordingExecutorRejectionStore implements McpIdempotencyStore {
  claimKey:unknown;
  claimContext: McpIdempotencyContext | undefined;
  readonly stores: unknown[] = [];
  readonly failures: McpIdempotencyContext[] = [];

  constructor(private readonly executor: McpExecutorPayload) {}

  claim(_key: unknown, context?: McpIdempotencyContext): ReturnType<McpIdempotencyStore["claim"]> {
    this.claimContext = context;
    this.claimKey=_key;
    return { status: "new", executor: this.executor };
  }

  store(_key: unknown, pending: unknown): ReturnType<McpIdempotencyStore["store"]> {
    this.stores.push(pending);
    throw new Error("a rejected executor must not store");
  }

  fail(_key: unknown, context?: McpIdempotencyContext): ReturnType<McpIdempotencyStore["fail"]> {
    if (context !== undefined) {
      this.failures.push(context);
    }
  }

  kept(): void {
    throw new Error("unexpected kept claim");
  }
}

class RecordingMcpToolResultAgentControllerClient {
  readonly claimCalls: ClaimMcpToolResultRequest[] = [];
  readonly commitCalls: CommitMcpToolResultRequest[] = [];
  readonly relinquishCalls: RelinquishMcpToolResultRequest[] = [];
  readonly stored = new Map<string, string>();
  readonly claims = new Map<string, string>();
  inFlight = false;
  commitTransportFailuresRemaining = 0;
  commitPayloadRejectionsRemaining = 0;

  claimMcpToolResult(
    request: ClaimMcpToolResultRequest,
    _metadata: Metadata,
    _options: CallOptions,
    callback: (error: ServiceError | null, response: ClaimMcpToolResultResponse) => void,
  ) {
    this.claimCalls.push(request);
    if (this.inFlight) {
      callback(null, { inFlight: {} });
      return;
    }
    const existing = this.stored.get(agentControllerResultKey(request));
    if (existing !== undefined) {
      callback(null, { alreadyCompleted: { resultJson: existing } });
      return;
    }
    const claim = this.claims.get(agentControllerResultKey(request));
    if (claim !== undefined) {
      callback(null, { inFlight: {} });
      return;
    }
    this.claims.set(agentControllerResultKey(request), request.claimId);
    callback(null, { acquired: durableExecutor() });
  }

  commitMcpToolResult(
    request: CommitMcpToolResultRequest,
    _metadata: Metadata,
    _options: { readonly deadline?: Date | number },
    callback: (error: ServiceError | null, response: CommitMcpToolResultResponse) => void,
  ) {
    this.commitCalls.push(request);
    if (this.commitPayloadRejectionsRemaining > 0) {
      this.commitPayloadRejectionsRemaining -= 1;
      callback(grpcServiceError(status.INVALID_ARGUMENT), {});
      return;
    }
    if (this.commitTransportFailuresRemaining > 0) {
      this.commitTransportFailuresRemaining -= 1;
      this.persistCommit(request);
      callback(grpcServiceError(status.UNAVAILABLE), {});
      return;
    }
    const key = agentControllerResultKey(request);
    const existing = this.stored.get(key);
    if (existing !== undefined) {
      callback(null, { duplicate: { resultJson: existing } });
      return;
    }
    const claim = this.claims.get(key);
    if (claim === undefined || claim !== request.claimId) {
      callback(null, { stale: {} });
      return;
    }
    this.persistCommit(request);
    callback(null, { committed: { resultJson: this.stored.get(key)! } });
  }

  relinquishMcpToolResult(
    request: RelinquishMcpToolResultRequest,
    _metadata: Metadata,
    _options: CallOptions,
    callback: (error: ServiceError | null, response: RelinquishMcpToolResultResponse) => void,
  ) {
    this.relinquishCalls.push(request);
    const key = agentControllerResultKey(request);
    if (this.claims.get(key) !== request.claimId) {
      callback(null, { stale: {} });
      return;
    }
    this.claims.delete(key);
    callback(null, { relinquished: {} });
  }

  private persistCommit(request: CommitMcpToolResultRequest): void {
    const key = agentControllerResultKey(request);
    this.stored.set(key, fakeAgentControllerCompleteMcpAttachmentRefs(request));
    this.claims.delete(key);
  }
}

class DeadlineClaimAgentControllerClient {
  readonly claimOptions: CallOptions[] = [];

  claimMcpToolResult(
    _request: ClaimMcpToolResultRequest,
    _metadata: Metadata,
    options: CallOptions,
    callback: (error: ServiceError | null, response: ClaimMcpToolResultResponse) => void,
  ) {
    this.claimOptions.push(options);
    callback(grpcServiceError(status.DEADLINE_EXCEEDED), {});
  }

  commitMcpToolResult() {
    throw new Error("commit must not run after a failed Claim");
  }

  relinquishMcpToolResult() {
    throw new Error("relinquish must not run after a failed Claim");
  }
}

function fakeAgentControllerCompleteMcpAttachmentRefs(request: CommitMcpToolResultRequest): string {
  const body = JSON.parse(request.resultJson) as { content: Array<Record<string, unknown>> };
  let index = 0;
  for (const block of body.content) {
    const carrier = block.type === "resource" ? block.resource as Record<string, unknown> : block;
    if (carrier.attachment_ref === "") carrier.attachment_ref = `att_agent_controller_${++index}`;
  }
  return JSON.stringify(body);
}

function agentControllerResultKey(request: ClaimMcpToolResultRequest | CommitMcpToolResultRequest | RelinquishMcpToolResultRequest): string {
  return `${request.scope?.workspaceId}/${request.scope?.sessionId}/${request.scope?.sessionThreadId}/${request.toolUseEventId}`;
}

function durableExecutor() {
  return {
    mcpServerName: "github",
    toolName: "create_issue",
    inputJson: "{}",
  };
}

function grpcServiceError(code: status): ServiceError {
  const error = new Error("grpc error") as ServiceError;
  error.code = code;
  error.details = "grpc error";
  error.metadata = new Metadata();
  return error;
}

class AllowingAuthenticator implements McpAuthenticator {
  async authenticate() {
    return { ok: true as const, runtimeId: RuntimeId };
  }
}

class MemoryLogger implements McpConnectorLogger {
  readonly records: unknown[] = [];
  readonly levels: Array<"info" | "warn" | "error"> = [];
  readonly #written = createJsonLogger({
    write: (line) => {
      const record = JSON.parse(line) as { readonly level: string };
      this.records.push(record);
      this.levels.push(record.level.toLowerCase() as "info" | "warn" | "error");
    },
    diagnostics: { ...diagnosticDefaults, level: "debug", burst: 1_000 },
  });
  get terminalRecords(): unknown[] { return this.records.filter(record => (record as {"event.kind"?:unknown})["event.kind"] === "mcpconnector.call"); }

  info(record: McpConnectorLogRecord): void { this.#written.info(record); }
  warn(record: McpConnectorLogRecord): void { this.#written.warn(record); }
  error(record: McpConnectorLogRecord): void { this.#written.error(record); }
}

function deferred<T>(): { readonly promise: Promise<T>; readonly resolve: (value: T) => void } {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((settle) => {
    resolve = settle;
  });
  return { promise, resolve };
}

async function waitFor(predicate: () => boolean): Promise<void> {
  for (let attempt = 0; attempt < 100; attempt += 1) {
    if (predicate()) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
  throw new Error("condition was not met");
}

void GrpcStatusError;
