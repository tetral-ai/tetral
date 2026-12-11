import type { McpExecutionObservation } from "./logger.js";
import type { RuntimeCaller, RuntimeCallerResult } from "@tetral/gateway-protocol/src/role-token.js";
import { mcpPhaseCompletedLogRecord } from "./logger.js";
import { McpExecutionBudget, MCP_EXECUTION_TIMEOUT_MS, MCP_FIRST_COMMIT_RESERVE_MS } from "./execution-budget.js";
import { Metadata, status } from "@grpc/grpc-js";
import { randomUUID } from "node:crypto";
import { causeOf, operationMetricsText, semanticErrorFields } from "@tetral/ts-observability";
import type { FailureCause, MetricSample } from "@tetral/ts-observability";
import type { TetralLogRecord } from "@tetral/ts-observability";
import {
  McpErrorKind,
  RunMcpToolStatus,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { RuntimeBindingTokenVerifier } from "@tetral/gateway-protocol/src/binding-token.js";
import type {
  ListMcpToolsRequest,
  ListMcpToolsResponse,
  McpToolDefinition,
  RunMcpToolRequest,
  RunMcpToolResponse,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { validateListMcpToolsRequest, validateListMcpToolsResponse, validateMcpExecutorPayload, validateRunMcpToolRequest, validateRunMcpToolResponse } from "./bounds.js";
import { McpAgentNotListedError, McpConnectorError, fromEngineDependency, isEngineDependencyError, mcpErrorKind, mcpFailureCause } from "./errors.js";
import { prepareMcpToolResult } from "./formatter.js";
import { McpDiscoveryError } from "./discovery.js";
import {
  McpIdempotencyRejectedResultError,
  McpIdempotencyStaleCustodyError,
  McpIdempotencyOutcomeUnknownError,
  canonicalJson,
} from "./idempotency.js";
import { McpConnectorMetricsRegistry } from "./metrics.js";
import type { McpConnectorErrorCode } from "./errors.js";
import type { McpCallToolResult } from "./formatter.js";
import type { IdempotencyKey, McpIdempotencyContext, McpIdempotencyStore } from "./idempotency.js";
import type { McpConnectorRunToolMetric } from "./metrics.js";

export interface McpAuthenticator {
  authenticate(input: { readonly metadata: Metadata; readonly method: string }): RuntimeCallerResult | Promise<RuntimeCallerResult>;
}

export interface McpCallProgress {
  sent: boolean;
  answered?: boolean;
}

export interface McpToolList {
  readonly serverTitle: string;
  readonly tools: readonly McpClientTool[];
}

export interface McpClient {
  listTools(
    input: {
      readonly workspaceId: string;
      readonly sessionId: string;
      readonly mcpServerName: string;
      readonly agentName: string;
      readonly refresh: boolean;
    },
    options?: { readonly signal?: AbortSignal; readonly timeoutMs?: number; readonly executionObservation?: () => McpExecutionObservation },
  ): Promise<McpToolList>;
  callTool(
    input: {
      readonly workspaceId: string;
      readonly sessionId: string;
      readonly sessionThreadId: string;
      readonly mcpServerName: string;
      readonly agentName: string;
      readonly toolName: string;
      readonly input: Record<string, unknown>;
    },
    options?: { readonly signal?: AbortSignal; readonly timeoutMs?: number; readonly executionObservation?: () => McpExecutionObservation; readonly progress?: McpCallProgress },
  ): Promise<McpCallToolResult>;
  connectionCount?: (() => number) | undefined;
}

export interface McpClientTool {
  readonly name: string;
  readonly title?: string | undefined;
  readonly description: string;
  readonly inputSchema: Record<string, unknown>;
  readonly outputSchema?: Record<string, unknown> | undefined;
  readonly readOnlyHint?: boolean | undefined;
  readonly destructiveHint?: boolean | undefined;
  readonly idempotentHint?: boolean | undefined;
  readonly openWorldHint?: boolean | undefined;
  readonly enabled?: boolean | undefined;
}

export interface McpConnectorLogger {
  readonly info: (record: McpLogRecord) => void;
  readonly warn?: (record: McpLogRecord) => void;
  readonly error: (record: McpLogRecord) => void;
}

export const MCP_FAILURE_KIND_METADATA_KEY = "tetral-mcp-failure-kind";
export const MCP_AGENT_NOT_LISTED_MESSAGE = "agent_name names no agent the session lists";
export const MCP_INTERNAL_ERROR_MESSAGE = "internal error";

export type McpLogRecord = TetralLogRecord;

type RunMcpToolLogRecordFields = {
  readonly "request.id": string;
  readonly "workspace.id": string;
  readonly "session.id": string;
  readonly "thread.id": string;
  readonly "tool.use.event.id": string;
  readonly operation: "run_mcp_tool";
  readonly "event.kind": "mcpconnector.call";
  readonly component: "mcp-connector";
  readonly "duration.ms": number;
  readonly "mcp.server.name": string;
  readonly "mcp.tool.name": string;
  readonly status: string;
  readonly "mcp.credential.refresh_triggered": boolean;
  readonly "mcp.result.content_count": number;
  readonly "mcp.result.attachment_count": number;
};

type RunMcpToolLogRecord = RunMcpToolLogRecordFields & TetralLogRecord;

type ResolvedMcpToolRequest = RunMcpToolRequest & {
  readonly claimId: string;
  readonly mcpServerName: string;
  readonly toolName: string;
  readonly inputJson: string;
};

type McpToolExecution = {
  readonly contentItems: number;
  readonly mediaItems: number;
  readonly refreshTriggered: boolean;
};

const noExecution: McpToolExecution = { contentItems: 0, mediaItems: 0, refreshTriggered: false };

export interface McpConnectorServiceOptions {
  readonly authenticator: McpAuthenticator;
  readonly runtimeBindingTokenVerifier: RuntimeBindingTokenVerifier;
  readonly logger: McpConnectorLogger;
  readonly ready: () => boolean;
  readonly client: McpClient;
  readonly idempotencyStore: McpIdempotencyStore;
  readonly metrics?: McpConnectorMetricsRegistry | undefined;
  readonly activeSessionCount?: (() => number) | undefined;
  readonly executionTimeoutMs?: number | undefined;
  readonly monotonicNow?: (() => number) | undefined;
  readonly claimIdFactory?: (() => string) | undefined;
}

export class McpConnectorServiceShell {
  private stopping = false;
  private shutdownDeadline: number | undefined;
  private readonly workers = new Map<AbortController, Promise<unknown>>();
  readonly #idempotencyStore: McpIdempotencyStore;
  readonly #metrics: McpConnectorMetricsRegistry;
  readonly #claimIdFactory: () => string;

  constructor(private readonly options: McpConnectorServiceOptions) {
    this.#idempotencyStore = options.idempotencyStore;
    this.#metrics = options.metrics ?? new McpConnectorMetricsRegistry();
    this.#claimIdFactory = options.claimIdFactory ?? (() => `mcpclaim_${randomUUID()}`);
  }

  private track<T>(
    operation: (signal: AbortSignal) => Promise<T>,
    parent?: AbortSignal,
  ): Promise<T> {
    if (this.stopping)
      return Promise.reject(
        new GrpcStatusError(status.UNAVAILABLE, "MCP process draining"),
      );
    const controller = new AbortController();
    const signal =
      parent === undefined
        ? controller.signal
        : AbortSignal.any([parent, controller.signal]);
    const worker = Promise.resolve().then(() => operation(signal));
    this.workers.set(controller, worker);
    void worker.then(
      () => this.workers.delete(controller),
      () => this.workers.delete(controller),
    );
    return worker;
  }
  listMcpTools(
    request: ListMcpToolsRequest,
    metadata: Metadata,
    options?: { readonly signal?: AbortSignal; readonly timeoutMs?: number; readonly executionObservation?: () => McpExecutionObservation },
  ): Promise<ListMcpToolsResponse> {
    if (this.stopping) {
      const started = performance.now();
      try { this.#metrics.operations.observe("ListMcpTools", "rejected", (performance.now()-started)/1000); } catch { }
    }
    return this.track(
      async (signal) => {
        const started = performance.now();
        let outcome: "success" | "error" | "cancelled" | "timeout" | "rejected" = "error";
        try {
          const result = await this.listMcpToolsCore(request, metadata, { ...options, signal });
          outcome = "success";
          return result;
        } catch (error) {
          outcome = mcpOperationFailureOutcome(error);
          throw error;
        } finally {
          try { this.#metrics.operations.observe("ListMcpTools", outcome !== "success" && signal.aborted ? "cancelled" : outcome, (performance.now()-started)/1000); } catch { }
        }
      },
      options?.signal,
    );
  }
  runMcpTool(
    request: RunMcpToolRequest,
    metadata: Metadata,
    options?: { readonly signal?: AbortSignal; readonly timeoutMs?: number; readonly executionObservation?: () => McpExecutionObservation },
  ): Promise<RunMcpToolResponse> {
    if (this.stopping) {
      const started = performance.now();
      try { this.#metrics.operations.observe("RunMcpTool", "rejected", (performance.now()-started)/1000); } catch { }
    }
    const callerDeadline = options?.timeoutMs === undefined ? Infinity : (this.options.monotonicNow ?? (() => performance.now()))() + options.timeoutMs;
    return this.track((signal) =>
      this.runMcpToolTracked(request, metadata, signal, callerDeadline), options?.signal,
    );
  }
  async shutdown(
    deadline: Date,
    drainDeadline: Date = deadline,
  ): Promise<void> {
    this.stopping = true;
    const drainStarted = performance.now();
    this.shutdownDeadline = drainDeadline.getTime();
    const joined = Promise.allSettled([...this.workers.values()]);
    let timer: ReturnType<typeof setTimeout> | undefined;
    const cutoff = new Promise<"cutoff">((resolve) => {
      timer = setTimeout(
        () => resolve("cutoff"),
        Math.max(0, drainDeadline.getTime() - Date.now()),
      );
    });
    const result = await Promise.race([joined, cutoff]);
    if (timer !== undefined) clearTimeout(timer);
    try { this.#metrics.operations.observeShutdown("shutdown_drain", result === "cutoff" ? "timeout" : "success", (performance.now()-drainStarted)/1000, this.options.logger); } catch { }
    if (result === "cutoff") {
      const joinStarted = performance.now();
      for (const controller of this.workers.keys())
        controller.abort(new Error("MCP process draining"));
      const end = new Promise<"expired">((resolve) => {
        timer = setTimeout(
          () => resolve("expired"),
          Math.max(0, deadline.getTime() - Date.now()),
        );
      });
      let expired = false;
      try {
        expired = await Promise.race([
          joined.then(() => false),
          end.then(() => true),
        ]);
      } finally {
        if (timer !== undefined) clearTimeout(timer);
      }
      if (expired) {
        await joined;
        try { this.#metrics.operations.observeShutdown("shutdown_cancel_join", "timeout", (performance.now()-joinStarted)/1000, this.options.logger); } catch { }
        throw new Error("MCP workers did not join before shutdown deadline");
      }
      try { this.#metrics.operations.observeShutdown("shutdown_cancel_join", "success", (performance.now()-joinStarted)/1000, this.options.logger); } catch { }
    }
  }

  private async listMcpToolsCore(
    request: ListMcpToolsRequest,
    metadata: Metadata,
    options?: { readonly signal?: AbortSignal; readonly timeoutMs?: number; readonly executionObservation?: () => McpExecutionObservation },
  ): Promise<ListMcpToolsResponse> {
    await this.authorize(
      metadata,
      "/tetral.provider_gateway.v1.McpConnectorService/ListMcpTools",
    );
    this.ensureReady();
    const validation = validateListMcpToolsRequest(request);
    if (!validation.ok) {
      throw new GrpcStatusError(status.INVALID_ARGUMENT, validation.message);
    }
    let listed: McpToolList;
    try {
      listed = await this.options.client.listTools({
        workspaceId: request.workspaceId,
        sessionId: request.sessionId,
        mcpServerName: request.mcpServerName,
        agentName: request.agentName,
        refresh: request.refresh,
      }, options);
    } catch (error) {
      if (error instanceof McpAgentNotListedError) {
        throw new GrpcStatusError(status.INVALID_ARGUMENT, MCP_AGENT_NOT_LISTED_MESSAGE);
      }
      const failure = initialDiscoveryFailure(error);
      logInitialDiscoveryFailure(this.options.logger, request, failure, connectorCause(error));
      if (failure !== undefined) {
        throw initialDiscoveryStatusError(failure);
      }
      throw error;
    }
    const { tools, omittedTools } = filterManifestTools(listed.tools, PlatformBuiltinToolNames);
    const response: ListMcpToolsResponse = {
      tools,
      omittedTools,
      serverTitle: listed.serverTitle,
    };
    const responseValidation = validateListMcpToolsResponse(response);
    if (!responseValidation.ok) {
      const failure = { kind: "manifest_invalid", code: status.FAILED_PRECONDITION } as const;
      logInitialDiscoveryFailure(this.options.logger, request, failure, causeOf("the listed tools do not form a valid manifest"));
      throw initialDiscoveryStatusError(failure);
    }
    for (const omitted of omittedTools) {
      safeConnectorLog(this.options.logger, "warn", {
        event: "mcp_manifest_tool_omitted",
        operation: "mcp_manifest_list",
        component: "mcp-connector",
        "event.kind": "mcp_manifest_tool_omitted",
        "grpc.method": "/tetral.provider_gateway.v1.McpConnectorService/ListMcpTools",
        "caller.role": "runtime",
        "workspace.id": request.workspaceId,
        "session.id": request.sessionId,
        "mcp.server.name": request.mcpServerName,
        "mcp.tool.name": omitted.name,
        reason: omitted.reason,
        "mcp.omission.reason": omitted.reason,
      });
    }
    safeConnectorLog(this.options.logger, "info", {
      event: "mcp_manifest_listed",
      "event.kind": "mcp_manifest_listed",
      operation: "mcp_manifest_list",
      component: "mcp-connector",
      "grpc.method": "/tetral.provider_gateway.v1.McpConnectorService/ListMcpTools",
      "caller.role": "runtime",
      "workspace.id": request.workspaceId,
      "session.id": request.sessionId,
      "mcp.server.name": request.mcpServerName,
      "mcp.tool_count": response.tools.length,
    });
    return response;
  }

  private async runMcpToolTracked(
    request: RunMcpToolRequest,
    metadata: Metadata,
    signal: AbortSignal,
    callerDeadline = Infinity,
  ): Promise<RunMcpToolResponse> {
    const started = performance.now();
    const claimId = this.#claimIdFactory();
    let outcome: "success" | "error" | "cancelled" | "timeout" | "rejected" = "error";
    try {
      const response = await this.runMcpToolCore(
        request,
        metadata,
        started,
        claimId,
        signal,
        callerDeadline,
      );
      outcome = response.status === RunMcpToolStatus.RUN_MCP_TOOL_STATUS_COMPLETED ? "success"
        : response.errorKind === McpErrorKind.MCP_ERROR_KIND_TIMEOUT ? "timeout" : "error";
      return response;
    } catch (error) {
      this.recordRunToolFailure(resolvedMcpRequest(request, claimId), runMcpToolThrownErrorKind(error), connectorCause(error), started);
      outcome = mcpOperationFailureOutcome(error);
      throw error;
    } finally {
      try { this.#metrics.operations.observe("RunMcpTool", outcome !== "success" && signal.aborted ? "cancelled" : outcome, (performance.now()-started)/1000); } catch { }
    }
  }

  private async runMcpToolCore(
    request: RunMcpToolRequest,
    metadata: Metadata,
    started: number,
    claimId: string,
    signal: AbortSignal,
    callerDeadline = Infinity,
  ): Promise<RunMcpToolResponse> {
    const caller = await this.authorize(
      metadata,
      "/tetral.provider_gateway.v1.McpConnectorService/RunMcpTool",
    );
    this.ensureReady();
    const validation = validateRunMcpToolRequest(request);
    if (!validation.ok) {
      throw new GrpcStatusError(status.INVALID_ARGUMENT, validation.message);
    }
    if (!this.options.runtimeBindingTokenVerifier.verify({
      request,
      runtimeBindingToken: request.runtimeBindingToken,
      runtimeId: caller.runtimeId,
    })) {
      throw new GrpcStatusError(status.PERMISSION_DENIED, "runtime binding token rejected");
    }
    const now = this.options.monotonicNow ?? (() => performance.now());
    const budget = new McpExecutionBudget(Math.min(this.options.executionTimeoutMs ?? MCP_EXECUTION_TIMEOUT_MS, callerDeadline - now()), now);
    const idempotencyContext: McpIdempotencyContext = {
      ...mcpIdempotencyContext(request, caller.runtimeId, claimId),
      deadline: Date.now() + budget.remainingMs(),
      phaseDeadline: () => this.shutdownDeadline,
    };
    const idempotencyKey: IdempotencyKey = {
      toolUseEventId: request.toolUseEventId,
    };
    budget.timeoutMs();
    signal.throwIfAborted();
    const claim = await this.observePhase(request, claimId, "claim", budget, () => fromEngineDependency(() => this.#idempotencyStore.claim(idempotencyKey, idempotencyContext)));
    const unresolved = resolvedMcpRequest(request, claimId);
    switch (claim.status) {
      case "replay":
        return this.finishRunMcpTool(unresolved, completedResponse(claim.resultJson), storedExecution(claim.resultJson), started);
      case "in_flight":
        return this.finishRunMcpTool(unresolved, runtimeError("mcp_in_flight", "MCP tool result is already in flight."), noExecution, started);
      case "stale_custody":
        return this.finishRunMcpTool(unresolved, runtimeError("mcp_custody_lost", "MCP tool execution lost runtime custody."), noExecution, started);
      case "conflict":
        return this.finishRunMcpTool(unresolved, runtimeError("mcp_claim_conflict", "MCP tool idempotency conflict."), noExecution, started);
      case "new":
        break;
    }
    const executionRequest = resolvedMcpRequest(request, claimId, claim.executor);
    const progress: McpCallProgress = { sent: false };
    const relinquish = () => fromEngineDependency(() => this.#idempotencyStore.fail(idempotencyKey, { ...idempotencyContext, deadline: undefined }));
    if (!validateMcpExecutorPayload(claim.executor).ok) {
      await relinquish();
      return this.finishRunMcpTool(executionRequest, runtimeError("mcp_internal_error", MCP_INTERNAL_ERROR_MESSAGE), noExecution, started, new Error("the claimed MCP call metadata was rejected"));
    }
    let result: McpCallToolResult;
    try {
      result = await this.observePhase(request, claimId, "execution", budget, () => this.options.client.callTool(
        {
          workspaceId: executionRequest.workspaceId,
          sessionId: executionRequest.sessionId,
          sessionThreadId: executionRequest.sessionThreadId,
          mcpServerName: executionRequest.mcpServerName,
          agentName: executionRequest.agentName,
          toolName: executionRequest.toolName,
          input: JSON.parse(executionRequest.inputJson) as Record<string, unknown>,
        },
        { signal, timeoutMs: budget.timeoutMs(), progress, executionObservation: () => ({claimId, toolUseEventId: request.toolUseEventId, elapsedMs: budget.elapsedMs(), remainingMs: budget.remainingMs()}) },
      ));
    } catch (error) {
      if (progress.sent) this.#idempotencyStore.kept(idempotencyKey, idempotencyContext);
      else await relinquish();
      if (error instanceof McpAgentNotListedError) {
        throw new GrpcStatusError(status.INVALID_ARGUMENT, MCP_AGENT_NOT_LISTED_MESSAGE);
      }
      const callSent = progress.sent && progress.answered !== true;
      if (error instanceof McpConnectorError) {
        const response = runtimeError(error.code, error.message, callSent);
        return this.finishRunMcpTool(executionRequest, response, noExecution, started, error.cause);
      }
      return this.finishRunMcpTool(executionRequest, runtimeError("mcp_internal_error", MCP_INTERNAL_ERROR_MESSAGE, callSent), noExecution, started, isEngineDependencyError(error) ? error : undefined);
    }
    const prepared = prepareMcpToolResult(result);
    if (!prepared.ok) {
      this.#idempotencyStore.kept(idempotencyKey, idempotencyContext);
      const execution = { contentItems: result.content?.length ?? 0, mediaItems: 0, refreshTriggered: result.refreshTriggered === true };
      return this.finishRunMcpTool(executionRequest, runtimeError("mcp_result_too_large", `MCP tool result is too large: ${prepared.message}.`), execution, started);
    }
    const execution: McpToolExecution = { contentItems: prepared.contentItems, mediaItems: prepared.media.length, refreshTriggered: result.refreshTriggered === true };
    let committed: string;
    try {
      committed = await this.#idempotencyStore.store(idempotencyKey, { resultJson: prepared.resultJson, media: prepared.media }, { ...idempotencyContext, deadline: undefined, firstCommitDeadline: Date.now() + MCP_FIRST_COMMIT_RESERVE_MS });
    } catch (error) {
      if (error instanceof McpIdempotencyOutcomeUnknownError) {
        return this.finishRunMcpTool(executionRequest, runtimeError("mcp_commit_failed", "MCP tool outcome could not be confirmed."), execution, started, error);
      }
      if (error instanceof McpIdempotencyStaleCustodyError) {
        return this.finishRunMcpTool(executionRequest, runtimeError("mcp_custody_lost", "MCP tool execution lost runtime custody."), execution, started);
      }
      if (error instanceof McpIdempotencyRejectedResultError) {
        return this.finishRunMcpTool(executionRequest, runtimeError("mcp_commit_failed", "MCP tool result could not be committed."), execution, started, error);
      }
      return this.finishRunMcpTool(executionRequest, runtimeError("mcp_commit_failed", "MCP tool result could not be committed."), execution, started, isEngineDependencyError(error) ? error : undefined);
    }
    return this.finishRunMcpTool(executionRequest, completedResponse(committed), execution, started);
  }

  private async observePhase<T>(request: RunMcpToolRequest, claimId: string, phase: string, budget: McpExecutionBudget, operation: () => Promise<T>): Promise<T> {
    const now = this.options.monotonicNow ?? (() => performance.now()); const started = now(); let outcome = "failed";
    try { const value = await operation(); outcome = "completed"; return value; }
    finally { safeConnectorLog(this.options.logger,"info",mcpPhaseCompletedLogRecord({...request,claimId,phase,outcome,durationMs:now()-started,elapsedMs:budget.elapsedMs(),remainingMs:budget.remainingMs(),attempt:1})); }
  }

  private async authorize(metadata: Metadata, method: string): Promise<RuntimeCaller> {
    const caller = await this.options.authenticator.authenticate({ metadata, method });
    if (!caller.ok) {
      throw new GrpcStatusError(caller.code === "Unauthenticated" ? status.UNAUTHENTICATED : status.PERMISSION_DENIED, caller.message, undefined);
    }
    return caller;
  }

  private ensureReady(): void {
    if (this.stopping || !this.options.ready()) {
      throw new GrpcStatusError(status.FAILED_PRECONDITION, "mcp connector not ready");
    }
  }

  metricsText(): string {
    return this.ownMetricsText() + operationMetricsText(this.#metrics.operations);
  }

  ownMetricsText(): string {
    const activeSessionCount = this.options.activeSessionCount ?? this.options.client.connectionCount;
    if (activeSessionCount !== undefined) {
      this.#metrics.setSessionsActive(activeSessionCount());
    }
    return this.#metrics.renderOwn();
  }

  operationSamples(): MetricSample[] {
    return this.#metrics.operations.collect();
  }

  private finishRunMcpTool(
    request: ResolvedMcpToolRequest,
    response: RunMcpToolResponse,
    execution: McpToolExecution,
    started: number,
    failure?: unknown,
  ): RunMcpToolResponse {
    if (!validateRunMcpToolResponse(response).ok) {
      throw new GrpcStatusError(status.INTERNAL, MCP_INTERNAL_ERROR_MESSAGE, undefined, { cause: new Error("the MCP tool response broke its contract") });
    }
    this.#metrics.recordRunTool({
      tool: request.toolName,
      status: runToolMetricStatus(response.status),
      errorKind: response.errorKind === undefined ? "" : mcpErrorKindName(response.errorKind),
      durationSeconds: Math.max(0, performance.now() - started) / 1000,
    });
    safeConnectorLog(this.options.logger, "info", runMcpToolLogRecord(request, response, execution, started, failure));
    return response;
  }

  private recordRunToolFailure(request: ResolvedMcpToolRequest, errorCode: string, cause: FailureCause, started: number): void {
    this.#metrics.recordRunTool({
      tool: request.toolName,
      status: "runtime_error",
      errorKind: errorCode,
      durationSeconds: Math.max(0, performance.now() - started) / 1000,
    });
    safeConnectorLog(this.options.logger, "info", runMcpToolFailureLogRecord(request, errorCode, cause, started));
  }
}

function storedExecution(resultJson: string): McpToolExecution {
  const content = (JSON.parse(resultJson) as { readonly content?: unknown }).content;
  const blocks = Array.isArray(content) ? content as unknown[] : [];
  const mediaItems = blocks.filter((block) => {
    const carrier = typeof block === "object" && block !== null && (block as { type?: unknown }).type === "resource" ? (block as { resource?: unknown }).resource : block;
    return typeof carrier === "object" && carrier !== null && "attachment_ref" in carrier;
  }).length;
  return { contentItems: blocks.length, mediaItems, refreshTriggered: false };
}

function completedResponse(resultJson: string): RunMcpToolResponse {
  return { status: RunMcpToolStatus.RUN_MCP_TOOL_STATUS_COMPLETED, resultJson, errorMessage: "", callSent: false };
}

function runtimeError(code: McpConnectorErrorCode, message: string, callSent = false): RunMcpToolResponse {
  const errorKind = mcpErrorKind(code);
  return {
    status: RunMcpToolStatus.RUN_MCP_TOOL_STATUS_RUNTIME_ERROR,
    errorKind,
    errorMessage: message,
    callSent: callSent && (errorKind === McpErrorKind.MCP_ERROR_KIND_CONNECTION_FAILED || errorKind === McpErrorKind.MCP_ERROR_KIND_TIMEOUT || errorKind === McpErrorKind.MCP_ERROR_KIND_INVALID_INPUT || errorKind === McpErrorKind.MCP_ERROR_KIND_INTERNAL),
  };
}

function safeConnectorLog(logger: McpConnectorLogger, level: "info" | "warn" | "error", record: McpLogRecord): void {
  try {
    if (level === "warn") {
      (logger.warn ?? logger.info).call(logger, record);
      return;
    }
    logger[level](record);
  } catch {
  }
}

function runMcpToolThrownErrorKind(error: unknown): string {
  if (error instanceof McpConnectorError) {
    return error.code;
  }
  if (error instanceof GrpcStatusError) {
    switch (error.code) {
      case status.UNAUTHENTICATED:
        return "mcp_unauthenticated";
      case status.PERMISSION_DENIED:
        return "runtime_binding_token_rejected";
      case status.FAILED_PRECONDITION:
        return "mcp_not_ready";
      case status.INVALID_ARGUMENT:
        return "mcp_invalid_input";
      default:
        return "mcp_transport_failed";
    }
  }
  return "mcp_connection_failed";
}

function runMcpToolLogRecord(
  request: ResolvedMcpToolRequest,
  response: RunMcpToolResponse,
  execution: McpToolExecution,
  started: number,
  failure?: unknown,
): RunMcpToolLogRecord {
  const errorCode = response.errorKind === undefined ? "" : mcpErrorKindName(response.errorKind);
  const record: RunMcpToolLogRecord = {
    "request.id": request.claimId,
    "workspace.id": request.workspaceId,
    "session.id": request.sessionId,
    "thread.id": request.sessionThreadId,
    "tool.use.event.id": request.toolUseEventId,
    operation: "run_mcp_tool",
    "event.kind": "mcpconnector.call",
    component: "mcp-connector",
    "duration.ms": Math.round(performance.now() - started),
    "mcp.server.name": request.mcpServerName,
    "mcp.tool.name": request.toolName,
    status: runToolMetricStatus(response.status),
    "mcp.credential.refresh_triggered": execution.refreshTriggered,
    "mcp.result.content_count": execution.contentItems,
    "mcp.result.attachment_count": execution.mediaItems,
  };
  if (errorCode !== "") {
    const message = response.errorMessage.replace(/\.$/, "");
    const cause = failure === undefined ? causeOf(response.errorMessage) : causeOf(new Error(message, { cause: failure }));
    return { ...record, ...semanticErrorFields({ errorCode, cause }) };
  }
  return record;
}

function runMcpToolFailureLogRecord(
  request: ResolvedMcpToolRequest,
  errorCode: string,
  cause: FailureCause,
  started: number,
): RunMcpToolLogRecord {
  return {
    "request.id": request.claimId,
    "workspace.id": request.workspaceId,
    "session.id": request.sessionId,
    "thread.id": request.sessionThreadId,
    "tool.use.event.id": request.toolUseEventId,
    operation: "run_mcp_tool",
    "event.kind": "mcpconnector.call",
    component: "mcp-connector",
    "duration.ms": Math.round(performance.now() - started),
    "mcp.server.name": request.mcpServerName,
    "mcp.tool.name": request.toolName,
    status: "runtime_error",
    "mcp.credential.refresh_triggered": false,
    "mcp.result.content_count": 0,
    "mcp.result.attachment_count": 0,
    ...semanticErrorFields({ errorCode, cause }),
  };
}

export function connectorCause(error: unknown): FailureCause {
  return mcpFailureCause(error, (own) => own instanceof GrpcStatusError || own instanceof McpDiscoveryError);
}

export class GrpcStatusError extends Error {
  constructor(
    readonly code: status,
    message: string,
    readonly metadata: Metadata = new Metadata(),
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = "GrpcStatusError";
  }
}

type InitialDiscoveryFailure = {
  readonly kind: "credential_unavailable" | "server_unavailable" | "discovery_timeout" | "manifest_invalid";
  readonly code: status.FAILED_PRECONDITION | status.UNAVAILABLE | status.DEADLINE_EXCEEDED;
};

function initialDiscoveryFailure(error: unknown): InitialDiscoveryFailure | undefined {
  if (error instanceof McpDiscoveryError) {
    return { kind: "manifest_invalid", code: status.FAILED_PRECONDITION };
  }
  if (!(error instanceof McpConnectorError)) {
    return undefined;
  }
  switch (error.code) {
    case "mcp_credential_required":
    case "mcp_authentication_failed":
      return { kind: "credential_unavailable", code: status.FAILED_PRECONDITION };
    case "mcp_timeout":
      return { kind: "discovery_timeout", code: status.DEADLINE_EXCEEDED };
    case "mcp_connection_failed":
      return error.retryStatus === "exhausted" || error.retryStatus === "terminal"
        ? { kind: "server_unavailable", code: status.UNAVAILABLE }
        : undefined;
    default:
      return undefined;
  }
}

function initialDiscoveryStatusError(failure: InitialDiscoveryFailure): GrpcStatusError {
  const metadata = new Metadata();
  metadata.set(MCP_FAILURE_KIND_METADATA_KEY, failure.kind);
  return new GrpcStatusError(failure.code, "mcp manifest discovery failed", metadata);
}

function logInitialDiscoveryFailure(
  logger: McpConnectorLogger,
  request: ListMcpToolsRequest,
  failure: InitialDiscoveryFailure | undefined,
  cause: FailureCause,
): void {
  try {
    logger.error({
      event: "mcp_manifest_discovery_failed",
      "event.kind": "mcp_manifest_discovery_failed",
      operation: "mcp_manifest_list",
      component: "mcp-connector",
      "workspace.id": request.workspaceId,
      "session.id": request.sessionId,
      "mcp.server.name": request.mcpServerName,
      "mcp.failure.kind": failure?.kind ?? "internal",
      ...semanticErrorFields({ errorCode: failure?.kind ?? "internal", cause }),
    });
  } catch {
  }
}

function mcpIdempotencyContext(request: RunMcpToolRequest, runtimeId: string, claimId: string): McpIdempotencyContext {
  return {
    claimId,
    workspaceId: request.workspaceId,
    sessionId: request.sessionId,
    sessionThreadId: request.sessionThreadId,
    bindingId: request.bindingId,
    bindingGeneration: request.bindingGeneration,
    runtimeProcessId: request.runtimeProcessId,
    runtimeId,
  };
}

function resolvedMcpRequest(
  request: RunMcpToolRequest,
  claimId: string,
  executor?: { readonly mcpServerName: string; readonly toolName: string; readonly inputJson: string },
): ResolvedMcpToolRequest {
  return {
    ...request,
    claimId,
    mcpServerName: executor?.mcpServerName ?? "",
    toolName: executor?.toolName ?? "",
    inputJson: executor?.inputJson ?? "{}",
  };
}

export function filterManifestTools(
  tools: readonly McpClientTool[],
  builtinToolNames: ReadonlySet<string>,
): Pick<ListMcpToolsResponse, "tools" | "omittedTools"> {
  const emitted: McpToolDefinition[] = [];
  const omittedTools: ListMcpToolsResponse["omittedTools"] = [];
  for (const tool of tools) {
    if (tool.enabled === false) {
      continue;
    }
    if (builtinToolNames.has(tool.name)) {
      omittedTools.push({ name: tool.name, reason: "builtin_name_collision" });
      continue;
    }
    emitted.push({
      name: tool.name,
      title: tool.title ?? "",
      description: tool.description,
      inputSchemaJson: canonicalJson(tool.inputSchema),
      ...(tool.outputSchema === undefined ? {} : { outputSchemaJson: canonicalJson(tool.outputSchema) }),
      ...(tool.readOnlyHint === undefined ? {} : { readOnlyHint: tool.readOnlyHint }),
      ...(tool.destructiveHint === undefined ? {} : { destructiveHint: tool.destructiveHint }),
      ...(tool.idempotentHint === undefined ? {} : { idempotentHint: tool.idempotentHint }),
      ...(tool.openWorldHint === undefined ? {} : { openWorldHint: tool.openWorldHint }),
    });
  }
  return { tools: emitted, omittedTools };
}

const PlatformBuiltinToolNames = new Set([
  "memory",
  "spawn_agent",
  "send_message",
  "wait_agent",
  "interrupt_agent",
  "close_agent",
  "resume_agent",
  "list_agents",
]);

function mcpErrorKindName(kind: McpErrorKind): McpConnectorErrorCode | "" {
  switch (kind) {
    case McpErrorKind.MCP_ERROR_KIND_INVALID_INPUT:
      return "mcp_invalid_input";
    case McpErrorKind.MCP_ERROR_KIND_CONNECTION_FAILED:
      return "mcp_connection_failed";
    case McpErrorKind.MCP_ERROR_KIND_AUTHENTICATION_FAILED:
      return "mcp_authentication_failed";
    case McpErrorKind.MCP_ERROR_KIND_CREDENTIAL_REQUIRED:
      return "mcp_credential_required";
    case McpErrorKind.MCP_ERROR_KIND_TIMEOUT:
      return "mcp_timeout";
    case McpErrorKind.MCP_ERROR_KIND_CLAIM_CONFLICT:
      return "mcp_claim_conflict";
    case McpErrorKind.MCP_ERROR_KIND_IN_FLIGHT:
      return "mcp_in_flight";
    case McpErrorKind.MCP_ERROR_KIND_COMMIT_FAILED:
      return "mcp_commit_failed";
    case McpErrorKind.MCP_ERROR_KIND_CUSTODY_LOST:
      return "mcp_custody_lost";
    case McpErrorKind.MCP_ERROR_KIND_INTERNAL:
      return "mcp_internal_error";
    case McpErrorKind.MCP_ERROR_KIND_RESULT_TOO_LARGE:
      return "mcp_result_too_large";
    default:
      return "";
  }
}

function runToolMetricStatus(status: RunMcpToolStatus): McpConnectorRunToolMetric["status"] {
  switch (status) {
    case RunMcpToolStatus.RUN_MCP_TOOL_STATUS_COMPLETED:
      return "completed";
    case RunMcpToolStatus.RUN_MCP_TOOL_STATUS_RUNTIME_ERROR:
      return "runtime_error";
    default:
      return "unspecified";
  }
}

function mcpOperationFailureOutcome(error: unknown): "error" | "cancelled" | "timeout" | "rejected" {
  if (error instanceof GrpcStatusError) {
    if (error.code === status.CANCELLED) return "cancelled";
    if (error.code === status.DEADLINE_EXCEEDED) return "timeout";
    if ([status.UNAUTHENTICATED, status.PERMISSION_DENIED, status.INVALID_ARGUMENT, status.FAILED_PRECONDITION].includes(error.code)) return "rejected";
  }
  if (error instanceof McpConnectorError) {
    if (error.code === "mcp_timeout") return "timeout";
    if (error.code === "mcp_invalid_input") return "rejected";
  }
  return "error";
}
