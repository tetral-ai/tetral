import { mcpPhaseCompletedLogRecord } from "./logger.js";
import type { McpConnectorLogger } from "./service.js";
import { credentials, status } from "@grpc/grpc-js";
import { traceparentClientInterceptor } from "@tetral/ts-observability";
import type {
  ClientUnaryCall,
  CallOptions,
  ChannelOptions,
  Metadata,
  ServiceError,
} from "@grpc/grpc-js";
import { AgentControllerServiceClient } from "@tetral/gateway-protocol/src/gen-agent-controller/tetral/agent_controller/v1/agent_controller.js";
import {
  McpErrorKind,
  McpRetryStatus,
  RunMcpToolStatus,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { RunMcpToolResponse } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type {
  ClaimMcpToolResultRequest,
  ClaimMcpToolResultResponse,
  CommitMcpToolResultRequest,
  CommitMcpToolResultResponse,
  RelinquishMcpToolResultRequest,
  RelinquishMcpToolResultResponse,
} from "@tetral/gateway-protocol/src/gen-agent-controller/tetral/agent_controller/v1/agent_controller.js";
import { roleMetadata } from "@tetral/gateway-protocol/src/role-token.js";
import {
  McpIdempotencyStaleCustodyError,
  McpIdempotencyOutcomeUnknownError,
  parseStoredRunMcpToolResponse,
  serializePendingRunMcpToolResponse,
} from "./idempotency.js";
import type { IdempotencyClaim, IdempotencyKey, McpIdempotencyContext, McpIdempotencyStore, PendingStoredRunMcpToolResponse } from "./idempotency.js";
import { mcpGrpcClientKeepaliveOptions } from "./transport.js";
import { MCP_CLAIM_RPC_TIMEOUT_MS, MCP_COMMIT_RPC_TIMEOUT_MS } from "./phase-budgets.js";

export { MCP_CLAIM_RPC_TIMEOUT_MS, MCP_COMMIT_RPC_TIMEOUT_MS } from "./phase-budgets.js";

const MCP_COMMIT_RETRY_BACKOFF_MS = [100, 300, 1_000] as const;

const MCP_COMMIT_PAYLOAD_REJECTION_RESULT: PendingStoredRunMcpToolResponse = {
  response: {
    status: RunMcpToolStatus.RUN_MCP_TOOL_STATUS_RUNTIME_ERROR,
    resultText: "MCP tool result could not be committed.",
    attachments: [],
    errorKind: McpErrorKind.MCP_ERROR_KIND_COMMIT_FAILED,
    retryStatus: McpRetryStatus.MCP_RETRY_STATUS_TERMINAL,
  },
  contentItems: 0,
  refreshTriggered: false,
};

export const AgentControllerMcpCommitGrpcMessageBytes = 10 * 1024 * 1024 + 256 * 1024;

export function agentControllerMcpCommitGrpcChannelOptions(): ChannelOptions {
  return {
    "grpc.max_receive_message_length": AgentControllerMcpCommitGrpcMessageBytes,
    "grpc.max_send_message_length": AgentControllerMcpCommitGrpcMessageBytes,
    ...mcpGrpcClientKeepaliveOptions(),
  };
}

export interface AgentControllerMcpToolResultClient {
  claimMcpToolResult(
    request: ClaimMcpToolResultRequest,
    metadata: Metadata,
    options: CallOptions,
    callback: (error: ServiceError | null, response: ClaimMcpToolResultResponse) => void,
  ): unknown;
  commitMcpToolResult(
    request: CommitMcpToolResultRequest,
    metadata: Metadata,
    options: CallOptions,
    callback: (error: ServiceError | null, response: CommitMcpToolResultResponse) => void,
  ): unknown;
  relinquishMcpToolResult(
    request: RelinquishMcpToolResultRequest,
    metadata: Metadata,
    options: CallOptions,
    callback: (error: ServiceError | null, response: RelinquishMcpToolResultResponse) => void,
  ): unknown;
}

type McpToolClaimResult =
  | { readonly type: "acquired"; readonly executor: { readonly mcpServerName: string; readonly toolName: string; readonly inputJson: string } }
  | { readonly type: "already_completed"; readonly resultJson: string }
  | { readonly type: "in_flight" }
  | { readonly type: "stale" };

type McpToolCommitResult =
  | { readonly type: "committed"; readonly attachmentRef: string }
  | { readonly type: "duplicate"; readonly attachmentRef: string }
  | { readonly type: "stale" };

type McpToolRelinquishResult =
  | { readonly type: "relinquished" }
  | { readonly type: "duplicate" }
  | { readonly type: "stale" };

class AgentControllerMcpResultContractError extends Error {
  constructor(operation: string) {
    super(`${operation} returned an invalid result variant`);
    this.name = "AgentControllerMcpResultContractError";
  }
}

export interface AgentControllerMcpToolResultIdempotencyStoreOptions {
  readonly logger?: Pick<McpConnectorLogger, "info"> | undefined;
  readonly address: string;
  readonly roleToken: string;
  readonly client?: AgentControllerMcpToolResultClient;
  readonly claimTimeoutMs?: number | undefined;
  readonly commitTimeoutMs?: number | undefined;
  readonly relinquishTimeoutMs?: number | undefined;
  readonly now?: (() => number) | undefined;
  readonly sleep?: ((delayMs: number) => Promise<void>) | undefined;
}

export class AgentControllerMcpToolResultIdempotencyStore implements McpIdempotencyStore {
  readonly #localClaims = new Set<string>();
  private readonly client: AgentControllerMcpToolResultClient;
  private readonly claimTimeoutMs: number;
  private readonly commitTimeoutMs: number;
  private readonly relinquishTimeoutMs: number;
  private stopping = false;
  private readonly now: () => number;
  private readonly sleep: (delayMs: number) => Promise<void>;

  constructor(private readonly options: AgentControllerMcpToolResultIdempotencyStoreOptions) {
    this.client = options.client ?? new AgentControllerServiceClient(options.address, credentials.createInsecure(), { ...agentControllerMcpCommitGrpcChannelOptions(), interceptors: [traceparentClientInterceptor] });
    this.claimTimeoutMs = options.claimTimeoutMs ?? MCP_CLAIM_RPC_TIMEOUT_MS;
    this.commitTimeoutMs = options.commitTimeoutMs ?? MCP_COMMIT_RPC_TIMEOUT_MS;
    this.relinquishTimeoutMs =
      options.relinquishTimeoutMs ?? MCP_COMMIT_RPC_TIMEOUT_MS;
    this.now = options.now ?? Date.now;
    this.sleep = options.sleep ?? sleep;
  }

  beginDrain(deadline: Date): void {
    drainAgentControllerCalls(this.client, deadline);
  }
  close(): Promise<void> {
    this.stopping = true;
    return closeAgentControllerCalls(this.client);
  }
  async claim(
    key: IdempotencyKey,
    context?: McpIdempotencyContext,
  ): Promise<IdempotencyClaim> {
    if (context === undefined) {
      throw new Error("mcp tool idempotency context is required");
    }
    let response: ClaimMcpToolResultResponse;
    try {
      response = await claimMcpToolResult(
        this.client,
        claimMcpToolResultRequest(key, context),
        await this.metadata(),
        {
          deadline: new Date(
            Math.min(
              this.now() + this.claimTimeoutMs,
              context.deadline ?? Infinity,
              context.phaseDeadline?.() ?? Infinity,
            ),
          ),
        },
      );
    } catch (error) {
      if ((error as Partial<ServiceError>).code === status.ALREADY_EXISTS) {
        return { status: "conflict" };
      }
      throw error;
    }
    const result = parseMcpToolClaimResult(response);
    if (result.type === "already_completed") {
      const stored = parseStoredRunMcpToolResponse(result.resultJson);
      this.releaseLocalClaim(key, context);
      return { status: "replay", stored };
    }
    if (result.type === "acquired") {
      const localKey = localMcpClaimKey(key, context);
      if (this.#localClaims.has(localKey)) {
        return { status: "in_flight" };
      }
      this.#localClaims.add(localKey);
      return {
        status: "new",
        executor: result.executor,
      };
    }
    if (result.type === "in_flight") {
      return { status: "in_flight" };
    }
    return { status: "stale_custody" };
  }

  private async observeFirstCommit<T>(attempt: number, key: IdempotencyKey, context: McpIdempotencyContext, operation: () => Promise<T>): Promise<T> {
    if (attempt > 0) return operation();
    const started = performance.now(); let outcome = "failed";
    try { const value = await operation(); outcome = "ack_received"; return value; }
    finally { try { this.options.logger?.info(mcpPhaseCompletedLogRecord({...context,toolUseEventId:key.toolUseEventId,phase:"first_commit",outcome,attempt:1,durationMs:performance.now()-started})); } catch { /* receipt ownership is independent of logging */ } }
  }

  async store(key: IdempotencyKey, stored: PendingStoredRunMcpToolResponse, context?: McpIdempotencyContext) {
    if (context === undefined) {
      throw new Error("mcp tool idempotency context is required");
    }
    const request: CommitMcpToolResultRequest = freezeCommitRequest({
      scope: claimMcpToolResultRequest(key, context).scope,
      toolUseEventId: key.toolUseEventId,
      claimId: context.claimId,
      resultJson: serializePendingRunMcpToolResponse(stored),
      inlineMedia: stored.response.attachments.map((attachment) => ({
        data: new Uint8Array(attachment.data),
        mime: attachment.mime,
        suggestedFilename: attachment.suggestedFilename,
      })),
    });
    let activeRequest = request;
    let activeStored = stored;
    let committingPayloadRejection = false;
    let result: McpToolCommitResult;
    let committedResponse: RunMcpToolResponse | undefined;
    let outcomeUnknown = false;
    let recoveryStarted: number | undefined;
    let recoveryAttempts=0;
    let lastError: unknown;
    for (let attempt = 0; ; attempt++) {
      if (
        this.stopping ||
        this.now() >=
          Math.min(
            context.deadline ?? Infinity,
            context.phaseDeadline?.() ?? Infinity,
          )
      )
        throw new McpIdempotencyOutcomeUnknownError(lastError === undefined ? undefined : { cause: lastError });
      let metadata: Metadata;
      try {
        metadata = await this.metadata();
      } catch (error) {
        if (!outcomeUnknown) {
          this.releaseLocalClaim(key, context);
          throw error;
        }
        lastError = error;
        const delayIndex = Math.min(
          attempt,
          MCP_COMMIT_RETRY_BACKOFF_MS.length - 1,
        );
        await this.sleep(
          Math.max(
            0,
            Math.min(
              MCP_COMMIT_RETRY_BACKOFF_MS[delayIndex] ?? 1_000,
              (context.deadline ?? Infinity) - this.now(),
              (context.phaseDeadline?.() ?? Infinity) - this.now(),
            ),
          ),
        );
        continue;
      }
      try {
        if(outcomeUnknown){recoveryStarted??=performance.now();recoveryAttempts++;}
        const response = await this.observeFirstCommit(attempt,key,context, () => commitMcpToolResult(
          this.client,
          activeRequest,
          metadata,
          {
            deadline: new Date(
              Math.min(
                this.now() + this.commitTimeoutMs,
                attempt === 0 ? context.firstCommitDeadline ?? Infinity : Infinity,
                context.deadline ?? Infinity,
                context.phaseDeadline?.() ?? Infinity,
              ),
            ),
          },
        ));
        try {
          result = parseMcpToolCommitResult(response);
          if (result.type !== "stale") {
            committedResponse = materializeCommittedMcpToolResponse(activeStored, result.attachmentRef);
          }
        } catch (error) {
          lastError = error;
          outcomeUnknown = true;
          const delayIndex = Math.min(
            attempt,
            MCP_COMMIT_RETRY_BACKOFF_MS.length - 1,
          );
          await this.sleep(
            Math.max(
              0,
              Math.min(
                MCP_COMMIT_RETRY_BACKOFF_MS[delayIndex] ?? 1_000,
                (context.deadline ?? Infinity) - this.now(),
                (context.phaseDeadline?.() ?? Infinity) - this.now(),
              ),
            ),
          );
          continue;
        }
        break;
      } catch (error) {
        const disposition = mcpCommitFailureDisposition(error);
        if (disposition === "result_payload_rejected" && !committingPayloadRejection) {
          activeRequest = freezeCommitRequest({
            ...request,
            resultJson: serializePendingRunMcpToolResponse(MCP_COMMIT_PAYLOAD_REJECTION_RESULT),
            inlineMedia: [],
          });
          activeStored = MCP_COMMIT_PAYLOAD_REJECTION_RESULT;
          committingPayloadRejection = true;
          outcomeUnknown = false;
          continue;
        }
        if (disposition === "stale_custody" || disposition === "result_payload_rejected") {
          this.releaseLocalClaim(key, context);
          throw new McpIdempotencyStaleCustodyError();
        }
        lastError = error;
        outcomeUnknown = true;
        const delayIndex = Math.min(
          attempt,
          MCP_COMMIT_RETRY_BACKOFF_MS.length - 1,
        );
        await this.sleep(
          Math.max(
            0,
            Math.min(
              MCP_COMMIT_RETRY_BACKOFF_MS[delayIndex] ?? 1_000,
              (context.deadline ?? Infinity) - this.now(),
              (context.phaseDeadline?.() ?? Infinity) - this.now(),
            ),
          ),
        );
      }
    }
    if (result.type === "stale") {
      this.releaseLocalClaim(key, context);
      throw new McpIdempotencyStaleCustodyError();
    }
    this.releaseLocalClaim(key, context);
    if(recoveryStarted!==undefined) { try { this.options.logger?.info(mcpPhaseCompletedLogRecord({...context,toolUseEventId:key.toolUseEventId,phase:"receipt_recovery",outcome:"converged",attempt:recoveryAttempts,durationMs:performance.now()-recoveryStarted})); } catch {} }
    return committedResponse!;
  }

  async fail(key: IdempotencyKey, context?: McpIdempotencyContext): Promise<void> {
    if (context === undefined) {
      return;
    }
    const request = relinquishMcpToolResultRequest(key, context);
    try {
      for (let attempt = 0; ; attempt += 1) {
        try {
          const response = await relinquishMcpToolResult(
            this.client,
            request,
            await this.metadata(),
            {
              deadline: new Date(
                Math.min(
                  this.now() + this.relinquishTimeoutMs,
                  context.deadline ?? Infinity,
                  context.phaseDeadline?.() ?? Infinity,
                ),
              ),
            },
          );
          parseMcpToolRelinquishResult(response);
          return;
        } catch (error) {
          if (!mcpRelinquishTransportRetryable(error) || attempt >= MCP_COMMIT_RETRY_BACKOFF_MS.length) {
            throw error;
          }
          await this.sleep(MCP_COMMIT_RETRY_BACKOFF_MS[attempt]!);
        }
      }
    } finally {
      this.releaseLocalClaim(key, context);
    }
  }

  private releaseLocalClaim(key: IdempotencyKey, context: McpIdempotencyContext): void {
    this.#localClaims.delete(localMcpClaimKey(key, context));
  }

  private async metadata(): Promise<Metadata> {
    return roleMetadata(this.options.roleToken);
  }
}

type McpCommitFailureDisposition = "result_payload_rejected" | "stale_custody" | "outcome_unknown";

function mcpCommitFailureDisposition(error: unknown): McpCommitFailureDisposition {
  switch ((error as Partial<ServiceError>).code) {
    case status.INVALID_ARGUMENT:
      return "result_payload_rejected";
    case status.ALREADY_EXISTS:
    case status.FAILED_PRECONDITION:
    case status.NOT_FOUND:
    case status.PERMISSION_DENIED:
    case status.UNAUTHENTICATED:
      return "stale_custody";
    default:
      return "outcome_unknown";
  }
}

function mcpRelinquishTransportRetryable(error: unknown): boolean {
  if (error instanceof AgentControllerMcpResultContractError) {
    return false;
  }
  const code = (error as Partial<ServiceError>).code;
  return code === undefined || code === status.UNAVAILABLE || code === status.DEADLINE_EXCEEDED ||
    code === status.INTERNAL || code === status.UNKNOWN;
}

const agentControllerCalls = new WeakMap<
  object,
  {
    stopping: boolean;
    calls: Map<ClientUnaryCall, Promise<void>>;
    deadline?: number;
    timer?: ReturnType<typeof setTimeout>;
    closed?: Promise<void>;
  }
>();
function callOwner(client: object) {
  let owner = agentControllerCalls.get(client);
  if (owner === undefined) {
    owner = { stopping: false, calls: new Map() };
    agentControllerCalls.set(client, owner);
  }
  return owner;
}
async function trackedAgentControllerCall<T>(
  client: object,
  method: string,
  request: unknown,
  metadata: Metadata,
  options: CallOptions,
): Promise<T> {
  const owner = callOwner(client);
  if (owner.stopping) throw new Error("MCP Agent Controller client closing");
  if (owner.deadline !== undefined) {
    const configured =
      options.deadline instanceof Date
        ? options.deadline.getTime()
        : typeof options.deadline === "number"
          ? options.deadline
          : Infinity;
    options = {
      ...options,
      deadline: new Date(Math.min(configured, owner.deadline)),
    };
  }
  let call: ClientUnaryCall | undefined,
    settled = false,
    joined!: () => void;
  const join = new Promise<void>((resolve) => {
    joined = resolve;
  });
  try {
    return await new Promise<T>((resolve, reject) => {
      const invoke = (
        client as Record<
          string,
          (
            request: unknown,
            metadata: Metadata,
            options: CallOptions,
            callback: (error: ServiceError | null, response: T) => void,
          ) => ClientUnaryCall
        >
      )[method]!;
      call = invoke.call(
        client,
        request,
        metadata,
        options,
        (error, response) => {
          settled = true;
          joined();
          if (error !== null) reject(error);
          else resolve(response);
        },
      );
      if (!settled) owner.calls.set(call, join);
    });
  } finally {
    if (call !== undefined) owner.calls.delete(call);
  }
}
function drainAgentControllerCalls(client: object, deadline: Date): void {
  const owner = callOwner(client);
  owner.deadline = Math.min(owner.deadline ?? Infinity, deadline.getTime());
  if (owner.timer !== undefined) clearTimeout(owner.timer);
  owner.timer = setTimeout(
    () => {
      for (const call of owner.calls.keys()) call.cancel();
    },
    Math.max(0, owner.deadline - Date.now()),
  );
}
function closeAgentControllerCalls(client: object): Promise<void> {
  const owner = callOwner(client);
  if (owner.closed !== undefined) return owner.closed;
  owner.stopping = true;
  if (owner.timer !== undefined) clearTimeout(owner.timer);
  owner.closed = (async () => {
    const active = [...owner.calls.entries()];
    for (const [call] of active) call.cancel();
    await Promise.all(active.map(([, join]) => join));
    if (client instanceof AgentControllerServiceClient) client.close();
  })();
  return owner.closed;
}

function claimMcpToolResult(
  client: AgentControllerMcpToolResultClient,
  request: ClaimMcpToolResultRequest,
  metadata: Metadata,
  options: CallOptions,
): Promise<ClaimMcpToolResultResponse> {
  return trackedAgentControllerCall<ClaimMcpToolResultResponse>(
    client,
    "claimMcpToolResult",
    request,
    metadata,
    options,
  );
}

function commitMcpToolResult(
  client: AgentControllerMcpToolResultClient,
  request: CommitMcpToolResultRequest,
  metadata: Metadata,
  options: CallOptions,
): Promise<CommitMcpToolResultResponse> {
  return trackedAgentControllerCall<CommitMcpToolResultResponse>(
    client,
    "commitMcpToolResult",
    request,
    metadata,
    options,
  );
}

function relinquishMcpToolResult(
  client: AgentControllerMcpToolResultClient,
  request: RelinquishMcpToolResultRequest,
  metadata: Metadata,
  options: CallOptions,
): Promise<RelinquishMcpToolResultResponse> {
  return trackedAgentControllerCall<RelinquishMcpToolResultResponse>(
    client,
    "relinquishMcpToolResult",
    request,
    metadata,
    options,
  );
}

function claimMcpToolResultRequest(key: IdempotencyKey, context: McpIdempotencyContext): ClaimMcpToolResultRequest {
  return {
    scope: {
      workspaceId: context.workspaceId,
      sessionId: context.sessionId,
      sessionThreadId: context.sessionThreadId,
      binding: {
        bindingId: context.bindingId,
        bindingGeneration: context.bindingGeneration,
        runtimeProcessId: context.runtimeProcessId,
        targetRuntimeId: context.runtimeId,
      },
    },
    toolUseEventId: key.toolUseEventId,
    claimId: context.claimId,
  };
}

function relinquishMcpToolResultRequest(key: IdempotencyKey, context: McpIdempotencyContext): RelinquishMcpToolResultRequest {
  return {
    scope: claimMcpToolResultRequest(key, context).scope,
    toolUseEventId: key.toolUseEventId,
    claimId: context.claimId,
  };
}

function localMcpClaimKey(key: IdempotencyKey, context: McpIdempotencyContext): string {
  return `${context.workspaceId}\u0000${context.sessionId}\u0000${context.sessionThreadId}\u0000${key.toolUseEventId}\u0000${context.claimId}`;
}

function parseMcpToolClaimResult(response: ClaimMcpToolResultResponse): McpToolClaimResult {
  const variantCount = Number(response.acquired !== undefined) +
    Number(response.alreadyCompleted !== undefined) +
    Number(response.inFlight !== undefined) +
    Number(response.stale !== undefined);
  if (variantCount !== 1) {
    throw new AgentControllerMcpResultContractError("ClaimMcpToolResult");
  }
  if (response.acquired !== undefined) {
    return {
      type: "acquired",
      executor: {
        mcpServerName: response.acquired.mcpServerName,
        toolName: response.acquired.toolName,
        inputJson: response.acquired.inputJson,
      },
    };
  }
  if (response.alreadyCompleted !== undefined) {
    return { type: "already_completed", resultJson: response.alreadyCompleted.resultJson };
  }
  if (response.inFlight !== undefined) {
    return { type: "in_flight" };
  }
  return { type: "stale" };
}

function parseMcpToolCommitResult(response: CommitMcpToolResultResponse): McpToolCommitResult {
  const variantCount = Number(response.committed !== undefined) +
    Number(response.duplicate !== undefined) +
    Number(response.stale !== undefined);
  if (variantCount !== 1) {
    throw new AgentControllerMcpResultContractError("CommitMcpToolResult");
  }
  if (response.committed !== undefined) {
    return { type: "committed", attachmentRef: response.committed.attachmentRef };
  }
  if (response.duplicate !== undefined) {
    return { type: "duplicate", attachmentRef: response.duplicate.attachmentRef };
  }
  return { type: "stale" };
}

function materializeCommittedMcpToolResponse(
  stored: PendingStoredRunMcpToolResponse,
  attachmentRef: string,
): RunMcpToolResponse {
  const pendingAttachments = stored.response.attachments;
  if (pendingAttachments.length === 0) {
    if (attachmentRef !== "") {
      throw new AgentControllerMcpResultContractError("CommitMcpToolResult");
    }
    return {
      ...stored.response,
      attachments: [],
    };
  }
  if (pendingAttachments.length !== 1 || attachmentRef === "") {
    throw new AgentControllerMcpResultContractError("CommitMcpToolResult");
  }
  const attachment = pendingAttachments[0]!;
  return {
    ...stored.response,
    attachments: [{
      attachmentRef,
      mime: attachment.mime,
      sizeBytes: attachment.data.byteLength,
      suggestedFilename: attachment.suggestedFilename,
    }],
  };
}

function parseMcpToolRelinquishResult(response: RelinquishMcpToolResultResponse): McpToolRelinquishResult {
  const variantCount = Number(response.relinquished !== undefined) +
    Number(response.duplicate !== undefined) +
    Number(response.stale !== undefined);
  if (variantCount !== 1) {
    throw new AgentControllerMcpResultContractError("RelinquishMcpToolResult");
  }
  if (response.relinquished !== undefined) {
    return { type: "relinquished" };
  }
  if (response.duplicate !== undefined) {
    return { type: "duplicate" };
  }
  return { type: "stale" };
}

function freezeCommitRequest(request: CommitMcpToolResultRequest): CommitMcpToolResultRequest {
  for (const media of request.inlineMedia) {
    Object.freeze(media);
  }
  Object.freeze(request.inlineMedia);
  if (request.scope?.binding !== undefined) {
    Object.freeze(request.scope.binding);
  }
  if (request.scope !== undefined) {
    Object.freeze(request.scope);
  }
  return Object.freeze(request);
}

function sleep(delayMs: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, delayMs));
}
