import { credentials, status } from "@grpc/grpc-js";
import { traceparentClientInterceptor } from "@tetral/ts-observability";
import type {
  CallOptions,
  ClientUnaryCall,
  ChannelOptions,
  Metadata,
  ServiceError,
} from "@grpc/grpc-js";
import { AgentControllerServiceClient } from "@tetral/gateway-protocol/src/gen-agent-controller/tetral/agent_controller/v1/agent_controller.js";
import type {
  ResolvedTransientAttachment,
  ResolveTransientAttachmentRequest,
  ResolveTransientAttachmentResponse,
  RuntimeScope,
} from "@tetral/gateway-protocol/src/gen-agent-controller/tetral/agent_controller/v1/agent_controller.js";
import { ProviderAttachmentRejectionReason } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type {
  ProviderAttachmentRejection,
  ProviderRequest,
  ProviderRequestAttachment,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { ResolvedProviderRequestAttachment } from "@tetral/gateway-lowering/src/request.js";
import type { ProviderErrorInput } from "@tetral/gateway-lowering/src/errors.js";
import { roleMetadata } from "@tetral/gateway-protocol/src/role-token.js";
import type { ProviderAttachmentFailure, ProviderAttachmentResolveInput, ProviderAttachmentResolver } from "./service.js";
import { GatewayGrpcKeepaliveTimeMs, GatewayGrpcKeepaliveTimeoutMs } from "./bounds.js";

export const AgentControllerAttachmentGrpcMessageBytes = 10 * 1024 * 1024 + 64 * 1024;

export function agentControllerAttachmentGrpcChannelOptions(): ChannelOptions {
  return {
    "grpc.max_receive_message_length": AgentControllerAttachmentGrpcMessageBytes,
    "grpc.max_send_message_length": AgentControllerAttachmentGrpcMessageBytes,
    "grpc.keepalive_time_ms": GatewayGrpcKeepaliveTimeMs,
    "grpc.keepalive_timeout_ms": GatewayGrpcKeepaliveTimeoutMs,
    "grpc.keepalive_permit_without_calls": 0,
  };
}

export interface AgentControllerAttachmentResolverOptions {
  readonly address: string;
  readonly roleToken: string;
  readonly client?: AgentControllerAttachmentClient;
}

export interface AgentControllerAttachmentClient {
  resolveTransientAttachment(
    request: ResolveTransientAttachmentRequest,
    metadata: Metadata,
    options: CallOptions,
    callback: (error: ServiceError | null, response: ResolveTransientAttachmentResponse) => void,
  ): unknown;
}

export class AgentControllerAttachmentResolver implements ProviderAttachmentResolver {
  private readonly client: AgentControllerAttachmentClient;
  private readonly calls = new Map<ClientUnaryCall, Promise<void>>();
  private closing = false;
  private closed: Promise<void> | undefined;

  constructor(private readonly options: AgentControllerAttachmentResolverOptions) {
    this.client = options.client ?? new AgentControllerServiceClient(options.address, credentials.createInsecure(), { ...agentControllerAttachmentGrpcChannelOptions(), interceptors: [traceparentClientInterceptor] });
  }

  close(): Promise<void> {
    if (this.closed !== undefined) return this.closed;
    this.closing = true;
    this.closed = (async () => {
      const active = [...this.calls.entries()];
      for (const [call] of active) call.cancel();
      await Promise.all(active.map(([, join]) => join));
      if (this.client instanceof AgentControllerServiceClient)
        this.client.close();
    })();
    return this.closed;
  }

  private async call<Response>(
    method: keyof AgentControllerAttachmentClient,
    request: unknown,
    metadata: Metadata,
    deadline: number,
    signal?: AbortSignal,
  ): Promise<Response> {
    if (this.closing) throw new Error("Agent Controller attachment client closing");
    signal?.throwIfAborted();
    if (!Number.isFinite(deadline) || deadline <= Date.now())
      throw new Error("Provider attachment deadline exhausted");
    let call: ClientUnaryCall | undefined,
      settled = false,
      joined!: () => void;
    const join = new Promise<void>((resolve) => {
      joined = resolve;
    });
    const cancel = () => call?.cancel();
    try {
      return await new Promise<Response>((resolve, reject) => {
        const invoke = this.client[method] as unknown as (
          request: unknown,
          metadata: Metadata,
          options: CallOptions,
          callback: (error: ServiceError | null, response: Response) => void,
        ) => ClientUnaryCall;
        call = invoke.call(
          this.client,
          request,
          metadata,
          { deadline },
          (error, response) => {
            settled = true;
            joined();
            if (error !== null) reject(error);
            else resolve(response);
          },
        );
        if (!settled) this.calls.set(call, join);
        signal?.addEventListener("abort", cancel, { once: true });
        if (signal?.aborted) cancel();
      });
    } finally {
      signal?.removeEventListener("abort", cancel);
      if (call !== undefined) this.calls.delete(call);
    }
  }

  async resolve(input: ProviderAttachmentResolveInput): Promise<
    {
      readonly ok: true;
      readonly attachments: readonly ResolvedProviderRequestAttachment[];
      readonly rejections: readonly ProviderAttachmentRejection[];
    } |
    ProviderAttachmentFailure
  > {
    const deadline =
      input.deadline ?? Date.now() + (input.request.limits?.timeoutMs ?? 30000);
    const metadata = roleMetadata(this.options.roleToken);

    const scope = agentControllerScope(input.request, input.runtimeId);

    const resolved: ResolvedProviderRequestAttachment[] = [];
    const rejections: ProviderAttachmentRejection[] = [];
    for (const attachment of input.request.attachments) {
      input.abortSignal?.throwIfAborted();
      const transientResult = await this.resolveTransient(
        scope,
        attachment,
        metadata,
        input.abortSignal,
        deadline,
      );
      if (!transientResult.ok) {
        return transientResult;
      }
      if (transientResult.type === "rejection") {
        rejections.push(transientResult.rejection);
        continue;
      }
      resolved.push(transientResult.attachment);
    }
    return { ok: true, attachments: resolved, rejections };
  }

  private async resolveTransient(
    scope: RuntimeScope,
    attachment: ProviderRequestAttachment,
    metadata: Metadata,
    abortSignal: AbortSignal | undefined,
    deadline: number,
  ): Promise<
    {
      readonly ok: true;
      readonly type: "attachment";
      readonly attachment: ResolvedProviderRequestAttachment;
    } |
    {
      readonly ok: true;
      readonly type: "rejection";
      readonly rejection: ProviderAttachmentRejection;
    } |
    ProviderAttachmentFailure
  > {
    const transient = attachment.transient;
    if (transient === undefined) {
      return { ok: false, error: providerRequestInvalidError() };
    }
    let response: ResolveTransientAttachmentResponse;
    try {
      response = await this.call<ResolveTransientAttachmentResponse>(
        "resolveTransientAttachment",
        {
          scope,
          attachmentRef: transient.attachmentRef,
        },
        metadata,
        deadline,
        abortSignal,
      );
    } catch (error) {
      return { ok: false, error: classifyAttachmentAgentControllerError(error), cause: error };
    }
    abortSignal?.throwIfAborted();
    if (response.unavailable !== undefined && response.resolved === undefined) {
      return {
        ok: true,
        type: "rejection",
        rejection: {
          transientAttachmentRef: transient.attachmentRef,
          reason: ProviderAttachmentRejectionReason.PROVIDER_ATTACHMENT_REJECTION_REASON_DELETED,
        },
      };
    }
    if (
      response.resolved === undefined || response.unavailable !== undefined
      || response.resolved.data.length === 0
      || !sameTransientAttachmentMetadata(attachment, response.resolved)
    ) {
      return { ok: false, error: providerRequestInvalidError() };
    }
    return {
      ok: true,
      type: "attachment",
      attachment: {
        ...attachment,
        data: new Uint8Array(response.resolved.data),
      },
    };
  }
}

function agentControllerScope(request: ProviderRequest, runtimeId: string): RuntimeScope {
  return {
    workspaceId: request.workspaceId,
    sessionId: request.sessionId,
    sessionThreadId: request.sessionThreadId,
    binding: {
      bindingId: request.bindingId,
      bindingGeneration: request.bindingGeneration,
      targetRuntimeId: runtimeId,
      runtimeProcessId: request.runtimeProcessId,
    },
  };
}

function sameTransientAttachmentMetadata(left: ProviderRequestAttachment, right: ResolvedTransientAttachment): boolean {
  return left.transient !== undefined &&
    right !== undefined &&
    left.transient.attachmentRef === right.attachmentRef &&
    left.mime === right.mime &&
    left.filename === right.filename &&
    left.transient.sourcePath === right.sourcePath &&
    left.transient.pageRange === right.pageRange &&
    left.transient.detail === right.detail;
}

function attachmentAgentControllerError(): ProviderErrorInput {
  return {
    code: "attachment_unavailable",
    message: "Attachment bytes are not available to the provider request.",
    retryable: true,
    fatal: false,
    statusCode: 503,
  };
}

function classifyAttachmentAgentControllerError(error: unknown): ProviderErrorInput {
  const code = (error as Partial<ServiceError>).code;
  if (code === status.INVALID_ARGUMENT) {
    return providerRequestInvalidError();
  }
  if (code === status.UNAVAILABLE || code === status.DEADLINE_EXCEEDED) {
    return attachmentAgentControllerError();
  }
  return {
    code: "provider_stream_error",
    message: "Attachment resolution failed.",
    retryable: false,
    fatal: true,
    statusCode: 500,
  };
}

function providerRequestInvalidError(): ProviderErrorInput {
  return {
    code: "provider_request_invalid",
    message: "File attachment request is invalid.",
    retryable: false,
    fatal: true,
    statusCode: 400,
  };
}
