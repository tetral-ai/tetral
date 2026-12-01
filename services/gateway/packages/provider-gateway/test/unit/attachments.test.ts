import type {CallOptions} from "@grpc/grpc-js";
import { describe, expect, test } from "bun:test";
import { Metadata, status } from "@grpc/grpc-js";
import { ProviderAttachmentRejectionReason } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import {
  AgentControllerAttachmentResolver,
  AgentControllerAttachmentGrpcMessageBytes,
  agentControllerAttachmentGrpcChannelOptions,
} from "../../src/attachments.js";
import { GatewayGrpcKeepaliveTimeMs, GatewayGrpcKeepaliveTimeoutMs } from "../../src/bounds.js";
import { validProviderAttachment, validProviderRequest } from "./fixtures.js";
import type {
  ResolveTransientAttachmentRequest,
  ResolveTransientAttachmentResponse,
} from "@tetral/gateway-protocol/src/gen-agent-controller/tetral/agent_controller/v1/agent_controller.js";
import type { ServiceError } from "@grpc/grpc-js";

describe("AgentControllerAttachmentResolver", () => {
  test("configures the Agent Controller channel for the 10 MiB attachment rail", () => {
    expect(agentControllerAttachmentGrpcChannelOptions()).toEqual({
      "grpc.max_receive_message_length": AgentControllerAttachmentGrpcMessageBytes,
      "grpc.max_send_message_length": AgentControllerAttachmentGrpcMessageBytes,
      "grpc.keepalive_time_ms": GatewayGrpcKeepaliveTimeMs,
      "grpc.keepalive_timeout_ms": GatewayGrpcKeepaliveTimeoutMs,
      "grpc.keepalive_permit_without_calls": 0,
    });
    expect(AgentControllerAttachmentGrpcMessageBytes).toBeGreaterThan(10 * 1024 * 1024);
  });
  test("resolves refs through Agent Controller with scoped binding identity", async () => {
    const client = new RecordingAgentControllerAttachmentClient((request) =>
      resolvedTransientAttachment(request, {
        mime: "image/png",
        filename: "image.png",
        sourcePath: "/tmp/image.png",
        data: new Uint8Array([1, 2, 3]),
      })
    );
    const resolver = new AgentControllerAttachmentResolver({
      address: "agent-controller.test:9090",
      roleToken: "role-token",
      client,
    });

    const result = await resolver.resolve({
      request: validProviderRequest({ attachments: [validProviderAttachment()] }),
      runtimeId: "runtime-1",
    });

    expect(result).toEqual({
      ok: true,
      attachments: [{
        transient: {
          attachmentRef: "att_1",
          sourcePath: "/tmp/image.png",
          pageRange: "",
          detail: "auto",
        },
        mime: "image/png",
        filename: "image.png",
        data: new Uint8Array([1, 2, 3]),
      }],
      rejections: [],
    });
    expect(client.authorizations).toEqual([["bearer role-token"]]);
    expect(client.requests[0]).toMatchObject({
      attachmentRef: "att_1",
      scope: {
        workspaceId: "wksp_1",
        sessionId: "sesn_1",
        sessionThreadId: "thrd_1",
        binding: {
          bindingId: "bind_1",
          bindingGeneration: 42,
          runtimeProcessId: "process-test",
          targetRuntimeId: "runtime-1",
        },
      },
    });
  });

  test("a failed call to Agent Controller is handed on as the failure's cause", async () => {
    const unavailable = (text: string) => Object.assign(new Error(text), { code: status.UNAVAILABLE }) as ServiceError;
    const rows = [
      { name: "the transient attachment call", attachment: validProviderAttachment(), client: new RecordingAgentControllerAttachmentClient(() => { throw unavailable("transient attachment blob read failed"); }), cause: "transient attachment blob read failed" },
    ];
    for (const row of rows) {
      const resolver = new AgentControllerAttachmentResolver({ address: "agent-controller.test:9090", roleToken: "role-token", client: row.client });
      const result = await resolver.resolve({ request: validProviderRequest({ attachments: [row.attachment] }), runtimeId: "runtime-1" });
      expect(result, row.name).toMatchObject({ ok: false, error: { code: "attachment_unavailable" }, cause: expect.objectContaining({ message: row.cause }) });
    }
  });

  test("classifies mismatched transient metadata as an invalid provider request", async () => {
    const client = new RecordingAgentControllerAttachmentClient((request) =>
      resolvedTransientAttachment(request, {
        mime: "application/pdf",
        filename: "wrong.pdf",
        sourcePath: "/tmp/image.png",
        data: new Uint8Array([1]),
      })
    );
    const resolver = new AgentControllerAttachmentResolver({
      address: "agent-controller.test:9090",
      roleToken: "role-token",
      client,
    });

    const result = await resolver.resolve({
      request: validProviderRequest({ attachments: [validProviderAttachment()] }),
      runtimeId: "runtime-1",
    });

    expect(result).toMatchObject({
      ok: false,
      error: { code: "provider_request_invalid", retryable: false, fatal: true },
    });
  });

  test("classifies temporary Agent Controller failures as retryable attachment errors", async () => {
    const client = {
      resolveTransientAttachment(
        _request: ResolveTransientAttachmentRequest,
        _metadata: Metadata,
        _options: CallOptions,
        callback: (error: ServiceError | null, response: ResolveTransientAttachmentResponse) => void,
      ): unknown {
        callback(Object.assign(new Error("agent controller unavailable"), { code: status.UNAVAILABLE }) as ServiceError, {} as ResolveTransientAttachmentResponse);
        return {};
      },
    };
    const resolver = new AgentControllerAttachmentResolver({
      address: "agent-controller.test:9090",
      roleToken: "role-token",
      client,
    });

    const result = await resolver.resolve({
      request: validProviderRequest({ attachments: [validProviderAttachment()] }),
      runtimeId: "runtime-1",
    });

    expect(result).toMatchObject({
      ok: false,
      error: { code: "attachment_unavailable", retryable: true, fatal: false, statusCode: 503 },
    });
  });

  test("drops expired or consumed transient refs without terminalizing the provider request", async () => {
    const client = new RecordingAgentControllerAttachmentClient(() => ({
      resolved: undefined,
      unavailable: {},
    }));
    const resolver = new AgentControllerAttachmentResolver({
      address: "agent-controller.test:9090",
      roleToken: "role-token",
      client,
    });

    const result = await resolver.resolve({
      request: validProviderRequest({ attachments: [validProviderAttachment()] }),
      runtimeId: "runtime-1",
    });

    expect(result).toEqual({
      ok: true,
      attachments: [],
      rejections: [{
        transientAttachmentRef: validProviderAttachment().transient?.attachmentRef,
        reason: ProviderAttachmentRejectionReason.PROVIDER_ATTACHMENT_REJECTION_REASON_DELETED,
      }],
    });
  });
});

class RecordingAgentControllerAttachmentClient {
  readonly requests: ResolveTransientAttachmentRequest[] = [];
  readonly authorizations: unknown[][] = [];

  constructor(private readonly response: (request: ResolveTransientAttachmentRequest) => ResolveTransientAttachmentResponse) {}

  resolveTransientAttachment(
    request: ResolveTransientAttachmentRequest,
    metadata: Metadata,
    _options: CallOptions,
    callback: (error: ServiceError | null, response: ResolveTransientAttachmentResponse) => void,
  ): unknown {
    this.requests.push(request);
    this.authorizations.push(metadata.get("authorization"));
    callback(null, this.response(request));
    return {};
  }
}

function resolvedTransientAttachment(
  request: ResolveTransientAttachmentRequest,
  input: {
    readonly mime: string;
    readonly filename: string;
    readonly sourcePath: string;
    readonly data: Uint8Array;
  },
): ResolveTransientAttachmentResponse {
  return {
    resolved: {
      attachmentRef: request.attachmentRef,
      mime: input.mime,
      filename: input.filename,
      sourcePath: input.sourcePath,
      pageRange: "",
      detail: "auto",
      data: input.data,
    },
    unavailable: undefined,
  };
}
