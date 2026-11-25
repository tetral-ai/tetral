import type {CallOptions} from "@grpc/grpc-js";
import { describe, expect, test } from "bun:test";
import { Metadata, status } from "@grpc/grpc-js";
import { ProviderAttachmentRejectionReason } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import {
  BridgeAPIAttachmentResolver,
  BridgeAttachmentGrpcMessageBytes,
  bridgeAttachmentGrpcChannelOptions,
} from "../../src/attachments.js";
import { GatewayGrpcKeepaliveTimeMs, GatewayGrpcKeepaliveTimeoutMs } from "../../src/bounds.js";
import { validProviderAttachment, validProviderRequest } from "./fixtures.js";
import type {
  ResolveTransientAttachmentRequest,
  ResolveTransientAttachmentResponse,
} from "@tetral/gateway-protocol/src/gen-bridge/tetral/bridge/v1/bridge.js";
import type { ServiceError } from "@grpc/grpc-js";

describe("BridgeAPIAttachmentResolver", () => {
  test("configures the Bridge channel for the 10 MiB attachment rail", () => {
    expect(bridgeAttachmentGrpcChannelOptions()).toEqual({
      "grpc.max_receive_message_length": BridgeAttachmentGrpcMessageBytes,
      "grpc.max_send_message_length": BridgeAttachmentGrpcMessageBytes,
      "grpc.keepalive_time_ms": GatewayGrpcKeepaliveTimeMs,
      "grpc.keepalive_timeout_ms": GatewayGrpcKeepaliveTimeoutMs,
      "grpc.keepalive_permit_without_calls": 0,
    });
    expect(BridgeAttachmentGrpcMessageBytes).toBeGreaterThan(10 * 1024 * 1024);
  });
  test("resolves refs through Bridge with scoped binding identity", async () => {
    const client = new RecordingBridgeAttachmentClient((request) =>
      resolvedTransientAttachment(request, {
        mime: "image/png",
        filename: "image.png",
        sourcePath: "/tmp/image.png",
        data: new Uint8Array([1, 2, 3]),
      })
    );
    const resolver = new BridgeAPIAttachmentResolver({
      address: "bridge.test:9090",
      tokenPath: "/var/run/bridge/token",
      client,
      metadataFactory: async ({ tokenPath }) => {
        expect(tokenPath).toBe("/var/run/bridge/token");
        const metadata = new Metadata();
        metadata.set("authorization", "bearer gateway-token");
        return metadata;
      },
    });

    const result = await resolver.resolve({
      request: validProviderRequest({ attachments: [validProviderAttachment()] }),
      runtimePodUid: "pod_uid_runtime",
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
          targetPodUid: "pod_uid_runtime",
        },
      },
    });
  });

  test("a failed call to Bridge is handed on as the failure's cause", async () => {
    const unavailable = (text: string) => Object.assign(new Error(text), { code: status.UNAVAILABLE }) as ServiceError;
    const rows = [
      { name: "the metadata source", attachment: validProviderAttachment(), client: new RecordingBridgeAttachmentClient(() => { throw new Error("unexpected transient resolution"); }), metadataFactory: async (): Promise<Metadata> => { throw new Error("service account token unavailable"); }, cause: "service account token unavailable" },
      { name: "the transient attachment call", attachment: validProviderAttachment(), client: new RecordingBridgeAttachmentClient(() => { throw unavailable("transient attachment blob read failed"); }), cause: "transient attachment blob read failed" },
    ];
    for (const row of rows) {
      const resolver = new BridgeAPIAttachmentResolver({ address: "bridge.test:9090", tokenPath: "/var/run/bridge/token", client: row.client, metadataFactory: row.metadataFactory ?? (async () => new Metadata()) });
      const result = await resolver.resolve({ request: validProviderRequest({ attachments: [row.attachment] }), runtimePodUid: "pod_uid_runtime" });
      expect(result, row.name).toMatchObject({ ok: false, error: { code: "attachment_unavailable" }, cause: expect.objectContaining({ message: row.cause }) });
    }
  });

  test("classifies mismatched transient metadata as an invalid provider request", async () => {
    const client = new RecordingBridgeAttachmentClient((request) =>
      resolvedTransientAttachment(request, {
        mime: "application/pdf",
        filename: "wrong.pdf",
        sourcePath: "/tmp/image.png",
        data: new Uint8Array([1]),
      })
    );
    const resolver = new BridgeAPIAttachmentResolver({
      address: "bridge.test:9090",
      tokenPath: "/var/run/bridge/token",
      client,
      metadataFactory: async () => new Metadata(),
    });

    const result = await resolver.resolve({
      request: validProviderRequest({ attachments: [validProviderAttachment()] }),
      runtimePodUid: "pod_uid_runtime",
    });

    expect(result).toMatchObject({
      ok: false,
      error: { code: "provider_request_invalid", retryable: false, fatal: true },
    });
  });

  test("classifies temporary Bridge failures as retryable attachment errors", async () => {
    const client = {
      resolveTransientAttachment(
        _request: ResolveTransientAttachmentRequest,
        _metadata: Metadata,
        _options: CallOptions,
        callback: (error: ServiceError | null, response: ResolveTransientAttachmentResponse) => void,
      ): unknown {
        callback(Object.assign(new Error("bridge unavailable"), { code: status.UNAVAILABLE }) as ServiceError, {} as ResolveTransientAttachmentResponse);
        return {};
      },
    };
    const resolver = new BridgeAPIAttachmentResolver({
      address: "bridge.test:9090",
      tokenPath: "/var/run/bridge/token",
      client,
      metadataFactory: async () => new Metadata(),
    });

    const result = await resolver.resolve({
      request: validProviderRequest({ attachments: [validProviderAttachment()] }),
      runtimePodUid: "pod_uid_runtime",
    });

    expect(result).toMatchObject({
      ok: false,
      error: { code: "attachment_unavailable", retryable: true, fatal: false, statusCode: 503 },
    });
  });

  test("drops expired or consumed transient refs without terminalizing the provider request", async () => {
    const client = new RecordingBridgeAttachmentClient(() => ({
      resolved: undefined,
      unavailable: {},
    }));
    const resolver = new BridgeAPIAttachmentResolver({
      address: "bridge.test:9090",
      tokenPath: "/var/run/bridge/token",
      client,
      metadataFactory: async () => new Metadata(),
    });

    const result = await resolver.resolve({
      request: validProviderRequest({ attachments: [validProviderAttachment()] }),
      runtimePodUid: "pod_uid_runtime",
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

class RecordingBridgeAttachmentClient {
  readonly requests: ResolveTransientAttachmentRequest[] = [];

  constructor(private readonly response: (request: ResolveTransientAttachmentRequest) => ResolveTransientAttachmentResponse) {}

  resolveTransientAttachment(
    request: ResolveTransientAttachmentRequest,
    _metadata: Metadata,
    _options: CallOptions,
    callback: (error: ServiceError | null, response: ResolveTransientAttachmentResponse) => void,
  ): unknown {
    this.requests.push(request);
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
