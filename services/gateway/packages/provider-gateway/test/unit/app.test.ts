import { NormalizedProviderEventType as FragmentType } from "@tetral/gateway-lowering/src/normalized-stream.js";
import type { NormalizedProviderEvent } from "@tetral/gateway-lowering/src/normalized-stream.js";
import { describe, expect, test } from "bun:test";
import { credentials, Metadata, status } from "@grpc/grpc-js";
import {
  ProviderFinishReason,
  ProviderGatewayServiceClient,
  ProviderStreamEventType,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { createProviderGatewayApp } from "../../src/app.js";
import { GrpcStatusError } from "../../src/errors.js";
import { signedRuntimeBindingToken, validProviderRequest, writtenLogs } from "./fixtures.js";
import type { ProviderGatewayConfig } from "../../src/config.js";
import type { ProviderStreamEvent } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { generatedRoleKeys, testRoleKeys } from "../../../protocol/test/unit/role-keys.js";

const RuntimeId = "runtime-gateway-app";
const BindingTokenKey = "gateway-runtime-binding-token-test-key-32";

describe("ProviderGatewayApp lifecycle", () => {
  test("graceful shutdown flips readiness before draining in-flight gRPC streams", async () => {
    let releaseStream = (): void => undefined;
    let shutdownPromise: Promise<void> | undefined;
    let previewCloseStarted = false;
    let releasePreviewClose = (): void => undefined;
    const previewCloseGate = new Promise<void>(resolve => { releasePreviewClose = resolve; });
    const logs: unknown[] = [];
    const request = validAnthropicProviderRequest();
    const app = createProviderGatewayApp({
      config: validConfig(),
      logger: writtenLogs(logs),
      previewPublisher: {
        start: () => undefined,
        createProducer: () => ({ offer: () => undefined, close: () => undefined }),
        metrics: { render: () => "" },
        close: async () => { previewCloseStarted = true; await previewCloseGate; },
      },
      providerStreamer: {
        stream: async function* () {
          yield {type:FragmentType.ReasoningStart,reasoning:{id:"thinking",text:"",metadataJson:"{}"}};
          await new Promise<void>((resolve) => {
            releaseStream = resolve;
          });
          yield {type:FragmentType.ReasoningEnd,reasoning:{id:"thinking",text:"",metadataJson:"{}"}};
          yield finishEvent();
        },
      },
    });
    const started = await app.start();
    expect(logs).toContainEqual(expect.objectContaining({
      event: "workload.started",
      "event.kind": "started",
      operation: "workload.lifecycle",
      component: "workload",
      "listener.transport": "tcp",
      "readiness.state": "ready",
    }));
    const client = new ProviderGatewayServiceClient(`127.0.0.1:${started.grpcPort}`, credentials.createInsecure());
    try {
      expect(await jsonProbe(started.httpUrl, "/healthz")).toEqual({ status: 200, body: { ok: true } });
      expect(await jsonProbe(started.httpUrl, "/readyz")).toEqual({ status: 200, body: { ready: true } });
      const metrics = await textProbe(started.httpUrl, "/metrics");
      expect(metrics.status).toBe(200);
      expect(metrics.body).toContain("providergateway_ready 1");
      expect(metrics.body).toContain("providergateway_turns_in_progress");

      const call = client.streamProviderRequest(request, metadata());
      const eventsPromise = collectEvents(call);
      await onceData(call);

      shutdownPromise = app.shutdown();
      await waitUntil(() => !app.ready().ready);
      await waitUntil(() => previewCloseStarted);
      let shutdownJoined = false;
      void shutdownPromise.then(() => { shutdownJoined = true; });
      const rejectedRequest = {
        ...request,
        requestId: "req_not_ready",
        modelRequestId: "mreq_not_ready",
      };
      await expectGrpcCode(collectEvents(app.service.streamProviderRequest(rejectedRequest, metadata())), status.UNAVAILABLE);

      releaseStream();
      const events = await eventsPromise;
      expect(shutdownJoined).toBe(false);
      releasePreviewClose();
      await shutdownPromise;

      expect(events.map((event) => event.type)).toEqual([
        ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_THINKING_STARTED,
        ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_REASONING_COMPLETE,
        ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH,
      ]);
      expect(logs).toContainEqual(expect.objectContaining({
        event: "provider_request_streamed",
        "request.outcome": "ok",
        "model_request.id": request.modelRequestId,
      }));
      expect(logs.filter((record) =>
        typeof record === "object"
        && record !== null
        && "event" in record
        && record.event === "provider_request_streamed"
        && "model_request.id" in record
        && record["model_request.id"] === request.modelRequestId
      )).toHaveLength(1);
      expect(logs.filter((record) =>
        typeof record === "object"
        && record !== null
        && "event" in record
        && record.event === "provider_request_streamed_failed"
      )).toEqual([
        expect.objectContaining({
          "request.outcome": "failed",
          "error.class": "grpc_status",
          "error.code": "unavailable",
          "error.message": "gateway service not ready",
        }),
      ]);
      expect(logs).not.toContainEqual(expect.objectContaining({
        "model_request.id": rejectedRequest.modelRequestId,
      }));
    } finally {
      releaseStream();
      releasePreviewClose();
      await shutdownPromise?.catch(() => undefined);
      client.close();
      await app.shutdown();
    }
  });

  test("a stream reaches the provider only under the runtime's role token signed by the configured key and its runtime id", async () => {
    let streamed = 0;
    const app = createProviderGatewayApp({
      config: validConfig(),
      logger: writtenLogs([]),
      previewPublisher: {
        start: () => undefined,
        createProducer: () => ({ offer: () => undefined, close: () => undefined }),
        metrics: { render: () => "" },
        close: async () => undefined,
      },
      providerStreamer: {
        stream: async function* () {
          streamed += 1;
          yield finishEvent();
        },
      },
    });
    const started = await app.start();
    const client = new ProviderGatewayServiceClient(`127.0.0.1:${started.grpcPort}`, credentials.createInsecure());
    const code = async (sent: Metadata): Promise<number> => {
      try {
        await collectEvents(client.streamProviderRequest(validAnthropicProviderRequest(), sent));
        return status.OK;
      } catch (error) {
        return (error as { code: number }).code;
      }
    };
    try {
      const rows = [
        ["no token", new Metadata()],
        ["a runtime token signed by another key", metadata(generatedRoleKeys().token("runtime"))],
        ["another role", metadata(testRoleKeys.token("agent-controller"))],
        ["no runtime id", metadata(testRoleKeys.token("runtime"), null)],
        ["the runtime", metadata()],
      ] as const;
      const got: [string, number][] = [];
      for (const [name, sent] of rows) got.push([name, await code(sent)]);
      expect([got, streamed]).toEqual([[
        ["no token", status.UNAUTHENTICATED],
        ["a runtime token signed by another key", status.UNAUTHENTICATED],
        ["another role", status.PERMISSION_DENIED],
        ["no runtime id", status.UNAUTHENTICATED],
        ["the runtime", status.OK],
      ], 1]);
    } finally {
      client.close();
      await app.shutdown();
    }
  });

  test("started log sink failure does not replace successful listener startup", async () => {
    const app = createProviderGatewayApp({
      config: validConfig(),
      logger: {
        info: () => { throw new Error("sink unavailable"); },
        error: () => undefined,
      },
    });

    const started = await app.start();
    try {
      expect(started.grpcPort).toBeGreaterThan(0);
      expect(app.ready()).toEqual({ ready: true });
    } finally {
      await app.shutdown();
    }
  });
});

function validConfig(): ProviderGatewayConfig {
  return {
    deploymentEnvironment: "test",
    diagnostics: { level: "info", maxRecordBytes: 16384, summaryIntervalMs: 30000, burst: 1, traceSampleRatio: 1, dbSlowQueryMs: 250 },
    serviceVersion: "test",
    grpcBindAddress: "127.0.0.1:0",
    httpBindAddress: "127.0.0.1:0",
    roleToken: testRoleKeys.token("provider-gateway"),
    rolePublicKey: testRoleKeys.publicKey,
    runtimeBindingTokenHMACKey: BindingTokenKey,
    databaseUrl: "postgres://gateway-readonly.example/tetral",
    drainTimeoutMs: 30000,cancelJoinTimeoutMs:5000,
    databasePool: {
      max: 10,
      idleTimeout: 30,
      maxLifetime: 1_800,
      connectionTimeout: 30,
      statementTimeoutMs: 30_000,
    },
    vaultKeyHex: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    agentControllerGrpcAddress: "agent-controller.internal.example:9090",
    maxConcurrentTurns: 8,
  };
}

function validAnthropicProviderRequest() {
  const request = validProviderRequest({
    model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" },
    attachments: [],
  });
  return {
    ...request,
    runtimeBindingToken: signedRuntimeBindingToken(request, RuntimeId, BindingTokenKey),
  };
}

function metadata(token = testRoleKeys.token("runtime"), runtimeId: string | null = RuntimeId): Metadata {
  const value = new Metadata();
  value.set("authorization", `bearer ${token}`);
  if (runtimeId !== null) value.set("tetral-runtime-id", runtimeId);
  return value;
}

function finishEvent(): NormalizedProviderEvent {
  return {
    type: FragmentType.Finish,
    finish: {
      reason: ProviderFinishReason.PROVIDER_FINISH_REASON_STOP,
      usage: {
        inputTotalTokens: 1,
        inputUncachedTokens: 1,
        outputTotalTokens: 1,
        totalTokens: 2,
        providerUsageJson: "{}",
      },
      metadataJson: "{}",
    },
  };
}

async function collectEvents(events: AsyncIterable<ProviderStreamEvent>): Promise<readonly ProviderStreamEvent[]> {
  const out: ProviderStreamEvent[] = [];
  for await (const event of events) {
    out.push(event);
  }
  return out;
}

async function expectGrpcCode(promise: Promise<unknown>, code: status): Promise<void> {
  try {
    await promise;
    throw new Error(`expected ${code}`);
  } catch (error) {
    expect(error).toBeInstanceOf(GrpcStatusError);
    expect((error as GrpcStatusError).code).toBe(code);
  }
}

async function jsonProbe(base: URL, path: string): Promise<{ readonly status: number; readonly body: unknown }> {
  const response = await fetch(new URL(path, base));
  return { status: response.status, body: await response.json() };
}

async function textProbe(base: URL, path: string): Promise<{ readonly status: number; readonly body: string }> {
  const response = await fetch(new URL(path, base));
  return { status: response.status, body: await response.text() };
}

async function onceData(call: NodeJS.EventEmitter): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const cleanup = (): void => {
      call.off("data", onData);
      call.off("error", onError);
    };
    const onData = (): void => {
      cleanup();
      resolve();
    };
    const onError = (error: unknown): void => {
      cleanup();
      reject(error);
    };
    call.once("data", onData);
    call.once("error", onError);
  });
}

async function waitUntil(predicate: () => boolean): Promise<void> {
  const started = Date.now();
  while (!predicate()) {
    if (Date.now() - started > 1_000) {
      throw new Error("condition did not become true");
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}
