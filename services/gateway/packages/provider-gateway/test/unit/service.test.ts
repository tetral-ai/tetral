import { NormalizedProviderEventType as FragmentType } from "@tetral/gateway-lowering/src/normalized-stream.js";
import type { NormalizedProviderEvent, NormalizedTextEventType, NormalizedReasoningEventType, NormalizedToolInputEventType } from "@tetral/gateway-lowering/src/normalized-stream.js";
import { describe, expect, test } from "bun:test";
import { createHmac } from "node:crypto";
import { EventEmitter } from "node:events";
import { readFile } from "node:fs/promises";
import { Metadata, status } from "@grpc/grpc-js";
import {
  ProviderContextRole,
  ProviderFinishReason,
  ProviderRequestKind,
  ProviderStreamEventType,
  SystemCacheHint,
  SystemSegmentKind,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { createRuntimeBindingTokenVerifier } from "@tetral/gateway-protocol/src/binding-token.js";
import { GrpcStatusError } from "../../src/errors.js";
import { ProviderCredentialResolver } from "../../src/providers/credentials.js";
import { ProviderClientRegistry } from "../../src/providers/clients.js";
import { encryptAES256GCM } from "../../src/providers/crypto.js";
import { classifyProviderFailure, PlatformKeyPool, ProviderKeyFailureError } from "../../src/providers/pool.js";
import { ProviderRequestLoweringError, ProviderStreamTimeoutError } from "@tetral/gateway-lowering/src/errors.js";
import { ProviderGatewayServiceShell } from "../../src/service.js";
import { writeProviderStreamEvents } from "../../src/grpc-server.js";
import { unusedProviderFetch, validProviderRequest, writtenLogs } from "./fixtures.js";
import type { FetchFunction } from "@ai-sdk/provider-utils";
import { ExpiredDocumentNote, ExpiredImageNote } from "../../src/media.js";
import type { MediaFetchInput, RequestMediaSource } from "../../src/media.js";
import { createJsonLogger, providerGatewayDeclarations } from "../../src/logger.js";
import { recordingTelemetry } from "@tetral/ts-observability/test-support/recording-telemetry";
import type { GatewayLogger } from "../../src/logger.js";
import type { GatewayAuthenticator, ProviderRequestStreamer } from "../../src/service.js";
import type { RuntimeBindingRequestIdentity, RuntimeBindingTokenVerifier } from "@tetral/gateway-protocol/src/binding-token.js";
import type { ProviderContextItem, ProviderRequest, ProviderStreamEvent } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { GatewayCredentialStore, PlatformCredentialPool } from "../../src/providers/credentials.js";
import type { PreviewRequestProducer } from "../../src/providers/preview-publisher.js";
import type { EncryptedPlatformProviderKeyRow, PlatformHostedProviderId, PlatformKeySelectionOptions, ProviderFailureClassification } from "../../src/providers/pool.js";

const RuntimeId = "runtime_gateway_service";
const BindingTokenKey = "gateway-runtime-binding-token-test-key-32";
const CredentialMasterKeyHex = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const approvalReviewerOutputSchemaJson = await readFile(
  new URL("../../../../../agent-runtime/assets/approval-reviewer-output-schema.json", import.meta.url),
  "utf8",
);
const answerSchemaOfAReview = '{"type":"object","additionalProperties":false,"required":["outcome"],"properties":{"outcome":{"enum":["allow","deny"]},"risk_level":{"enum":["low","medium","high","critical"]},"user_authorization":{"enum":["unknown","low","medium","high"]},"rationale":{"type":"string"}}}';
const answersOfTheProviders = {
  "/responses": await readFile(new URL("../golden/fixtures/openai-gpt-5.5-responses-live-2026-07-06.sse", import.meta.url), "utf8"),
  "/messages": await readFile(new URL("../golden/fixtures/anthropic-claude-opus-4-8-live-2026-07-03.sse", import.meta.url), "utf8"),
};

describe("ProviderGatewayServiceShell", () => {
  test("preview factory follows validation and binding admission and never gates complete frames", async () => {
    let opens = 0, closes = 0, offers = 0, providerCalls = 0;
    const factory = () => { opens++; return { offer: () => { offers++; throw new Error("preview sink failed"); }, close: () => { closes++; } }; };
    const request = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    for (const [malformed, binding] of [[{ ...request, outputContractVersion: 0 }, true], [request, false]] as const) {
      const denied = createService(new RecordingAuthenticator(), true, { verify: () => binding }, { previewProducerFactory: factory });
      await expectGrpcCode(collectEvents(denied.streamProviderRequest(malformed, metadata())), binding ? status.INVALID_ARGUMENT : status.PERMISSION_DENIED);
    }
    expect(opens).toBe(0);
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      previewProducerFactory: factory,
      credentialResolver: sessionCredentialResolver(),
      providerStreamer: { stream: async function* () {
        providerCalls++; expect(opens).toBe(1);
        yield textEvent(FragmentType.TextStart, "");
        yield textEvent(FragmentType.TextDelta, "exact reply");
        yield textEvent(FragmentType.TextEnd, "");
        yield finishEvent();
      } },
    });
    const events = await collectEvents(service.streamProviderRequest(request, metadata()));
    expect(events.map(event => event.type)).toEqual([ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_TEXT_COMPLETE, ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH]);
    expect(events[0]?.textComplete?.text).toBe("exact reply");
    expect(providerCalls).toBe(1); expect(offers).toBe(1); expect(closes).toBe(1);
  });
  test("shutdown rejects an unjoined authentication worker and keeps its completion owned", async () => {
    const lines: string[] = [];
    const logger = createJsonLogger({ write: line => lines.push(line) });
    let release!: () => void;
    const held = new Promise<void>(resolve=>{release=resolve;});
    const auth = new RecordingAuthenticator();
    const service=createService({authenticate:async (...args)=>{await held;return auth.authenticate(...args);}},true,undefined,{logger});
    const worker=collectEvents(service.streamProviderRequest({...validProviderRequest(),requestId:""},metadata()));
    const outcome=worker.catch(error=>error);
    await Promise.resolve();
    let completed=false;
    let joinExpired!: () => void;
    const expired=new Promise<void>(resolve=>{joinExpired=resolve;});
    const shutdown=service.shutdown(new Date(Date.now()+30),undefined,()=>joinExpired());
    const observed=shutdown.then(()=>{completed=true;},error=>{completed=true;return error;});
    await expired;await new Promise(resolve=>setImmediate(resolve));expect(completed).toBe(false);
    release();expect(await observed).toBeInstanceOf(Error);
    expect(service.metricsText()).toContain('operation="shutdown_drain",outcome="timeout"} 1');
    expect(service.metricsText()).toContain('operation="shutdown_cancel_join",outcome="timeout"} 1');
    const phases = lines.map(line => JSON.parse(line)).filter(record => record.event === "workload.shutdown.phase_completed");
    expect(phases.map(record => record.operation)).toEqual(["shutdown_drain", "shutdown_cancel_join"]);
    for (const record of phases) {
      expect(record["service.instance.id"]).toBeString();
      expect(record["metric.observation.count"]).toBe(1);
      expect(record["duration.seconds"]).toBeGreaterThan(0);
      expect(service.metricsText()).toContain(`tetral_long_operation_duration_seconds_sum{service="provider-gateway",operation="${record.operation}",outcome="timeout"} ${record["duration.seconds"]}`);
    }
    logger.close();
    expect(await outcome).toMatchObject({code:status.UNAVAILABLE});
    await service.shutdown(new Date(Date.now()+30));
  });
  test("closes a stream held by flow control only after the cancellation join window and joins its worker", async () => {
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      providerStreamer: {
        stream: async function* () {
          yield textEvent(FragmentType.TextStart, "");
          yield textEvent(FragmentType.TextDelta, "visible");
          yield textEvent(FragmentType.TextEnd, "");
          await never();
        },
      },
    });
    const stream = new ProviderStreamFixture(false);
    const written = writeProviderStreamEvents(stream, service.streamProviderRequest(signedProviderRequest(), metadata()));
    await stream.waitForWrites(1);
    const closedAt: number[] = [];
    const started = Date.now();
    const outcome = await service
      .shutdown(new Date(started + 150), new Date(started + 50), () => {
        closedAt.push(Date.now());
        stream.cancel();
      })
      .then(() => undefined, (error: unknown) => error);

    expect(outcome).toBeInstanceOf(Error);
    expect((outcome as Error).message).toBe("Provider workers did not join before shutdown deadline");
    expect(closedAt).toHaveLength(1);
    expect(closedAt[0]! - started).toBeGreaterThanOrEqual(145);
    expect(Date.now() - started).toBeLessThan(150 + 1000);
    await written;
    expect(stream.writes).toHaveLength(1);
    expect(service.metricsText()).toContain("providergateway_turns_in_progress 0");
  });

  test("a cooperative worker aborted at the drain cutoff writes its terminal error without forced stream closure", async () => {
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      providerStreamer: {
        stream: async function* () {
          yield textEvent(FragmentType.TextStart, "");
          yield textEvent(FragmentType.TextDelta, "visible");
          yield textEvent(FragmentType.TextEnd, "");
          await never();
        },
      },
    });
    const stream = new ProviderStreamFixture(true);
    const written = writeProviderStreamEvents(stream, service.streamProviderRequest(signedProviderRequest(), metadata()));
    await stream.waitForWrites(1);
    let closes = 0;
    const started = Date.now();
    await service.shutdown(new Date(started + 1000), new Date(started + 50), () => {
      closes++;
    });
    await written;

    expect(closes).toBe(0);
    expect(stream.writes.at(-1)?.type).toBe(ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_PROVIDER_ERROR);
    expect(service.metricsText()).toContain("providergateway_turns_in_progress 0");
  });

  test("a throwing shutdown diagnostic sink does not change the joined phase result", async () => {
    const service = createService(new RecordingAuthenticator(),true,undefined,{logger:{ info: () => { throw new Error("sink"); }, error: () => undefined }});
    await service.shutdown(new Date(Date.now()+1000));
    expect(service.metricsText()).toContain('operation="shutdown_drain",outcome="ok"} 1');
  });
  test("authorizes before request validation or provider-unavailable response construction", async () => {
    const authenticator = new RecordingAuthenticator({ ok: false, code: "Unauthenticated", message: "unauthenticated" });
    const service = createService(authenticator);

    await expectGrpcCode(collectEvents(service.streamProviderRequest({ ...validProviderRequest(), requestId: "" }, metadata())), status.UNAUTHENTICATED);

    expect(authenticator.calls).toEqual(["/tetral.provider_gateway.v1.ProviderGatewayService/StreamProviderRequest"]);
  });

  test("ordinary validation denial remains Info with the safe failure tuple", async () => {
    const lines: string[] = []; const logger = createJsonLogger({write: (line) => lines.push(line)});
    const service = createService(new RecordingAuthenticator(),true,{verify: () => true},{logger});
    try {
      await expectGrpcCode(collectEvents(service.streamProviderRequest({...validProviderRequest(),requestId: ""},metadata())),status.INVALID_ARGUMENT);
      expect(JSON.parse(lines[0]!)).toMatchObject({level: "INFO",event: "provider_request_streamed","request.outcome": "failed","error.class": "request_validation","error.message": "invalid internal request"});
    } finally { logger.close(); }
  });
  test("rejects invalid request-kind output-schema combinations before credential resolution", async () => {
    const pool = new RecordingPlatformCredentialPool(["pfk_reviewer"]);
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      credentialResolver: platformCredentialResolver(pool),
    });
    const malformedRequests = [
      validProviderRequest({
        requestKind: ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER,
        model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" },
        outputSchemaJson: undefined,
      }),
      validProviderRequest({ outputSchemaJson: approvalReviewerOutputSchemaJson }),
      validProviderRequest({
        requestKind: ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER,
        model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" },
        outputSchemaJson: "not-json",
      }),
    ];

    for (const request of malformedRequests) {
      await expectGrpcCode(collectEvents(service.streamProviderRequest(request, metadata())), status.INVALID_ARGUMENT);
    }
    expect(pool.selectCalls).toBe(0);
  });

  test("a reviewer thread's request leaves the Gateway with the effort that it names or, when its model does not list that effort, with the model's default, and another thread's request that names one never leaves", async () => {
    const providers = scriptedProviders();
    const logs: unknown[] = [];
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      logger: writtenLogs(logs),
      credentialResolver: platformCredentialResolver(new RecordingPlatformCredentialPool(["pfk_reviewer"])),
      providerStreamer: new ProviderClientRegistry({ fetch: providers.fetch }),
    });
    const review = ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER;
    const summaryOfAReview = ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER_COMPACTION;
    const main = ProviderRequestKind.PROVIDER_REQUEST_KIND_AGENT_PROVIDER_REQUEST;
    const summary = ProviderRequestKind.PROVIDER_REQUEST_KIND_COMPACTION_SUMMARY;
    const asks = (requestKind: ProviderRequestKind, providerId: string, modelId: string, variant: string) => validProviderRequest({
      requestKind,
      model: { providerId, modelId, variant },
      outputSchemaJson: requestKind === review ? answerSchemaOfAReview : undefined,
    });
    const leavesWith = async (request: ProviderRequest) => {
      const before = providers.sent.length;
      const events = await collectEvents(service.streamProviderRequest(request, metadata()));
      expect(events.filter((event) => event.providerError !== undefined)).toEqual([]);
      expect(events.at(-1)?.type).toBe(ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH);
      expect(providers.sent).toHaveLength(before + 1);
      return providers.sent[before]!.effort;
    };

    expect(await leavesWith(asks(review, "anthropic", "claude-opus-5-5", "low"))).toBe("low");
    expect(await leavesWith(asks(review, "anthropic", "claude-opus-5-5", "none"))).toBe("medium");
    expect(await leavesWith(asks(review, "openai", "gpt-6-luna", "low"))).toBe("low");
    expect(await leavesWith(asks(review, "openai", "gpt-6-luna", "max"))).toBe("medium");
    expect(await leavesWith(asks(summaryOfAReview, "openai", "gpt-6-luna", "low"))).toBe("low");
    expect(await leavesWith(asks(summaryOfAReview, "openai", "gpt-6-luna", "max"))).toBe("medium");
    expect(await leavesWith(asks(summaryOfAReview, "anthropic", "claude-opus-5-5", "high"))).toBe("high");
    expect(await leavesWith(asks(summaryOfAReview, "anthropic", "claude-opus-5-5", "none"))).toBe("medium");
    expect(await leavesWith(asks(main, "openai", "gpt-6-luna", ""))).toBe("medium");
    expect(await leavesWith(asks(main, "anthropic", "claude-opus-5-5", ""))).toBe("medium");

    const left = providers.sent.length;
    logs.length = 0;
    const refused = [
      asks(main, "openai", "gpt-6-luna", "low"),
      asks(summary, "openai", "gpt-6-luna", "low"),
      asks(main, "anthropic", "claude-opus-5-5", "low"),
      asks(review, "openai", "gpt-6-luna", "e".repeat(129)),
      asks(summaryOfAReview, "openai", "gpt-6-luna", "e".repeat(129)),
    ];
    for (const request of refused) {
      await expectGrpcCode(collectEvents(service.streamProviderRequest(request, metadata())), status.INVALID_ARGUMENT);
    }
    expect(providers.sent).toHaveLength(left);
    expect(logs.map((record) => (record as Record<string, unknown>)["error.code"])).toEqual(refused.map(() => "unsupported_model_variant"));
    await expectGrpcCode(collectEvents(service.streamProviderRequest({ ...asks(summaryOfAReview, "openai", "gpt-6-luna", "low"), outputSchemaJson: answerSchemaOfAReview }, metadata())), status.INVALID_ARGUMENT);
    expect(providers.sent).toHaveLength(left);
    expect((logs.at(-1) as Record<string, unknown>)["error.code"]).toBe("invalid_output_schema");
  });

  test("a review's instructions of the largest policy with the guide to its material leave the Gateway whole and once in the request to OpenAI and in the request to Anthropic", async () => {
    const guide = await readFile(new URL("../../../../../agent-runtime/assets/approval-reviewer-material.md", import.meta.url), "utf8");
    const instructions = `${"p".repeat(65_536)}\n\n${guide}`;
    const bodies: string[] = [];
    const fetch: FetchFunction = Object.assign(
      async (input: Parameters<FetchFunction>[0], init?: Parameters<FetchFunction>[1]): Promise<Response> => {
        const request = new Request(input, init);
        const route = (["/responses", "/messages"] as const).find((path) => new URL(request.url).pathname.endsWith(path));
        if (route === undefined) {
          throw new Error(`no provider is scripted at ${new URL(request.url).pathname}`);
        }
        bodies.push(await request.text());
        return new Response(answersOfTheProviders[route], { headers: { "content-type": "text/event-stream" } });
      },
      { preconnect: () => {} },
    );
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      credentialResolver: platformCredentialResolver(new RecordingPlatformCredentialPool(["pfk_reviewer"])),
      providerStreamer: new ProviderClientRegistry({ fetch }),
    });
    const review = (providerId: string, modelId: string) => validProviderRequest({
      requestKind: ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER,
      model: { providerId, modelId, variant: "low" },
      outputSchemaJson: answerSchemaOfAReview,
      system: [{ kind: SystemSegmentKind.SYSTEM_SEGMENT_KIND_APPROVAL_REVIEWER_POLICY, text: instructions, cacheHint: SystemCacheHint.SYSTEM_CACHE_HINT_STABLE }],
    });

    const ends: string[] = [];
    for (const request of [review("openai", "gpt-6-luna"), review("anthropic", "claude-opus-5-5")]) {
      ends.push(await collectEvents(service.streamProviderRequest(request, metadata())).then(() => "answered", (error) => String(error)));
    }

    const written = JSON.stringify(instructions).slice(1, -1);
    expect({
      ends,
      left: bodies.map((body) => ({ whole: body.split(written).length - 1, longer: body.includes("p".repeat(65_537)) })),
    }).toEqual({
      ends: ["answered", "answered"],
      left: [{ whole: 1, longer: false }, { whole: 1, longer: false }],
    });
    expect(guide.length).toBeGreaterThan(1_000);
  });

  test("a reviewer's provider that rejects the request in its own words gives the Runtime the Gateway's words for it and none of its own", async () => {
    const words = "the reviewer's provider says this of the request in its own words";
    const fetch: FetchFunction = Object.assign(
      async (): Promise<Response> => new Response(
        JSON.stringify({ error: { message: words, type: "invalid_request_error", param: words, code: null } }),
        { status: 400, headers: { "content-type": "application/json" } },
      ),
      { preconnect: () => {} },
    );
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      credentialResolver: platformCredentialResolver(new RecordingPlatformCredentialPool(["pfk_reviewer"])),
      providerStreamer: new ProviderClientRegistry({ fetch }),
    });
    const review = validProviderRequest({
      requestKind: ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER,
      model: { providerId: "openai", modelId: "gpt-6-luna", variant: "low" },
      outputSchemaJson: answerSchemaOfAReview,
    });

    const given = await collectEvents(service.streamProviderRequest(review, metadata())).then(
      (events) => ({ events }),
      (error) => ({ refused: String(error) }),
    );

    expect({
      holdsTheWordsOfTheProvider: JSON.stringify(given).includes(words),
      errors: "events" in given ? given.events.map((event) => event.providerError?.error && {
        code: event.providerError.error.code,
        message: event.providerError.error.message,
        retryable: event.providerError.error.retryable,
        statusCode: event.providerError.error.statusCode,
      }) : given,
    }).toEqual({
      holdsTheWordsOfTheProvider: false,
      errors: [{ code: "provider_request_invalid", message: "Provider rejected the request shape.", retryable: false, statusCode: 400 }],
    });
  });

  test("the answer schema of a review leaves for OpenAI as a strict schema that requires each of its four fields and for Anthropic as the review carries it", async () => {
    expect(approvalReviewerOutputSchemaJson).toBe(`${answerSchemaOfAReview}\n`);
    const providers = scriptedProviders();
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      credentialResolver: platformCredentialResolver(new RecordingPlatformCredentialPool(["pfk_reviewer"])),
      providerStreamer: new ProviderClientRegistry({ fetch: providers.fetch }),
    });
    const review = (providerId: string, modelId: string, outputSchemaJson: string) => validProviderRequest({
      requestKind: ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER,
      model: { providerId, modelId, variant: "low" },
      outputSchemaJson,
    });
    const fields = {
      outcome: ["allow", "deny"],
      risk_level: ["low", "medium", "high", "critical"],
      user_authorization: ["unknown", "low", "medium", "high"],
    };

    await collectEvents(service.streamProviderRequest(review("openai", "gpt-6-luna", answerSchemaOfAReview), metadata()));
    await collectEvents(service.streamProviderRequest(review("anthropic", "claude-opus-5-5", answerSchemaOfAReview), metadata()));
    await collectEvents(service.streamProviderRequest(review("openai", "gpt-6-luna", JSON.stringify({
      type: "object",
      properties: { verdict: { type: "object", properties: { outcome: { enum: ["allow", "deny"] }, notes: { type: "array", items: { type: "object", properties: { text: { type: "string" } } } } } } },
    })), metadata()));

    expect(providers.sent.map((request) => request.answerFormat)).toEqual([
      {
        type: "json_schema",
        strict: true,
        name: "response",
        schema: {
          type: "object",
          additionalProperties: false,
          required: ["outcome", "risk_level", "user_authorization", "rationale"],
          properties: {
            outcome: { type: "string", enum: fields.outcome },
            risk_level: { type: "string", enum: fields.risk_level },
            user_authorization: { type: "string", enum: fields.user_authorization },
            rationale: { type: "string" },
          },
        },
      },
      {
        type: "json_schema",
        schema: {
          type: "object",
          additionalProperties: false,
          required: ["outcome"],
          properties: {
            outcome: { enum: fields.outcome },
            risk_level: { enum: fields.risk_level },
            user_authorization: { enum: fields.user_authorization },
            rationale: { type: "string" },
          },
        },
      },
      {
        type: "json_schema",
        strict: true,
        name: "response",
        schema: {
          type: "object",
          additionalProperties: false,
          required: ["verdict"],
          properties: {
            verdict: {
              type: "object",
              additionalProperties: false,
              required: ["outcome", "notes"],
              properties: {
                outcome: { type: "string", enum: fields.outcome },
                notes: { type: "array", items: { type: "object", additionalProperties: false, required: ["text"], properties: { text: { type: "string" } } } },
              },
            },
          },
        },
      },
    ]);
  });

  test("invalid requests log each independently bounded identity and validation class", async () => {
    const hostileIdentity = `https://example.invalid/${"x".repeat(300)}`;
    const infoLogs: unknown[] = [];
    const errorLogs: unknown[] = [];
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      logger: writtenLogs(infoLogs, errorLogs),
    });

    await expectGrpcCode(collectEvents(service.streamProviderRequest(
      validProviderRequest({ workspaceId: hostileIdentity }),
      metadata(),
    )), status.INVALID_ARGUMENT);

    expect(errorLogs).toEqual([]);
    expect(JSON.stringify(infoLogs)).not.toContain(hostileIdentity);
    expect(infoLogs).toEqual([
      expect.objectContaining({
        event: "provider_request_streamed",
        "request.outcome": "failed",
        "error.class": "request_validation",
        "error.code": "invalid_identifier",
        "error.message": "invalid internal request",
        "validation.member": "workspace_id",
        "session.id": "sesn_1",
        "thread.id": "thrd_1",
        "request.id": "req_1",
        "model_request.id": "mreq_1",
      }),
    ]);
    expect(infoLogs[0]).not.toHaveProperty("workspace.id");
  });

  test("valid ProviderRequest streams catalog-gated provider-unavailable terminal event", async () => {
    const request = validProviderRequest({
      runtimeBindingToken: signedRuntimeBindingToken(validProviderRequest(), RuntimeId),
    });
    const service = createService(
      new RecordingAuthenticator(),
      true,
      createRuntimeBindingTokenVerifier({
        hmacKey: BindingTokenKey,
        now: () => new Date("2026-01-01T00:00:00Z"),
      }),
    );

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(events).toHaveLength(1);
    expect(events[0]).toMatchObject({
      type: ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_PROVIDER_ERROR,
      providerError: {
        error: {
          code: "provider_unavailable",
          retryable: false,
          fatal: true,
        },
      },
    });
  });

  test("rejects malformed provider stream events before emitting them downstream", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({
      ...base,
      runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
    });
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      providerStreamer: {
        stream: async function* () {
          yield textEvent(FragmentType.TextStart, "not-a-delta");
        },
      },
    });

    await expectGrpcCode(collectEvents(service.streamProviderRequest(request, metadata())), status.INTERNAL);
  });

  test("provider failure logs reject URL-shaped lower-layer error codes", async () => {
    const hostileCode = `https://provider.invalid/${"x".repeat(300)}`;
    const logs: unknown[] = [];
    const request = validProviderRequest({
      model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" },
    });
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      logger: writtenLogs(logs),
      credentialResolver: sessionCredentialResolver(),
      providerStreamer: {
        stream: async function* () {
          throw new ProviderRequestLoweringError({
            code: hostileCode,
            message: "Provider request could not be lowered.",
            retryable: false,
            fatal: true,
          });
        },
      },
    });

    await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(JSON.stringify(logs)).not.toContain(hostileCode);
    expect(logs).toEqual([
      expect.objectContaining({
        event: "provider_request_streamed_failed",
        "request.outcome": "failed",
        "error.class": "provider_error",
        "error.code": "provider_error",
        "error.message": "Provider request could not be lowered.",
      }),
    ]);
  });

  test("logs local capability rejection as configuration failure", async () => {
    const logs: unknown[] = [];
    let providerFactoryCalls = 0;
    let platformFailureRecords = 0;
    const providerStreamer = new ProviderClientRegistry({
      fetch: unusedProviderFetch,
      openAIProviderFactory: () => {
        providerFactoryCalls += 1;
        return { responses: (modelId) => ({ provider: "openai", modelId }) };
      },
    });
    const request = validProviderRequest({
      requestKind: ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER,
      model: { providerId: "openai", modelId: "gpt-6.2-astra", variant: "" },
      outputSchemaJson: approvalReviewerOutputSchemaJson,
    });
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      logger: writtenLogs(logs),
      credentialResolver: platformOpenAICredentialResolver(() => {
        platformFailureRecords += 1;
      }),
      providerStreamer,
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(events).toEqual([
      expect.objectContaining({
        type: ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_PROVIDER_ERROR,
        providerError: expect.objectContaining({
          error: expect.objectContaining({ code: "provider_configuration_invalid", retryable: false, fatal: true }),
        }),
      }),
    ]);
    expect(logs).toEqual([
      expect.objectContaining({
        event: "provider_request_streamed_failed",
        "request.outcome": "failed",
        "error.class": "provider_configuration",
        "error.code": "provider_configuration_invalid",
        "error.message": "The selected provider model does not support the required structured output.",
        "provider.id": "openai",
        "model.id": "gpt-6.2-astra",
        "request.id": request.requestId,
      }),
    ]);
    expect(providerFactoryCalls).toBe(0);
    expect(platformFailureRecords).toBe(0);
    expect(JSON.stringify(logs)).not.toContain("additionalProperties");
    expect(JSON.stringify(logs)).not.toContain("sk-platform-openai");
  });

  test("stream logs emit shared safe fields", async () => {
    const logs: unknown[] = [];
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({
      ...base,
      runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
    });
    const service = createService(
      new RecordingAuthenticator(),
      true,
      createRuntimeBindingTokenVerifier({
        hmacKey: BindingTokenKey,
        now: () => new Date("2026-01-01T00:00:00Z"),
      }),
      {
        logger: writtenLogs(logs),
      },
    );

    await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(logs).toEqual([
      expect.objectContaining({
        event: "provider_request_streamed_failed",
        "event.kind": "provider_request_streamed_failed",
        operation: "StreamProviderRequest",
        component: "gateway",
        "request.outcome": "failed",
        "error.class": "provider_error",
        "error.code": "provider_unavailable",
        "error.message": "Provider Gateway streamer is not configured.",
        "request.id": request.requestId,
        "model_request.id": request.modelRequestId,
        "duration.ms": expect.any(Number),
      }),
    ]);
  });

  test("compaction carries the session credential while approval review carries the platform credential", async () => {
    const openAIFixture = await readFile(
      new URL("../golden/fixtures/openai-gpt-5.5-responses-live-2026-07-06.sse", import.meta.url),
      "utf8",
    );
    const anthropicFixture = await readFile(
      new URL("../golden/fixtures/anthropic-claude-opus-4-8-live-2026-07-03.sse", import.meta.url),
      "utf8",
    );
    const observedCredentialHeaders: Array<{ readonly name: string; readonly value: string }> = [];
    const providerStreamer = new ProviderClientRegistry({
      fetch: Object.assign(async (input: RequestInfo | URL, init?: RequestInit) => {
        const request = new Request(input, init);
        const anthropic = request.url.startsWith("https://api.anthropic.com/");
        const name = anthropic ? "x-api-key" : "authorization";
        observedCredentialHeaders.push({ name, value: request.headers.get(name) ?? "" });
        return new Response(anthropic ? anthropicFixture : openAIFixture, {
          status: 200,
          headers: { "content-type": "text/event-stream" },
        });
      }, { preconnect: () => undefined }),
    });
    const pool = new RecordingPlatformCredentialPool(["pfk_wire_only"]);
    const resolverWithSession = await productionCredentialResolver(pool, true);
    const resolverWithoutSession = await productionCredentialResolver(pool, false);
    const compactionService = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      credentialResolver: resolverWithSession,
      providerStreamer,
    });
    const platformCompactionService = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      credentialResolver: resolverWithoutSession,
      providerStreamer,
    });
    const reviewerService = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      credentialResolver: resolverWithSession,
      providerStreamer,
    });
    const compactionBase = validProviderRequest({
      requestKind: ProviderRequestKind.PROVIDER_REQUEST_KIND_COMPACTION_SUMMARY,
      model: { providerId: "openai", modelId: "gpt-6.2-astra", variant: "" },
      tools: [],
    });
    const reviewerBase = validProviderRequest({
      requestKind: ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER,
      model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" },
      outputSchemaJson: approvalReviewerOutputSchemaJson,
    });

    const sessionCompactionEvents = await collectEvents(compactionService.streamProviderRequest({
      ...compactionBase,
      runtimeBindingToken: signedRuntimeBindingToken(compactionBase, RuntimeId),
    }, metadata()));
    const platformCompactionEvents = await collectEvents(platformCompactionService.streamProviderRequest({
      ...compactionBase,
      requestId: "req_compaction_platform",
      modelRequestId: "mreq_compaction_platform",
      runtimeBindingToken: signedRuntimeBindingToken(compactionBase, RuntimeId),
    }, metadata()));
    const reviewerEvents = await collectEvents(reviewerService.streamProviderRequest({
      ...reviewerBase,
      runtimeBindingToken: signedRuntimeBindingToken(reviewerBase, RuntimeId),
    }, metadata()));

    expect([
      sessionCompactionEvents.at(-1)?.type,
      platformCompactionEvents.at(-1)?.type,
      reviewerEvents.at(-1)?.type,
    ]).toEqual([
      ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH,
      ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH,
      ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH,
    ]);
    expect(observedCredentialHeaders).toEqual([
      { name: "authorization", value: "Bearer sk-session-openai" },
      { name: "authorization", value: "Bearer sk-pfk_wire_only" },
      { name: "x-api-key", value: "sk-pfk_wire_only" },
    ]);
  });

  test("a ninth concurrent turn is refused without queueing and its refusals form one episode", async () => {
    let now = 0;
    const recording = recordingTelemetry({ serviceName: "provider-gateway", declarations: providerGatewayDeclarations, monotonicClock: () => now });
    const logs: unknown[] = [];
    let held = 0;
    let allHeld!: () => void;
    const heldAll = new Promise<void>((resolve) => { allHeld = resolve; });
    let release!: () => void;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    try {
      const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
        maxConcurrentTurns: 8,
        logger: writtenLogs(logs),
        providerStreamer: {
          stream: async function* () {
            if (++held === 8) allHeld();
            await gate;
            yield providerError("provider_unavailable", false);
          },
        },
      });
      const request = signedProviderRequest();
      const turn = (n: number) => collectEvents(service.streamProviderRequest({ ...request, requestId: `req_${n}`, modelRequestId: `mreq_${n}` }, metadata()));
      const pressure = () => recording.records().filter((record) => String(record.event).startsWith("pressure."));
      const admitted = Array.from({ length: 8 }, (_, n) => turn(n));
      await heldAll;

      const refused = await turn(8);
      expect(refused).toHaveLength(1);
      expect(refused[0]?.providerError?.error).toMatchObject({ code: "provider_unavailable", retryable: true, fatal: false });
      expect(service.metricsText()).toContain("providergateway_turns_limit 8\n");
      expect(service.metricsText()).toContain("providergateway_turns_in_progress 8\n");
      expect(service.metricsText()).toContain('providergateway_turns_rejected_total{cause="capacity"} 1\n');
      expect(service.metricsText()).toContain('tetral_long_operation_duration_seconds_count{service="provider-gateway",operation="StreamProviderRequest",outcome="rejected"} 1');
      expect(pressure()).toEqual([
        expect.objectContaining({ level: "WARN", event: "pressure.rejecting_started", "pressure.point": "providergateway_turns", "pressure.cause": "capacity" }),
      ]);
      expect(logs.filter((record) => (record as { readonly "model_request.id"?: unknown })["model_request.id"] === "mreq_8")).toEqual([
        expect.objectContaining({ event: "provider_request_streamed", "request.outcome": "failed", "error.class": "provider_error", "error.code": "provider_unavailable", "error.message": "Gateway provider capacity is exhausted." }),
      ]);

      release();
      await Promise.all(admitted);
      expect(service.metricsText()).toContain("providergateway_turns_in_progress 0\n");
      expect(service.metricsText()).toContain('tetral_long_operation_duration_seconds_count{service="provider-gateway",operation="StreamProviderRequest",outcome="error"} 8');
      now = 59_000;
      await turn(9);
      expect(pressure()).toEqual([expect.objectContaining({ event: "pressure.rejecting_started" })]);
      now = 60_000;
      await turn(10);
      expect(pressure()).toEqual([
        expect.objectContaining({ event: "pressure.rejecting_started" }),
        expect.objectContaining({ level: "WARN", event: "pressure.rejecting_ended", "pressure.point": "providergateway_turns", "pressure.cause": "capacity", "pressure.rejected": 1 }),
      ]);
    } finally {
      release();
      recording.restore();
    }
  });

  test("first normalized event timeout produces a retryable terminal provider-error", async () => {
    const logs: unknown[] = [];
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    let aborted = false;
    let release!: () => void;
    const request = validProviderRequest({
      ...base,
      runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
      limits: { maxOutputTokens: 1024, timeoutMs: 1_000 },
    });
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      logger: writtenLogs(logs),
      providerStreamTimeouts: { firstByteTimeoutMs: 5, interChunkTimeoutMs: 500 },
      providerStreamer: {
        stream: async function* (input) {
          input.abortSignal?.addEventListener("abort", () => {
            aborted = true;
            release();
          }, { once: true });
          await new Promise<void>((resolve) => {
            release = resolve;
          });
        },
      },
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(events).toHaveLength(1);
    expect(events[0]?.providerError?.error).toMatchObject({
      code: "provider_timeout",
      message: "Provider did not start streaming before the timeout.",
      retryable: true,
      fatal: false,
      statusCode: 504,
    });
    expect(aborted).toBe(true);
    expect(logs.filter((record) => (record as { readonly event?: unknown }).event === "gateway_provider_timeout")).toEqual([
      expect.objectContaining({
        "timeout.kind": "first_event",
        "timeout.elapsed_ms": expect.any(Number),
        "error.class": "provider_timeout",
        "error.code": "provider_timeout",
        "error.message": "the provider stream passed its first_event deadline",
      }),
    ]);
  });

  test("inter-chunk timeout produces a retryable terminal provider-error after prior progress", async () => {
    const logs: unknown[] = [];
    const written = writtenLogs([], logs);
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    let aborted = false;
    let release!: () => void;
    const request = validProviderRequest({
      ...base,
      runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
      limits: { maxOutputTokens: 1024, timeoutMs: 1_000 },
    });
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      logger: {
        info: () => undefined,
        error: (record) => {
          written.error(record);
          throw new Error("logging sink unavailable");
        },
      },
      providerStreamTimeouts: { firstByteTimeoutMs: 500, interChunkTimeoutMs: 5 },
      providerStreamer: {
        stream: async function* (input) {
          yield textEvent(FragmentType.TextStart, "");
          input.abortSignal?.addEventListener("abort", () => {
            aborted = true;
            release();
          }, { once: true });
          await new Promise<void>((resolve) => {
            release = resolve;
          });
        },
      },
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(events).toHaveLength(1);
    expect(events[0]?.providerError?.error).toMatchObject({
      code: "provider_timeout",
      message: "Provider stream stalled before the next chunk.",
      retryable: true,
      fatal: false,
      statusCode: 504,
    });
    expect(aborted).toBe(true);
    expect(logs).toEqual([
      expect.objectContaining({
        event: "gateway_provider_timeout",
        "timeout.kind": "inter_event",
        "timeout.elapsed_ms": expect.any(Number),
        "timeout.inter_event_gap_ms": expect.any(Number),
        "stream.last_event.kind": "text_start",
        "error.message": "the provider stream passed its inter_event deadline",
      }),
      expect.objectContaining({ event: "provider_request_streamed_failed", "error.message": "Provider stream stalled before the next chunk." }),
    ]);
  });

  test("transport heartbeats cannot keep a provider stream alive without semantic progress", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    let release!: () => void;
    const request = validProviderRequest({
      ...base,
      runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
      limits: { maxOutputTokens: 1024, timeoutMs: 1_000 },
    });
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      providerStreamTimeouts: {
        firstByteTimeoutMs: 500,
        interChunkTimeoutMs: 20,
        semanticProgressTimeoutMs: 50,
      },
      providerStreamer: {
        stream: async function* (input) {
          yield textEvent(
            FragmentType.TextStart,
            "",
          );
          yield textEvent(
            FragmentType.TextDelta,
            "visible",
          );
          for (let index = 0; index < 20; index += 1) {
            input.onTransportActivity?.();
            await new Promise((resolve) => setTimeout(resolve, 5));
          }
          await new Promise<void>((resolve) => {
            release = resolve;
            input.abortSignal?.addEventListener("abort", release, { once: true });
          });
        },
      },
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(events.at(-1)?.providerError?.error).toMatchObject({
      code: "provider_stream_error",
      retryable: true,
      fatal: false,
    });
    expect(events.filter((event) => event.providerError === undefined)).toHaveLength(0);
  });

  test("semantic watchdog before the first normalized event stays on the stream-timeout path", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({
      ...base,
      runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
      limits: { maxOutputTokens: 1024, timeoutMs: 1_000 },
    });
    const pool = new RecordingPlatformCredentialPool(["pfk_semantic_timeout", "pfk_unused"]);
    let attempts = 0;
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      credentialResolver: platformCredentialResolver(pool),
      providerStreamTimeouts: {
        firstByteTimeoutMs: 500,
        interChunkTimeoutMs: 20,
        semanticProgressTimeoutMs: 40,
      },
      providerStreamer: {
        stream: async function* (input) {
          attempts += 1;
          for (let index = 0; index < 20; index += 1) {
            input.onTransportActivity?.();
            await new Promise((resolve) => setTimeout(resolve, 5));
          }
          if (false) {
            yield finishEvent();
          }
        },
      },
    });

    const startedAt = Date.now();
    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(Date.now() - startedAt).toBeGreaterThanOrEqual(30);
    expect(events.at(-1)?.providerError?.error).toMatchObject({
      code: "provider_stream_error",
      retryable: true,
    });
    expect(attempts).toBe(1);
    expect(pool.recordedFailures).toEqual([]);
  });

  test("text, reasoning, and Tool Call progress each reset the semantic watchdog", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({
      ...base,
      runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
      limits: { maxOutputTokens: 1024, timeoutMs: 1_000 },
    });
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      providerStreamTimeouts: {
        firstByteTimeoutMs: 500,
        interChunkTimeoutMs: 500,
        semanticProgressTimeoutMs: 50,
      },
      providerStreamer: {
        stream: async function* () {
          yield textEvent(FragmentType.TextStart, "");
          yield textEvent(FragmentType.TextDelta, "visible");
          yield textEvent(FragmentType.TextEnd, "");
          await new Promise((resolve) => setTimeout(resolve, 30));
          yield reasoningEvent(FragmentType.ReasoningStart, "");
          yield reasoningEvent(FragmentType.ReasoningDelta, "thinking");
          yield reasoningEvent(FragmentType.ReasoningEnd, "");
          await new Promise((resolve) => setTimeout(resolve, 30));
          yield toolInputEvent(FragmentType.ToolInputStart, "Read", "", "call_1");
          yield toolInputEvent(FragmentType.ToolInputEnd, "Read", "", "call_1");
          yield toolCallEvent("call_1", "Read", "{}");
          await new Promise((resolve) => setTimeout(resolve, 30));
          yield finishEvent();
        },
      },
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(events.map((event) => event.type)).toEqual([      ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_TEXT_COMPLETE,
      ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_THINKING_STARTED,
      ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_REASONING_COMPLETE,
      ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_TOOL_CALL_COMPLETE,
      ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH,
    ]);
  });

  test("abort mid-body errors the provider stream instead of hanging", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({
      ...base,
      runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
      limits: { maxOutputTokens: 1024, timeoutMs: 1_000 },
    });
    const abortController = new AbortController();
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      providerStreamTimeouts: { firstByteTimeoutMs: 500, interChunkTimeoutMs: 500 },
      providerStreamer: {
        stream: async function* () {
          yield reasoningEvent(FragmentType.ReasoningStart, "");
          await never();
        },
      },
    });
    const iterator = service.streamProviderRequest(request, metadata(), { abortSignal: abortController.signal })[Symbol.asyncIterator]();

    const first = await iterator.next();
    abortController.abort();
    const second = await iterator.next();
    const third = await iterator.next();

    expect(first.value?.type).toBe(ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_THINKING_STARTED);
    expect(second.value?.providerError?.error).toMatchObject({
      code: "provider_cancelled",
      retryable: false,
      fatal: false,
      statusCode: 499,
    });
    expect(third.done).toBe(true);
    await iterator.return?.();
  });

  test("consumer cancellation closes the provider stream and records one failed outcome", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({
      ...base,
      runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
    });
    const logs: unknown[] = [];
    let providerClosed = false;
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      logger: writtenLogs(logs),
      providerStreamer: {
        stream: async function* () {
          try {
            yield reasoningEvent(FragmentType.ReasoningStart, "");
            await never();
          } finally {
            providerClosed = true;
          }
        },
      },
    });
    const iterator = service.streamProviderRequest(request, metadata())[Symbol.asyncIterator]();

    expect((await iterator.next()).value?.type).toBe(ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_THINKING_STARTED);
    await iterator.return?.();

    expect(providerClosed).toBe(true);
    expect(logs).toEqual([
      expect.objectContaining({
        event: "provider_request_streamed_failed",
        "request.outcome": "failed",
        "error.class": "runtime_error",
        "error.code": "stream_incomplete",
        "error.message": "the stream ended before its terminal event",
      }),
    ]);
  });

  test("T-POOL-9 switches platform keys only before the first downstream event and caps attempts at three", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({
      ...base,
      runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
    });
    const attempts: string[] = [];
    const pool = new RecordingPlatformCredentialPool(["pfk_1", "pfk_2", "pfk_3", "pfk_4"]);
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      credentialResolver: platformCredentialResolver(pool),
      providerStreamer: {
        stream: async function* (input) {
          attempts.push(input.credential?.source === "platform" ? input.credential.platformKey.keyId : "missing");
          throw new ProviderKeyFailureError(retryableProviderFailure());
        },
      },
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(attempts).toEqual(["pfk_1", "pfk_2", "pfk_3"]);
    expect(pool.recordedFailures.map((failure) => failure.keyId)).toEqual(["pfk_1", "pfk_2", "pfk_3"]);
    expect(events).toHaveLength(1);
    expect(events[0]?.providerError?.error).toMatchObject({
      code: "provider_stream_error",
      retryable: true,
      fatal: false,
    });
  });

  test("T-POOL-2 completes one downstream sequence with the second key after a pre-byte 429", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({
      ...base,
      runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
    });
    const attempts: string[] = [];
    const pool = new RecordingPlatformCredentialPool(["pfk_rate_limited", "pfk_success"]);
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      credentialResolver: platformCredentialResolver(pool),
      providerStreamer: {
        stream: async function* (input) {
          const keyID = input.credential?.source === "platform" ? input.credential.platformKey.keyId : "missing";
          attempts.push(keyID);
          if (keyID === "pfk_rate_limited") {
            throw new ProviderKeyFailureError(retryableProviderFailure());
          }
          yield textEvent(FragmentType.TextStart, "");
          yield textEvent(FragmentType.TextEnd, "");
          yield finishEvent();
        },
      },
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(attempts).toEqual(["pfk_rate_limited", "pfk_success"]);
    expect(pool.recordedFailures.map((failure) => failure.keyId)).toEqual(["pfk_rate_limited"]);
    expect(events.map((event) => event.type)).toEqual([      ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH,
    ]);
  });

  test("direct pre-byte statusless transport does not switch or mutate platform keys", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({
      ...base,
      runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
    });
    const attempts: string[] = [];
    const logs: unknown[] = [];
    const pool = new RecordingPlatformCredentialPool(["pfk_1", "pfk_2", "pfk_3", "pfk_4"]);
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      logger: writtenLogs(logs),
      credentialResolver: platformCredentialResolver(pool),
      providerStreamer: {
        stream: async function* (input) {
          attempts.push(input.credential?.source === "platform" ? input.credential.platformKey.keyId : "missing");
          throw new TypeError("network down before first byte secret-provider-body");
        },
      },
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(attempts).toEqual(["pfk_1"]);
    expect(pool.recordedFailures).toEqual([]);
    expect(events).toHaveLength(1);
    expect(events[0]?.providerError?.error).toMatchObject({
      code: "provider_stream_error",
      retryable: true,
      fatal: false,
    });
    expect(logs).toEqual([
      expect.objectContaining({
        event: "provider_request_streamed_failed",
        "error.class": "provider_transport_failure",
        "error.code": "provider_stream_error",
        "error.message": "the connection to the model backend failed",
        "provider.id": "anthropic",
        "model.id": "claude-opus-5-5",
        "request.id": request.requestId,
      }),
    ]);
    expect(JSON.stringify(logs)).not.toContain("secret-provider-body");
    expect(JSON.stringify(logs)).not.toContain("sk-pfk_");
  });

  test("a failure that is the Gateway's own is recorded in its own words", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({ ...base, runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId) });
    const unusable = { code: "credential_unavailable", message: "The selected provider credential is not usable.", retryable: false, fatal: true, statusCode: 403 };
    const throwing = (error: unknown): ProviderRequestStreamer => ({ stream: async function* () { throw error; } });
    for (const row of [
      {
        name: "a database error of the credential lookup",
        credentialResolver: { resolve: async () => { throw new Error("connect ECONNREFUSED 10.0.0.7:5432"); }, recordPlatformFailure: () => undefined } as unknown as ProviderCredentialResolver,
        want: "connect ECONNREFUSED 10.0.0.7:5432",
      },
      {
        name: "a credential that cannot be decrypted",
        credentialResolver: { resolve: async () => ({ ok: false, error: unusable, cause: new Error("ciphertext is too short") }), recordPlatformFailure: () => undefined } as unknown as ProviderCredentialResolver,
        want: "The selected provider credential is not usable: ciphertext is too short",
      },
      {
        name: "the Gateway's own deadline",
        credentialResolver: sessionCredentialResolver(),
        providerStreamer: throwing(new ProviderStreamTimeoutError("overall_timeout")),
        want: "Provider request timed out.",
      },
      {
        name: "a refusal with the Gateway's error behind it",
        credentialResolver: sessionCredentialResolver(),
        providerStreamer: throwing(new ProviderRequestLoweringError({ ...unusable, code: "credential_required", message: "OpenAI OAuth credential refresh failed; re-authorization is required." }, { cause: new Error("connection reset by peer") })),
        want: "OpenAI OAuth credential refresh failed; re-authorization is required: connection reset by peer",
      },
    ]) {
      const logs: unknown[] = [];
      const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, { logger: writtenLogs(logs), ...row });
      await collectEvents(service.streamProviderRequest(request, metadata())).catch(() => undefined);
      expect(logs.filter((log) => (log as { event?: string }).event === "provider_request_streamed_failed"), row.name).toEqual([
        expect.objectContaining({ "error.message": row.want }),
      ]);
    }
  });

  test("status-less provider transport uses the existing bounded stream-error path", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({ ...base, runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId) });
    let attempts = 0;
    const logs: unknown[] = [];
    const pool = new RecordingPlatformCredentialPool(["pfk_1"]);
    const providerStreamer = new ProviderClientRegistry({
      fetch: unusedProviderFetch,
      anthropicProviderFactory: () => () => ({}),
      streamModel: () => {
        attempts += 1;
        return {
          fullStream: (async function* () {
            yield { type: "error" as const, error: { opaque: "statusless-private-canary" } };
          })(),
        };
      },
    });
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      logger: writtenLogs(logs),
      credentialResolver: platformCredentialResolver(pool),
      providerStreamer,
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(attempts).toBe(1);
    expect(pool.recordedFailures).toEqual([]);
    expect(events).toHaveLength(1);
    expect(events[0]?.providerError?.error).toMatchObject({
      code: "provider_stream_error",
      retryable: true,
      fatal: false,
    });
    expect(logs).toEqual([expect.objectContaining({
      event: "provider_request_streamed_failed",
      "error.class": "provider_transport_failure",
      "error.code": "provider_stream_error",
      "error.message": "the connection to the model backend failed",
    })]);
    expect(JSON.stringify(logs)).not.toContain("statusless-private-canary");
  });

  test("status-less DeepSeek balance evidence quarantines before progress and fails over once", async () => {
    const base = validProviderRequest({ model: { providerId: "deepseek", modelId: "deepseek-flash", variant: "" } });
    const request = validProviderRequest({ ...base, runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId) });
    const attempts: string[] = [];
    const pool = new RecordingPlatformCredentialPool(["pfk_balance", "pfk_healthy"]);
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      credentialResolver: platformCredentialResolver(pool),
      providerStreamer: {
        stream: async function* (input) {
          const keyID = input.credential?.source === "platform" ? input.credential.platformKey.keyId : "missing";
          attempts.push(keyID);
          if (keyID === "pfk_balance") {
            throw new ProviderKeyFailureError(
              classifyProviderFailure("deepseek", {
                body: { message: "Insufficient Balance" },
                networkError: true,
              }),
              "transport_failure",
            );
          }
          yield finishEvent();
        },
      },
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(attempts).toEqual(["pfk_balance", "pfk_healthy"]);
    expect(pool.recordedFailures).toEqual([
      expect.objectContaining({
        keyId: "pfk_balance",
        classification: expect.objectContaining({
          action: "quarantine",
          semanticSignal: "deepseek_insufficient_balance",
        }),
      }),
    ]);
    expect(events.map((event) => event.type)).toEqual([ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH]);
    expect(JSON.stringify(events)).not.toMatch(/balance|pfk_|sk-/i);
  });

  test("post-progress DeepSeek balance evidence affects only later turns", async () => {
    const base = validProviderRequest({ model: { providerId: "deepseek", modelId: "deepseek-flash", variant: "" } });
    const request = validProviderRequest({ ...base, runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId) });
    const attempts: string[] = [];
    const pool = new RecordingPlatformCredentialPool(["pfk_balance", "pfk_healthy"]);
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      credentialResolver: platformCredentialResolver(pool),
      providerStreamer: {
        stream: async function* (input) {
          const keyID = input.credential?.source === "platform" ? input.credential.platformKey.keyId : "missing";
          attempts.push(keyID);
          if (keyID === "pfk_balance") {
            yield textEvent(FragmentType.TextStart, "");
            throw new ProviderKeyFailureError(
              classifyProviderFailure("deepseek", {
                body: { message: "Insufficient Balance" },
                networkError: true,
              }),
              "transport_failure",
            );
          }
          yield finishEvent();
        },
      },
    });

    const failed = await collectEvents(service.streamProviderRequest(request, metadata()));
    expect(attempts).toEqual(["pfk_balance"]);
    expect(pool.quarantined.has("pfk_balance")).toBe(true);
    expect(failed.map((event) => event.type)).toEqual([      ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_PROVIDER_ERROR,
    ]);
    expect(failed.at(-1)?.providerError?.error).toMatchObject({
      code: "provider_unavailable",
      message: "Provider is unavailable.",
      retryable: false,
    });
    expect(JSON.stringify(failed)).not.toMatch(/balance|pfk_|sk-/i);

    const nextTurn = await collectEvents(service.streamProviderRequest(request, metadata()));
    expect(attempts).toEqual(["pfk_balance", "pfk_healthy"]);
    expect(nextTurn.map((event) => event.type)).toEqual([ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH]);
  });

  test("status-less DeepSeek balance on a session credential never mutates the platform pool", async () => {
    const base = validProviderRequest({ model: { providerId: "deepseek", modelId: "deepseek-flash", variant: "" } });
    const request = validProviderRequest({ ...base, runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId) });
    let attempts = 0;
    const resolver = {
      resolve: async () => ({
        ok: true as const,
        credential: {
          source: "session" as const,
          authType: "provider_api_key" as const,
          providerId: "deepseek" as const,
          supplyMode: "deepseek-api-key" as const,
          vaultId: "vlt_deepseek",
          credentialId: "cred_deepseek",
          accessMode: "api_key" as const,
          apiKey: "session-key-canary",
        },
      }),
      recordPlatformFailure: () => {
        throw new Error("session credential mutated the platform pool");
      },
    } as unknown as ProviderCredentialResolver;
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      credentialResolver: resolver,
      providerStreamer: {
        stream: async function* () {
          attempts += 1;
          throw new ProviderKeyFailureError(
            classifyProviderFailure("deepseek", {
              body: { message: "Insufficient Balance" },
              networkError: true,
            }),
            "transport_failure",
          );
        },
      },
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(attempts).toBe(1);
    expect(events).toHaveLength(1);
    expect(events[0]?.providerError?.error).toMatchObject({
      code: "credential_required",
      message: "The provider rejected the Session's credential.",
      retryable: false,
    });
    expect(JSON.stringify(events)).not.toMatch(/balance|session-key-canary|platform|pool/i);
  });

  test("opaque status-less bodies stay typed transport failures through the provider client", async () => {
    const cyclic: { self?: unknown; canary: string } = { canary: "cyclic-provider-body-canary" };
    cyclic.self = cyclic;
    const bodies: readonly unknown[] = [undefined, null, false, 42, { opaque: "object-provider-body-canary" }, "{malformed-provider-body-canary", cyclic];

    for (const body of bodies) {
      const base = validProviderRequest({ model: { providerId: "deepseek", modelId: "deepseek-flash", variant: "" } });
      const request = validProviderRequest({ ...base, runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId) });
      const pool = new RecordingPlatformCredentialPool(["pfk_opaque"]);
      const providerStreamer = new ProviderClientRegistry({
        fetch: unusedProviderFetch,
        openAICompatibleProviderFactory: () => (modelId) => ({ provider: "deepseek", modelId }),
        streamModel: () => ({
          fullStream: (async function* () {
            yield { type: "error" as const, error: { data: body } };
          })(),
        }),
      });
      const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
        credentialResolver: platformCredentialResolver(pool),
        providerStreamer,
      });

      const events = await collectEvents(service.streamProviderRequest(request, metadata()));

      expect(pool.recordedFailures).toEqual([]);
      expect(events).toHaveLength(1);
      expect(events[0]?.providerError?.error).toMatchObject({
        code: "provider_stream_error",
        retryable: true,
        fatal: false,
      });
      expect(JSON.stringify(events)).not.toMatch(/provider-body-canary|pfk_|sk-/i);
    }
  });

  test("T-POOL-4 quarantines a failed key after progress without switching the current turn", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({
      ...base,
      runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
    });
    const attempts: string[] = [];
    const logs: unknown[] = [];
    let quarantineAlerts = 0;
    const pool = new PlatformKeyPool([
      { keyId: "pfk_1", providerId: "anthropic", key: "sk-pfk_1", weight: 1, priority: 0, cacheScope: "test" },
      { keyId: "pfk_2", providerId: "anthropic", key: "sk-pfk_2", weight: 1, priority: 0, cacheScope: "test" },
    ], {
      random: () => 0,
      onQuarantine: () => {
        quarantineAlerts += 1;
        throw new Error("logger unavailable");
      },
    });
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      logger: writtenLogs(logs),
      credentialResolver: platformCredentialResolver({
        select: async (providerId, options) => pool.select(providerId, options),
        recordFailure: (keyId, classification) => pool.recordFailure(keyId, classification),
      }),
      providerStreamer: {
        stream: async function* (input) {
          const keyID = input.credential?.source === "platform" ? input.credential.platformKey.keyId : "missing";
          attempts.push(keyID);
          if (keyID === "pfk_1") {
            yield textEvent(FragmentType.TextStart, "");
            throw new ProviderKeyFailureError({
              action: "quarantine",
              providerError: {
                code: "provider_key_unavailable",
                message: "private-post-progress-canary",
                retryable: false,
                fatal: true,
                statusCode: 401,
              },
            });
          }
          yield finishEvent();
        },
      },
    });

    const failed = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(attempts).toEqual(["pfk_1"]);
    expect(quarantineAlerts).toBe(1);
    expect(pool.isQuarantined("pfk_1")).toBe(true);
    expect(failed).toHaveLength(1);
    expect(failed[0]?.providerError?.error).toMatchObject({
      code: "provider_unavailable",
      message: "Provider is unavailable.",
      retryable: false,
    });
    expect(JSON.stringify(failed)).not.toContain("private-post-progress-canary");

    const nextTurn = await collectEvents(service.streamProviderRequest(request, metadata()));
    expect(attempts).toEqual(["pfk_1", "pfk_2"]);
    expect(quarantineAlerts).toBe(1);
    expect(nextTurn.map((event) => event.type)).toEqual([
      ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH,
    ]);
  });

  test("midstream platform credential rejection is sanitized and quarantined for later turns", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({ ...base, runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId) });
    const pool = new RecordingPlatformCredentialPool(["pfk_midstream", "pfk_unused"]);
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      credentialResolver: platformCredentialResolver(pool),
      providerStreamer: {
        stream: async function* () {
          yield textEvent(FragmentType.TextStart, "");
          throw new ProviderKeyFailureError({
            action: "quarantine",
            providerError: {
              code: "provider_key_unavailable",
              message: "private-midstream-key-canary",
              retryable: false,
              fatal: true,
              statusCode: 401,
            },
          });
        },
      },
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(pool.recordedFailures).toEqual([
      expect.objectContaining({
        keyId: "pfk_midstream",
        classification: expect.objectContaining({ action: "quarantine" }),
      }),
    ]);
    expect(events.at(-1)?.providerError?.error).toMatchObject({
      code: "provider_unavailable",
      message: "Provider is unavailable.",
      retryable: false,
      fatal: false,
      statusCode: 401,
    });
    expect(JSON.stringify(events)).not.toMatch(/private-midstream-key-canary|platform|pool|credential|billing/i);
  });

  test("discards open provider fragments before post-first-byte provider errors", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({
      ...base,
      runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
    });
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      credentialResolver: platformCredentialResolver(new RecordingPlatformCredentialPool(["pfk_1"])),
      providerStreamer: {
        stream: async function* () {
          yield textEvent(FragmentType.TextStart, "");
          yield reasoningEvent(FragmentType.ReasoningStart, "");
          yield toolInputEvent(FragmentType.ToolInputStart, "lookup", "");
          throw new ProviderKeyFailureError(retryableProviderFailure());
        },
      },
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(events.map((event) => event.type)).toEqual([      ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_THINKING_STARTED,
      ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_PROVIDER_ERROR,
    ]);
    expect(events[1]?.providerError?.error).toMatchObject({
      code: "provider_stream_error",
      retryable: true,
    });
  });

  test("nominal provider termination rejects unresolved fragment lifecycles without synthetic ends", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({
      ...base,
      runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
    });
    const cases = [
      {
        name: "open text at finish",
        events: [textEvent(FragmentType.TextStart, ""), finishEvent()],
        category: "finish",
        counts: { text: 1, reasoning: 0, toolInput: 0 },
      },
      {
        name: "ended tool input without call",
        events: [
          toolInputEvent(FragmentType.ToolInputStart, "lookup", ""),
          toolInputEvent(FragmentType.ToolInputEnd, "lookup", ""),
          finishEvent(),
        ],
        category: "finish",
        counts: { text: 0, reasoning: 0, toolInput: 1 },
      },
    ] as const;

    for (const testCase of cases) {
      const logs: unknown[] = [];
      const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
        logger: writtenLogs(logs),
        providerStreamer: { stream: async function* () { yield* testCase.events; } },
      });

      const events = await collectEvents(service.streamProviderRequest(request, metadata()));
      expect(events.at(-1)?.providerError?.error, testCase.name).toMatchObject({
        code: "provider_stream_error",
        retryable: true,
        fatal: false,
      });
      expect(events.some((event) => event.type === ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH), testCase.name).toBe(false);
      expect(logs).toContainEqual(expect.objectContaining({
        event: "provider_stream_incomplete",
        "stream.terminal_category": testCase.category,
        "stream.open_text_count": testCase.counts.text,
        "stream.open_reasoning_count": testCase.counts.reasoning,
        "stream.open_tool_input_count": testCase.counts.toolInput,
        "error.message": "provider stream ended with an incomplete fragment lifecycle",
      }));
    }
  });

  test("rejects a streamed tool call before its explicit input end", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({
      ...base,
      runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
    });
    const logs: unknown[] = [];
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      logger: writtenLogs(logs),
      providerStreamer: {
        stream: async function* () {
          yield toolInputEvent(FragmentType.ToolInputStart, "lookup", "", "tool_early");
          yield toolCallEvent("tool_early", "lookup", '{"query":"hello"}');
        },
      },
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(events.map((event) => event.type)).toEqual([      ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_PROVIDER_ERROR,
    ]);
    expect(events.at(-1)?.providerError?.error).toMatchObject({
      code: "provider_stream_error",
      retryable: true,
      fatal: false,
    });
    expect(logs).toContainEqual(expect.objectContaining({
      event: "provider_stream_incomplete",
      "stream.terminal_category": "tool_call",
      "stream.open_tool_input_count": 1,
      "error.message": "provider stream ended with an incomplete fragment lifecycle",
    }));
  });

  test("keeps concurrent streamed tool inputs isolated until each matching call consumes it", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({
      ...base,
      runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
    });
    const streamEvents = [
      toolInputEvent(FragmentType.ToolInputStart, "lookup_a", "", "tool_a"),
      toolInputEvent(FragmentType.ToolInputStart, "lookup_b", "", "tool_b"),
      toolInputEvent(FragmentType.ToolInputDelta, "lookup_b", '{"b":1}', "tool_b"),
      toolInputEvent(FragmentType.ToolInputEnd, "lookup_b", "", "tool_b"),
      toolCallEvent("tool_b", "lookup_b", '{"b":1}'),
      toolInputEvent(FragmentType.ToolInputDelta, "lookup_a", '{"a":1}', "tool_a"),
      toolInputEvent(FragmentType.ToolInputEnd, "lookup_a", "", "tool_a"),
      toolCallEvent("tool_a", "lookup_a", '{"a":1}'),
      finishEvent(),
    ];
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      providerStreamer: { stream: async function* () { yield* streamEvents; } },
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(events).toEqual([
      {frameSequence:1,type:17,toolCallComplete:{modelToolCallId:"tool_b",name:"lookup_b",inputJson:'{"b":1}',providerMetadataJson:"{}"}},
      {frameSequence:2,type:17,toolCallComplete:{modelToolCallId:"tool_a",name:"lookup_a",inputJson:'{"a":1}',providerMetadataJson:"{}"}},
      {frameSequence:3,type:11,finish:finishEvent().finish},
    ]);
    expect(events.at(-1)?.type).toBe(ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH);
  });

  test("platform fail-fast classification returns immediately without switching keys", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({
      ...base,
      runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
    });
    const attempts: string[] = [];
    const logs: unknown[] = [];
    const pool = new RecordingPlatformCredentialPool(["pfk_1", "pfk_2"]);
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      logger: writtenLogs(logs),
      credentialResolver: platformCredentialResolver(pool),
      providerStreamer: {
        stream: async function* (input) {
          attempts.push(input.credential?.source === "platform" ? input.credential.platformKey.keyId : "missing");
          throw new ProviderKeyFailureError({
            action: "fail-fast",
            providerError: {
              code: "provider_request_invalid",
              message: "Provider rejected the request shape.",
              retryable: false,
              fatal: true,
              statusCode: 422,
            },
          });
        },
      },
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(attempts).toEqual(["pfk_1"]);
    expect(events).toHaveLength(1);
    expect(events[0]?.providerError?.error).toMatchObject({
      code: "provider_request_invalid",
      retryable: false,
      fatal: true,
      statusCode: 422,
    });
    expect(logs).toEqual([
      expect.objectContaining({
        event: "provider_request_streamed_failed",
        "error.class": "provider_error",
        "error.code": "provider_request_invalid",
        "error.message": "the model backend rejected the request with HTTP 422",
        "provider.status_code": 422,
      }),
    ]);
  });

  test("Anthropic billing quarantines the failed platform key and succeeds once through a healthy key", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({ ...base, runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId) });
    const attempts: string[] = [];
    const logs: unknown[] = [];
    const pool = new RecordingPlatformCredentialPool(["pfk_billing", "pfk_healthy"]);
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      logger: writtenLogs(logs),
      credentialResolver: platformCredentialResolver(pool),
      providerStreamer: {
        stream: async function* (input) {
          const keyID = input.credential?.source === "platform" ? input.credential.platformKey.keyId : "missing";
          attempts.push(keyID);
          if (keyID === "pfk_billing") {
            throw {
              statusCode: 400,
              body: {
                type: "error",
                error: {
                  type: "invalid_request_error",
                  message: "Your credit balance is too low. billing-body-canary",
                },
              },
            };
          }
          yield finishEvent();
        },
      },
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(attempts).toEqual(["pfk_billing", "pfk_healthy"]);
    expect(pool.recordedFailures).toHaveLength(1);
    expect(pool.recordedFailures[0]).toMatchObject({
      keyId: "pfk_billing",
      classification: { action: "quarantine", providerError: { code: "provider_key_unavailable", retryable: false, statusCode: 400 } },
    });
    expect(events.map((event) => event.type)).toEqual([ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH]);
    expect(JSON.stringify(logs)).not.toMatch(/billing-body-canary|credit balance|pfk_billing|sk-pfk/i);
  });

  test("exhausted Anthropic billing fails one turn generically and a later turn uses a restored key", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({ ...base, runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId) });
    const keyIDs = ["pfk_billing"];
    const attempts: string[] = [];
    const logs: unknown[] = [];
    const pool = new RecordingPlatformCredentialPool(keyIDs);
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      logger: writtenLogs(logs),
      credentialResolver: platformCredentialResolver(pool),
      providerStreamer: {
        stream: async function* (input) {
          const keyID = input.credential?.source === "platform" ? input.credential.platformKey.keyId : "missing";
          attempts.push(keyID);
          if (keyID === "pfk_billing") {
            throw {
              statusCode: 400,
              body: { error: { type: "invalid_request_error", message: "Your credit balance is too low. private-billing-canary" } },
            };
          }
          yield finishEvent();
        },
      },
    });

    const failed = await collectEvents(service.streamProviderRequest(request, metadata()));
    expect(attempts).toEqual(["pfk_billing"]);
    expect(failed).toHaveLength(1);
    expect(failed[0]?.providerError?.error).toEqual(expect.objectContaining({
      code: "provider_unavailable",
      message: "Provider is unavailable.",
      retryable: false,
      fatal: false,
      statusCode: 400,
    }));
    expect(JSON.stringify(failed)).not.toMatch(/anthropic|platform|key|balance|billing|credit|private-billing-canary/i);
    expect(logs).toEqual([expect.objectContaining({
      event: "provider_request_streamed_failed",
      "error.class": "provider_error",
      "error.code": "provider_unavailable",
      "error.message": "the model backend rejected the request with HTTP 400",
      "provider.status_code": 400,
    })]);
    expect(JSON.stringify(logs)).not.toMatch(/pfk_billing|private-billing-canary|credit balance|sk-pfk/i);

    const stillExhausted = await collectEvents(service.streamProviderRequest(request, metadata()));
    expect(attempts).toEqual(["pfk_billing"]);
    expect(stillExhausted).toHaveLength(1);
    expect(stillExhausted[0]?.providerError?.error).toMatchObject({
      code: "provider_unavailable",
      message: "Provider is unavailable.",
      retryable: false,
      fatal: false,
    });
    expect(JSON.stringify(stillExhausted)).not.toMatch(/anthropic|platform|key|balance|billing|credit|private-billing-canary/i);

    keyIDs.push("pfk_restored");
    const recovered = await collectEvents(service.streamProviderRequest(request, metadata()));
    expect(attempts).toEqual(["pfk_billing", "pfk_restored"]);
    expect(recovered.map((event) => event.type)).toEqual([ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH]);
  });

  test("non-catalog models fail closed before credential resolution", async () => {
    const unsupportedModels = [
      { providerId: "openai", modelId: "gpt-4.1", variant: "" },
      { providerId: "deepseek", modelId: "deepseek-chat", variant: "" },
    ];
    let credentialResolveCalls = 0;
    let streamCalls = 0;
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      credentialResolver: {
        resolve: async () => {
          credentialResolveCalls += 1;
          throw new Error("credential resolution must not run for non-catalog models");
        },
        recordPlatformFailure: () => undefined,
      } as unknown as ProviderCredentialResolver,
      providerStreamer: {
        stream: async function* () {
          streamCalls += 1;
          throw new Error("provider stream must not start for non-catalog models");
        },
      },
    });

    for (const model of unsupportedModels) {
      const base = validProviderRequest({ model });
      const request = validProviderRequest({
        ...base,
        runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
      });
      const events = await collectEvents(service.streamProviderRequest(request, metadata()));

      expect(events).toHaveLength(1);
      expect(events[0]?.providerError?.error).toMatchObject({
        code: "provider_unavailable",
        message: "Provider model is not approved by the Gateway catalog.",
        retryable: false,
        fatal: true,
      });
    }
    expect(credentialResolveCalls).toBe(0);
    expect(streamCalls).toBe(0);
  });

  test("current-stage non-empty ModelRef.variant is rejected at the Gateway boundary", async () => {
    let credentialResolveCalls = 0;
    let streamCalls = 0;
    const service = createService(new RecordingAuthenticator(), true, {
      verify: () => {
        throw new Error("binding token verification must not run for invalid current-stage variant");
      },
    }, {
      credentialResolver: {
        resolve: async () => {
          credentialResolveCalls += 1;
          throw new Error("credential resolution must not run for invalid current-stage variant");
        },
        recordPlatformFailure: () => undefined,
      } as unknown as ProviderCredentialResolver,
      providerStreamer: {
        stream: async function* () {
          streamCalls += 1;
          throw new Error("provider stream must not start for invalid current-stage variant");
        },
      },
    });
    const request = validProviderRequest({
      model: { providerId: "openai", modelId: "gpt-6.2-astra", variant: "xhigh" },
    });

    await expectGrpcCode(collectEvents(service.streamProviderRequest(request, metadata())), status.INVALID_ARGUMENT);

    expect(credentialResolveCalls).toBe(0);
    expect(streamCalls).toBe(0);
  });

  test("invalid session credential fails once with credential-specific safe wording and no pool action", async () => {
    const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
    const request = validProviderRequest({
      ...base,
      runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
    });
    let attempts = 0;
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      credentialResolver: sessionCredentialResolver(),
      providerStreamer: {
        stream: async function* () {
          attempts += 1;
          if (attempts === 1) {
            throw new ProviderKeyFailureError({
              action: "quarantine",
              providerError: {
                code: "provider_key_unavailable",
                message: "raw credential rejection canary",
                retryable: false,
                fatal: true,
                statusCode: 401,
              },
            });
          }
          yield finishEvent();
        },
      },
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(attempts).toBe(1);
    expect(events).toHaveLength(1);
    expect(events[0]?.providerError?.error).toMatchObject({
      code: "credential_required",
      message: "The provider rejected the Session's credential.",
      retryable: false,
      fatal: true,
      statusCode: 401,
    });
    expect(JSON.stringify(events)).not.toMatch(/raw credential rejection canary|platform|pool/i);

    const recovered = await collectEvents(service.streamProviderRequest(request, metadata()));
    expect(attempts).toBe(2);
    expect(recovered.map((event) => event.type)).toEqual([ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH]);
  });

  test("session OpenAI 401 with an unknown body code is a resumable typed credential rejection", async () => {
    const base = validProviderRequest({ model: { providerId: "openai", modelId: "gpt-6.2-astra", variant: "" } });
    const request = validProviderRequest({ ...base, runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId) });
    let attempts = 0;
    const resolver = {
      resolve: async () => ({
        ok: true as const,
        credential: {
          source: "session" as const,
          authType: "provider_api_key" as const,
          providerId: "openai" as const,
          supplyMode: "openai-api-key" as const,
          vaultId: "vlt_openai",
          credentialId: "cred_openai",
          accessMode: "api_key" as const,
          apiKey: "sk-session-openai",
        },
      }),
      recordPlatformFailure: () => {
        throw new Error("session credentials must not mutate the platform pool");
      },
    } as unknown as ProviderCredentialResolver;
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      credentialResolver: resolver,
      providerStreamer: {
        stream: async function* () {
          attempts += 1;
          if (attempts === 1) {
            throw new ProviderKeyFailureError(classifyProviderFailure("openai", {
              statusCode: 401,
              body: { error: { code: "unrecognized-private-code", message: "private-byok-body-canary" } },
            }));
          }
          yield finishEvent();
        },
      },
    });

    const failed = await collectEvents(service.streamProviderRequest(request, metadata()));
    expect(failed).toHaveLength(1);
    expect(failed[0]?.providerError?.error).toMatchObject({
      code: "credential_required",
      message: "The provider rejected the Session's credential.",
      retryable: false,
      fatal: true,
      statusCode: 401,
    });
    expect(JSON.stringify(failed)).not.toMatch(/unrecognized-private-code|private-byok-body-canary|platform|pool/i);

    const recovered = await collectEvents(service.streamProviderRequest(request, metadata()));
    expect(attempts).toBe(2);
    expect(recovered.map((event) => event.type)).toEqual([ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH]);
  });

  test("rejects runtime binding tokens that do not match request fields and caller runtime UID", async () => {
    const request = validProviderRequest();
    const service = createService(
      new RecordingAuthenticator(),
      true,
      createRuntimeBindingTokenVerifier({
        hmacKey: BindingTokenKey,
        now: () => new Date("2026-01-01T00:00:00Z"),
      }),
    );

    await expectGrpcCode(collectEvents(service.streamProviderRequest({
      ...request,
      runtimeBindingToken: signedRuntimeBindingToken({ ...request, sessionId: "sesn_other" }, RuntimeId),
    }, metadata())), status.PERMISSION_DENIED);
    await expectGrpcCode(collectEvents(service.streamProviderRequest({
      ...request,
      runtimeBindingToken: signedRuntimeBindingToken(request, "runtime_other"),
    }, metadata())), status.PERMISSION_DENIED);
    await expectGrpcCode(collectEvents(service.streamProviderRequest({
      ...request,
      runtimeBindingToken: signedRuntimeBindingToken(request, RuntimeId, "2025-12-31T23:59:59Z"),
    }, metadata())), status.PERMISSION_DENIED);
  });

  test("reads each attachment a request refers to once and hands the provider call its bytes at the reference's place", async () => {
    const request = signedMediaRequest({ providerId: "anthropic", modelId: "claude-opus-5-5" }, [
      { text: { text: "before" } },
      { media: { attachmentRef: "att_image", mime: "image/png" } },
      { text: { text: "between" } },
      { media: { attachmentRef: "att_pdf", mime: "application/pdf" } },
      { media: { attachmentRef: "att_notes", mime: "text/plain" } },
    ]);
    const stored: Record<string, Uint8Array> = {
      att_image: new Uint8Array([1, 2, 3]),
      att_pdf: new Uint8Array([4, 5]),
      att_notes: new TextEncoder().encode("the notes"),
    };
    const reads: MediaFetchInput[] = [];
    const streamInputs: unknown[] = [];
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      mediaSource: {
        fetch: async (input) => {
          reads.push(input);
          return { mediaType: "application/octet-stream", data: stored[input.attachmentRef]!, pdfPageCount: 2 };
        },
      },
      providerStreamer: {
        stream: async function* (input) {
          streamInputs.push(input);
          yield finishEvent();
        },
      },
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(events.map((event) => event.type)).toEqual([ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH]);
    expect(reads.map((read) => [read.attachmentRef, read.runtimeId, read.request.sessionId])).toEqual([
      ["att_image", RuntimeId, request.sessionId],
      ["att_pdf", RuntimeId, request.sessionId],
      ["att_notes", RuntimeId, request.sessionId],
    ]);
    expect(streamInputs).toEqual([
      expect.objectContaining({
        request,
        resolvedMedia: [
          { kind: "image", mediaType: "image/png", data: new Uint8Array([1, 2, 3]) },
          { kind: "pdf", data: new Uint8Array([4, 5]) },
          { kind: "text", text: "the notes" },
        ],
      }),
    ]);
  });

  test("an attachment the Agent Controller no longer serves is replaced at its place by the note of its kind", async () => {
    const request = signedMediaRequest({ providerId: "anthropic", modelId: "claude-opus-5-5" }, [
      { media: { attachmentRef: "att_image_gone", mime: "image/jpeg" } },
      { media: { attachmentRef: "att_image", mime: "image/png" } },
      { media: { attachmentRef: "att_pdf_gone", mime: "application/pdf" } },
      { media: { attachmentRef: "att_notes_gone", mime: "text/plain" } },
    ]);
    const streamInputs: unknown[] = [];
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      mediaSource: {
        fetch: async (input) => input.attachmentRef === "att_image"
          ? { mediaType: "image/png", data: new Uint8Array([7]) }
          : undefined,
      },
      providerStreamer: {
        stream: async function* (input) {
          streamInputs.push(input);
          yield finishEvent();
        },
      },
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(events.map((event) => event.type)).toEqual([ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH]);
    expect(streamInputs).toEqual([
      expect.objectContaining({
        resolvedMedia: [
          { kind: "text", text: ExpiredImageNote },
          { kind: "image", mediaType: "image/png", data: new Uint8Array([7]) },
          { kind: "text", text: ExpiredDocumentNote },
          { kind: "text", text: ExpiredDocumentNote },
        ],
      }),
    ]);
  });

  test("a model that takes no images is never handed one and still reads a plain text document", async () => {
    const request = signedMediaRequest({ providerId: "zai", modelId: "glm-5.3" }, [
      { text: { text: "before" } },
      { media: { attachmentRef: "att_image", mime: "image/png" } },
      { media: { attachmentRef: "att_pdf", mime: "application/pdf" } },
      { media: { attachmentRef: "att_notes", mime: "text/plain" } },
    ]);
    const reads: string[] = [];
    const streamInputs: unknown[] = [];
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      mediaSource: {
        fetch: async (input) => {
          reads.push(input.attachmentRef);
          return { mediaType: "text/plain", data: new TextEncoder().encode("the notes") };
        },
      },
      providerStreamer: {
        stream: async function* (input) {
          streamInputs.push(input);
          yield finishEvent();
        },
      },
    });

    await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(reads).toEqual(["att_notes"]);
    expect(streamInputs).toEqual([
      expect.objectContaining({
        resolvedMedia: [
          { kind: "text", text: "ERROR: media image/png is not supported by zai/glm-5.3." },
          { kind: "text", text: "ERROR: media application/pdf is not supported by zai/glm-5.3." },
          { kind: "text", text: "the notes" },
        ],
      }),
    ]);
  });

  test("a refusal the Gateway decides itself is recorded in the Gateway's own words", async () => {
    const exhausted = { code: "platform_keys_exhausted", message: "Platform provider keys are temporarily exhausted.", retryable: true, fatal: false, statusCode: 503 };
    for (const row of [
      {
        name: "a model outside the catalogue",
        request: () => { const base = validProviderRequest({ model: { providerId: "openai", modelId: "gpt-4.1", variant: "" } }); return validProviderRequest({ ...base, runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId) }); },
        options: {},
        cause: "Provider model is not approved by the Gateway catalog.",
      },
      {
        name: "no credential, with no attempt behind the refusal",
        request: signedProviderRequest,
        options: { credentialResolver: { resolve: async () => ({ ok: false, error: exhausted }), recordPlatformFailure: () => undefined } as unknown as ProviderCredentialResolver },
        cause: "Provider is unavailable.",
      },
      {
        name: "an attachment read that fails",
        request: () => signedMediaRequest({ providerId: "anthropic", modelId: "claude-opus-5-5" }, [{ media: { attachmentRef: "att_1", mime: "image/png" } }]),
        options: { mediaSource: { fetch: async () => { throw new Error("the resolver's connection closed"); } } },
        cause: "Attachment bytes are not available to the provider request: the resolver's connection closed",
      },
      {
        name: "output over the assembly limit",
        request: signedProviderRequest,
        options: {
          assemblyBounds: { maxRetainedBytes: 4, maxOpenBlocks: 64, maxIdentities: 4096, maxSegments: 8192, coalesceCodeUnits: 8192 },
          credentialResolver: sessionCredentialResolver(),
          providerStreamer: { stream: async function* () { yield textEvent(FragmentType.TextStart, ""); yield textEvent(FragmentType.TextDelta, "more than four bytes"); } },
        },
        cause: "Provider output exceeded Gateway resource limits.",
      },
    ]) {
      const logs: unknown[] = [];
      const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, { logger: writtenLogs(logs), ...row.options });
      await collectEvents(service.streamProviderRequest(row.request(), metadata()));
      expect(logs.map((record) => (record as Record<string, unknown>)["error.message"]), row.name).toEqual([row.cause]);
    }
  });

  test("an attachment that cannot be read, or a PDF whose pages are not stated, fails the request as retryable before any credential or provider call", async () => {
    const internal = Object.assign(new Error("13 INTERNAL: internal error"), { code: status.INTERNAL });
    const unread: { readonly mime: string; readonly mediaSource: RequestMediaSource | undefined }[] = [
      { mime: "image/png", mediaSource: undefined },
      { mime: "image/png", mediaSource: { fetch: async () => { throw internal; } } },
      { mime: "application/pdf", mediaSource: { fetch: async () => ({ mediaType: "application/pdf", data: new Uint8Array([1, 2]) }) } },
    ];
    for (const { mime, mediaSource } of unread) {
      const request = signedMediaRequest({ providerId: "anthropic", modelId: "claude-opus-5-5" }, [
        { media: { attachmentRef: "att_1", mime } },
      ]);
      let credentialCalls = 0;
      let providerCalls = 0;
      const credentialResolver = {
        resolve: async () => {
          credentialCalls += 1;
          return { ok: true, credential: undefined };
        },
        recordPlatformFailure: () => undefined,
      } as unknown as ProviderCredentialResolver;
      const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
        credentialResolver,
        mediaSource,
        providerStreamer: {
          stream: async function* () {
            providerCalls += 1;
            yield finishEvent();
          },
        },
      });

      const events = await collectEvents(service.streamProviderRequest(request, metadata()));

      expect(events.map((event) => event.providerError?.error)).toEqual([
        expect.objectContaining({ code: "attachment_unavailable", retryable: true, fatal: false, statusCode: 503 }),
      ]);
      expect([credentialCalls, providerCalls]).toEqual([0, 0]);
    }
  });

  test("overall timeout includes reading attachments", async () => {
    const logs: unknown[] = [];
    const request = signedMediaRequest(
      { providerId: "anthropic", modelId: "claude-opus-5-5" },
      [{ media: { attachmentRef: "att_1", mime: "image/png" } }],
      { limits: { maxOutputTokens: 1024, timeoutMs: 5 } },
    );
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      logger: writtenLogs(logs),
      mediaSource: { fetch: async () => never() },
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(events).toHaveLength(1);
    expect(events[0]?.providerError?.error).toMatchObject({ code: "provider_timeout", statusCode: 504 });
    expect(logs.filter((record) => (record as { readonly event?: unknown }).event === "gateway_provider_timeout")).toEqual([
      expect.objectContaining({ "timeout.kind": "overall", "timeout.elapsed_ms": expect.any(Number), "error.message": "the provider stream passed its overall deadline" }),
    ]);
  });

  test("overall timeout includes credential resolution", async () => {
    const base = validProviderRequest({
      model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" },
      limits: { maxOutputTokens: 1024, timeoutMs: 5 },
    });
    const request = validProviderRequest({
      ...base,
      runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
    });
    const service = createService(new RecordingAuthenticator(), true, { verify: () => true }, {
      credentialResolver: {
        resolve: async () => never(),
        recordPlatformFailure: () => undefined,
      } as unknown as ProviderCredentialResolver,
    });

    const events = await collectEvents(service.streamProviderRequest(request, metadata()));

    expect(events).toHaveLength(1);
    expect(events[0]?.providerError?.error).toMatchObject({ code: "provider_timeout", statusCode: 504 });
  });

  test("not-ready Gateway rejects valid provider requests before provider shell work", async () => {
    const logs: unknown[] = [];
    const service = createService(new RecordingAuthenticator(), false, { verify: () => true }, {
      logger: writtenLogs(logs),
    });

    await expectGrpcCode(collectEvents(service.streamProviderRequest(validProviderRequest(), metadata())), status.UNAVAILABLE);
    expect(logs).toEqual([
      expect.objectContaining({
        event: "provider_request_streamed_failed",
        "request.outcome": "failed",
        "error.class": "grpc_status",
        "error.code": "unavailable",
        "error.message": "gateway service not ready",
      }),
    ]);
  });
});

function createService(
  authenticator: GatewayAuthenticator,
  ready = true,
  runtimeBindingTokenVerifier: RuntimeBindingTokenVerifier = { verify: () => true },
  overrides: {
    readonly maxConcurrentTurns?: number | undefined;
    readonly credentialResolver?: ProviderCredentialResolver | undefined;
    readonly mediaSource?: RequestMediaSource | undefined;
    readonly providerStreamer?: ProviderRequestStreamer | undefined;
    readonly providerStreamTimeouts?: {
      readonly firstByteTimeoutMs?: number | undefined;
      readonly interChunkTimeoutMs?: number | undefined;
      readonly semanticProgressTimeoutMs?: number | undefined;
    } | undefined;
    readonly logger?: GatewayLogger | undefined;
    readonly previewProducerFactory?: (request: ProviderRequest) => PreviewRequestProducer;
  } = {},
): ProviderGatewayServiceShell {
  const { logger, ...shellOverrides } = overrides;
  return new ProviderGatewayServiceShell({
    authenticator,
    runtimeBindingTokenVerifier,
    ready: () => ready,
    logger: logger ?? { info: () => undefined, error: () => undefined },
    ...shellOverrides,
  });
}

function scriptedProviders(): {
  readonly sent: Array<{ readonly effort: unknown; readonly answerFormat: unknown }>;
  readonly fetch: FetchFunction;
} {
  const sent: Array<{ readonly effort: unknown; readonly answerFormat: unknown }> = [];
  const fetch: FetchFunction = Object.assign(
    async (input: Parameters<FetchFunction>[0], init?: Parameters<FetchFunction>[1]): Promise<Response> => {
      const request = new Request(input, init);
      const route = (["/responses", "/messages"] as const).find((path) => new URL(request.url).pathname.endsWith(path));
      if (route === undefined) {
        throw new Error(`no provider is scripted at ${new URL(request.url).pathname}`);
      }
      const body = await request.json() as {
        readonly reasoning?: { readonly effort?: unknown };
        readonly text?: { readonly format?: unknown };
        readonly output_config?: { readonly effort?: unknown; readonly format?: unknown };
      };
      sent.push(route === "/responses"
        ? { effort: body.reasoning?.effort, answerFormat: body.text?.format }
        : { effort: body.output_config?.effort, answerFormat: body.output_config?.format });
      return new Response(answersOfTheProviders[route], { headers: { "content-type": "text/event-stream" } });
    },
    { preconnect: () => {} },
  );
  return { sent, fetch };
}

function platformCredentialResolver(pool: PlatformCredentialPool): ProviderCredentialResolver {
  return new ProviderCredentialResolver({
    store: EmptyCredentialStore,
    platformPool: pool,
    masterKeyHex: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
  });
}

function sessionCredentialResolver(): ProviderCredentialResolver {
  return {
    resolve: async () => ({
      ok: true,
      credential: {
        source: "session",
        authType: "provider_api_key",
        providerId: "anthropic",
        supplyMode: "anthropic-api-key",
        vaultId: "vlt_1",
        credentialId: "cred_1",
        accessMode: "api_key",
        apiKey: "sk-session-anthropic",
      },
    }),
    recordPlatformFailure: () => undefined,
  } as unknown as ProviderCredentialResolver;
}

function platformOpenAICredentialResolver(onFailure: () => void): ProviderCredentialResolver {
  return {
    resolve: async () => ({
      ok: true,
      credential: {
        source: "platform",
        authType: "provider_api_key",
        providerId: "openai",
        supplyMode: "openai-api-key",
        platformKey: {
          keyId: "pfk_openai_local_capability",
          providerId: "openai",
          key: "sk-platform-openai",
          weight: 1,
          priority: 0,
          cacheScope: "openai-local-capability",
        },
      },
    }),
    recordPlatformFailure: onFailure,
  } as unknown as ProviderCredentialResolver;
}

async function productionCredentialResolver(
  pool: PlatformCredentialPool,
  withSessionCredential: boolean,
): Promise<ProviderCredentialResolver> {
  const encryptedAuth = await encryptAES256GCM(
    new TextEncoder().encode(JSON.stringify({
      type: "provider_api_key",
      provider_id: "openai",
      access_mode: "user_api_key",
      token: "sk-session-openai",
    })),
    CredentialMasterKeyHex,
    () => new Uint8Array(12).fill(7),
  );
  const store: GatewayCredentialStore = {
    async loadActiveSessionProviderAuth(input) {
      return withSessionCredential && input.providerId === "openai"
        ? {
            providerId: "openai",
            vaultId: "vlt_service",
            credentialId: "cred_service",
            accessMode: "user_api_key",
            credentialAuthType: "provider_api_key",
            credentialProviderId: "openai",
            credentialAccessMode: "user_api_key",
            encryptedAuth,
            archived: false,
            revoked: false,
          }
        : undefined;
    },
    async loadPlatformProviderKeyRows() {
      return [];
    },
  };
  return new ProviderCredentialResolver({
    store,
    platformPool: pool,
    masterKeyHex: CredentialMasterKeyHex,
  });
}

function metadata(): Metadata {
  const value = new Metadata();
  value.set("authorization", "bearer request-token");
  return value;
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

async function collectEvents(events: AsyncIterable<ProviderStreamEvent>): Promise<readonly ProviderStreamEvent[]> {
  const out: ProviderStreamEvent[] = [];
  for await (const event of events) {
    out.push(event);
  }
  return out;
}

function textEvent(
  type: NormalizedTextEventType,
  text: string,
): NormalizedProviderEvent {
  return {
    type,
    text: {
      id: "text_1",
      text,
      metadataJson: "{}",
    },
  };
}

function reasoningEvent(
  type: NormalizedReasoningEventType,
  text: string,
): NormalizedProviderEvent {
  return {
    type,
    reasoning: {
      id: "reasoning_1",
      text,
      metadataJson: "{}",
    },
  };
}

function toolInputEvent(
  type: NormalizedToolInputEventType,
  name: string,
  text: string,
  id = "tool_1",
): NormalizedProviderEvent {
  return {
    type,
    toolInput: {
      id,
      name,
      text,
      metadataJson: "{}",
    },
  };
}

function toolCallEvent(
  id: string,
  name: string,
  inputJson: string,
): NormalizedProviderEvent {
  return {
    type: FragmentType.ToolCall,
    toolCall: { id, name, inputJson, metadataJson: "{}" },
  };
}

function providerError(code: string, retryable: boolean): NormalizedProviderEvent {
  return {
    type: FragmentType.ProviderError,
    providerError: {
      metadataJson: "{}",
      error: {
        code,
        message: "Provider unavailable.",
        retryable,
        fatal: !retryable,
        statusCode: 503,
        retryAfterMs: 0,
      },
    },
  };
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

class ProviderStreamFixture extends EventEmitter {
  cancelled = false;
  readonly writes: ProviderStreamEvent[] = [];
  private waiters: Array<() => void> = [];

  constructor(private readonly accepting: boolean) {
    super();
  }

  write(event: ProviderStreamEvent, callback?: (error?: Error | null) => void): boolean {
    this.writes.push(event);
    for (const waiter of this.waiters.splice(0)) waiter();
    if (this.accepting) callback?.();
    return this.accepting;
  }

  cancel(): void {
    this.cancelled = true;
    this.emit("cancelled");
  }

  async waitForWrites(count: number): Promise<void> {
    while (this.writes.length < count) {
      await new Promise<void>((resolve) => this.waiters.push(resolve));
    }
  }
}

function signedProviderRequest() {
  const base = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } });
  return validProviderRequest({
    ...base,
    runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId),
  });
}

function signedMediaRequest(
  model: { readonly providerId: string; readonly modelId: string },
  content: ProviderContextItem[],
  overrides: Partial<ProviderRequest> = {},
): ProviderRequest {
  const base = validProviderRequest({
    model: { ...model, variant: "" },
    context: [{ role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER, content }],
    ...overrides,
  });
  return validProviderRequest({ ...base, runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId) });
}

function never(): Promise<never> {
  return new Promise<never>(() => undefined);
}

class RecordingAuthenticator implements GatewayAuthenticator {
  readonly calls: string[] = [];

  constructor(
    private readonly result: Awaited<ReturnType<GatewayAuthenticator["authenticate"]>> = {
      ok: true,
      runtimeId: RuntimeId,
    },
  ) {}

  async authenticate(input: Parameters<GatewayAuthenticator["authenticate"]>[0]) {
    this.calls.push(input.method);
    return this.result;
  }
}

class RecordingPlatformCredentialPool implements PlatformCredentialPool {
  readonly recordedFailures: Array<{ readonly keyId: string; readonly classification: ProviderFailureClassification }> = [];
  readonly quarantined = new Set<string>();
  selectCalls = 0;

  constructor(private readonly keyIds: readonly string[]) {}

  async select(providerId: PlatformHostedProviderId, options: PlatformKeySelectionOptions = {}) {
    this.selectCalls += 1;
    const keyId = this.keyIds.find((candidate) => !this.quarantined.has(candidate) && !options.excludeKeyIds?.has(candidate));
    if (keyId === undefined) {
      return {
        ok: false as const,
        error: {
          code: "platform_keys_exhausted",
          message: "Platform provider keys are temporarily exhausted.",
          retryable: true,
          fatal: false,
          statusCode: 503,
          retryAfterMs: 5_000,
        },
      };
    }
    return {
      ok: true as const,
      key: {
        keyId,
        providerId,
        key: `sk-${keyId}`,
        weight: 1,
        priority: 0,
        cacheScope: `${providerId}-scope`,
      },
    };
  }

  recordFailure(keyId: string, classification: ProviderFailureClassification): void {
    this.recordedFailures.push({ keyId, classification });
    if (classification.action === "quarantine") {
      this.quarantined.add(keyId);
    }
  }
}

const EmptyCredentialStore: GatewayCredentialStore = {
  async loadActiveSessionProviderAuth() {
    return undefined;
  },
  async loadPlatformProviderKeyRows(): Promise<readonly EncryptedPlatformProviderKeyRow[]> {
    return [];
  },
};

function retryableProviderFailure(): ProviderFailureClassification {
  return {
    action: "retryable",
    providerError: {
      code: "provider_stream_error",
      message: "Provider stream failed.",
      retryable: true,
      fatal: false,
      statusCode: 502,
    },
  };
}

function signedRuntimeBindingToken(request: RuntimeBindingRequestIdentity, runtimeId: string, expiresAt = "2026-01-01T00:05:00Z"): string {
  const payload = JSON.stringify({
    v: 1,
    workspace_id: request.workspaceId,
    session_id: request.sessionId,
    session_thread_id: request.sessionThreadId,
    binding_id: request.bindingId,
    binding_generation: request.bindingGeneration,
    runtime_id: runtimeId,
    runtime_process_id: "process-test",
    exp: Math.floor(new Date(expiresAt).getTime() / 1000),
  });
  const payloadPart = Buffer.from(payload, "utf8").toString("base64url");
  const signaturePart = createHmac("sha256", BindingTokenKey).update(payloadPart).digest("base64url");
  return `rtbt_v1.${payloadPart}.${signaturePart}`;
}
