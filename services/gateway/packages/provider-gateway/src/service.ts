import { Metadata, status } from "@grpc/grpc-js";
import type { RuntimeCaller, RuntimeCallerResult } from "@tetral/gateway-protocol/src/role-token.js";
import { causeOf, grpcStatusCodeName, semanticErrorFields } from "@tetral/ts-observability";
import type { FailureCause, MetricSample } from "@tetral/ts-observability";
import type {
  DescribeModelLimitsRequest,
  DescribeModelLimitsResponse,
  ProviderRequest,
  ProviderStreamEvent,
  RequestUsage,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { NormalizedProviderEventType, validateNormalizedProviderEvent } from "@tetral/gateway-lowering/src/normalized-stream.js";
import type { NormalizedProviderEvent } from "@tetral/gateway-lowering/src/normalized-stream.js";
import { ProviderBlockAssembler, ProviderIncompleteStreamError, ProviderAssemblyLimitError } from "./providers/block-assembler.js";
import type { ProviderAssemblyBounds, ProviderAssemblyResources } from "./providers/block-assembler.js";
import { DefaultProviderAssemblyBounds } from "./providers/resource-policy.js";
import { ProviderRequestKind, ProviderStreamEventType } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { MaxIdBytes, validateProviderRequest } from "@tetral/gateway-protocol/src/bounds.js";
import { classifyProviderStreamError, ProviderRequestLoweringError, ProviderStreamTimeoutError, providerErrorEvent } from "@tetral/gateway-lowering/src/errors.js";
import { DefaultTurnAdmissionLimits, TurnAdmissionQueue } from "./admission.js";
import type { TurnAdmissionLimits, TurnRefusal } from "./admission.js";
import { GrpcStatusError } from "./errors.js";
import type { RuntimeBindingTokenVerifier } from "@tetral/gateway-protocol/src/binding-token.js";
import type { GatewayLogger } from "./logger.js";
import { providerGatewayDeclarations } from "./logger.js";
import { describeGatewayModelLimits, lookupGatewayModel } from "./providers/catalog.js";
import type { GatewayModelCatalogEntry } from "./providers/catalog.js";
import { DefaultProviderStreamLimits, controlProviderStream } from "./providers/stream-control.js";
import type { ProviderStreamExpiry } from "./providers/stream-control.js";
import { classifyProviderFailure, PlatformKeyPoolConstants, ProviderKeyFailureError, providerRejectionCause } from "./providers/pool.js";
import type { ProviderFailureClassification, ProviderRejectionCause } from "./providers/pool.js";
import type { ProviderCredentialResolver, ResolvedProviderCredential } from "./providers/credentials.js";
import type { ProviderErrorInput } from "@tetral/gateway-lowering/src/errors.js";
import { providerRequestMediaRefs } from "@tetral/gateway-lowering/src/request.js";
import type { ResolvedRequestMedia } from "@tetral/gateway-lowering/src/request.js";
import { lookupGatewayProviderRules } from "@tetral/gateway-lowering/src/rules/index.js";
import { DefaultRequestMediaTargetBytes, DefaultRequestMediaTriggerBytes, settleRequestMedia } from "./media.js";
import type { RequestMediaBudget, RequestMediaSource } from "./media.js";
import { ProviderGatewayMetricsRegistry } from "./metrics.js";
import type { ProviderStageSample, ProviderStageOutcome, ProviderContentKind, ProviderStreamSample } from "./metrics.js";
import { ProviderRequest as ProviderRequestMessage, ProviderStreamEvent as ProviderStreamFrame } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { PreviewRequestProducer } from "./providers/preview-publisher.js";

export interface GatewayAuthenticator {
  authenticate(input: { readonly metadata: Metadata; readonly method: string }): RuntimeCallerResult | Promise<RuntimeCallerResult>;
}

export interface ProviderGatewayServiceOptions {
  readonly authenticator: GatewayAuthenticator;
  readonly runtimeBindingTokenVerifier: RuntimeBindingTokenVerifier;
  readonly logger: GatewayLogger;
  readonly ready: () => boolean;
  readonly providerStreamer?: ProviderRequestStreamer | undefined;
  readonly credentialResolver?: ProviderCredentialResolver | undefined;
  readonly mediaSource?: RequestMediaSource | undefined;
  readonly mediaBudget?: RequestMediaBudget | undefined;
  readonly turnAdmission?: TurnAdmissionLimits | undefined;
  readonly providerStreamTimeouts?: ProviderStreamTimeoutOptions | undefined;
  readonly metrics?: ProviderGatewayMetricsRegistry | undefined;
  readonly assemblyBounds?: ProviderAssemblyBounds;
  readonly previewProducerFactory?: (request: ProviderRequest) => PreviewRequestProducer;
  readonly observeAssemblyResources?: (resources:ProviderAssemblyResources,requestId:string)=>void;
  readonly observationClock?: ()=>number;
}

export class ProviderGatewayServiceShell {
  private readonly providerStreamer: ProviderRequestStreamer;
  private readonly admission: TurnAdmissionQueue;
  private readonly metrics: ProviderGatewayMetricsRegistry;
  private stopping = false;
  private readonly frameDeadlines = new WeakMap<ProviderStreamEvent,{deadline:number;request:ProviderRequest;startedAt:number}>();
  providerFrameDeadline(event:ProviderStreamEvent):number|undefined { return this.frameDeadlines.get(event)?.deadline; }
  recordProviderWriteTimeout(event:ProviderStreamEvent):void {
    const frame=this.frameDeadlines.get(event);if(frame!==undefined)logGatewayProviderTimeout(this.options.logger,frame.request,{...overallExpiry(frame.request,frame.deadline),elapsedMs:performance.now()-frame.startedAt});
  }
  private readonly completeFrameTimes = new WeakMap<ProviderStreamEvent, { completedAt: number; encodedBytes: number; release?: () => void; callbackAt?: number }>();
  recordCompleteFrameWriteStarted(event: ProviderStreamEvent): void {
    const frame = this.completeFrameTimes.get(event);
    if (frame === undefined || frame.release !== undefined) return;
    try { frame.release = this.metrics.holdCompleteFrame(frame.encodedBytes); } catch { }
  }
  recordCompleteFrameWriteCallback(event: ProviderStreamEvent): void {
    const frame = this.completeFrameTimes.get(event);
    if (frame !== undefined) frame.callbackAt = this.clock();
  }
  recordCompleteFrameWrite(event: ProviderStreamEvent, outcome: ProviderStageOutcome = "success"): void {
    const frame = this.completeFrameTimes.get(event);
    this.frameDeadlines.delete(event);
    if (frame === undefined) return;
    this.completeFrameTimes.delete(event);
    try { frame.release?.(); } catch { }
    this.observeStage({stage:"complete_frame_write", outcome, durationMs:(frame.callbackAt ?? this.clock()) - frame.completedAt});
  }
  private observeStage(sample: ProviderStageSample): void {
    try { this.metrics.observeProviderStage(sample); } catch { }
  }
  private clock():number { return this.options.observationClock?.() ?? performance.now(); }
  private readonly workers = new Map<AbortController, Promise<void>>();

  constructor(private readonly options: ProviderGatewayServiceOptions) {
    this.providerStreamer = options.providerStreamer ?? new CatalogGatedProviderStreamer();
    this.metrics = options.metrics ?? new ProviderGatewayMetricsRegistry();
    this.admission = new TurnAdmissionQueue(options.turnAdmission ?? DefaultTurnAdmissionLimits, this.metrics, () => this.clock());
  }

  streamProviderRequest(
    request: ProviderRequest,
    metadata: Metadata,
    options: ProviderRequestArrival = {},
  ): AsyncIterable<ProviderStreamEvent> {
    return this.streamProviderRequestGenerator(request, metadata, options);
  }

  async describeModelLimits(request: DescribeModelLimitsRequest, metadata: Metadata): Promise<DescribeModelLimitsResponse> {
    const caller = await this.authorize(metadata, "/tetral.provider_gateway.v1.ProviderGatewayService/DescribeModelLimits");
    this.ensureReady();
    if (
      request.requestKind !== ProviderRequestKind.PROVIDER_REQUEST_KIND_AGENT_PROVIDER_REQUEST &&
      request.requestKind !== ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER
    ) {
      throw new GrpcStatusError(status.INVALID_ARGUMENT, "model limits are described for an agent request or an approval review");
    }
    if (request.model === undefined || request.model.providerId === "" || request.model.modelId === "") {
      throw new GrpcStatusError(status.INVALID_ARGUMENT, "model limits are described for a named model");
    }
    if (!this.options.runtimeBindingTokenVerifier.verify({
      request,
      runtimeBindingToken: request.runtimeBindingToken,
      runtimeId: caller.runtimeId,
    })) {
      throw new GrpcStatusError(status.PERMISSION_DENIED, "runtime binding token rejected");
    }
    const entry = lookupGatewayModel(request.model.providerId, request.model.modelId);
    if (entry === undefined) {
      throw new GrpcStatusError(status.FAILED_PRECONDITION, "provider_unavailable");
    }
    const credential = await this.resolveCredential(request, new Set(), undefined, undefined, true);
    if (!credential.ok) {
      const code = credential.error.code;
      throw new GrpcStatusError(
        status.FAILED_PRECONDITION,
        code === "credential_required" || code === "credential_unavailable" ? code : "provider_unavailable",
      );
    }
    return describeGatewayModelLimits(entry, credential.credential?.supplyMode);
  }

  private async *streamProviderRequestGenerator(
    request: ProviderRequest,
    metadata: Metadata,
    arrival: ProviderRequestArrival,
  ): AsyncGenerator<ProviderStreamEvent> {
    let previewProducer: PreviewRequestProducer | undefined;
    let assemblyMetrics:ReturnType<ProviderGatewayMetricsRegistry["startContentAssembly"]> | undefined;
    try { assemblyMetrics=this.metrics.startContentAssembly(); } catch { }
    const assembler = new ProviderBlockAssembler({
      bounds: this.options.assemblyBounds ?? DefaultProviderAssemblyBounds,
      request,
      observeResources: resources=>{
        try { assemblyMetrics?.observe(resources); } catch { }
        try { this.options.observeAssemblyResources?.(resources,request.requestId); } catch { }
      },
      offerPreview: preview => {
        try { previewProducer?.offer(preview); } catch { }
      },
    });
    const processController = new AbortController();
    const callerSignal = arrival.abortSignal;
    const abortSignal =
      callerSignal === undefined
        ? processController.signal
        : AbortSignal.any([callerSignal, processController.signal]);
    let done!: () => void;
    this.workers.set(
      processController,
      new Promise<void>((resolve) => {
        done = resolve;
      }),
    );
    const started = performance.now();
    let requestOutcome: "ok" | "failed" = "failed";
    let notAdmitted = false;
    let queueWaitMs: number | undefined;
    let errorClass = "runtime_error";
    let errorCode = "stream_incomplete";
    let failureCause: FailureCause = causeOf("the stream ended before its terminal event");
    let providerStatusCode: number | undefined;
    let providerFailureOrigin: "http_rejection" | "transport_failure" | undefined;
    let gatewayRefusal: string | Error | undefined;
    let rejectionCause: ProviderRejectionCause | undefined;
    let validationMember: string | undefined;
    let callerRole: string | undefined;
    let requestIdentity: Partial<{
      readonly "workspace.id": string;
      readonly "session.id": string;
      readonly "thread.id": string;
      readonly "request.id": string;
      readonly "model_request.id": string;
    }> | undefined;
    try {
      const caller = await this.authorize(metadata, "/tetral.provider_gateway.v1.ProviderGatewayService/StreamProviderRequest");
      callerRole = "runtime";
      this.ensureReady();
      requestIdentity = safeRequestIdentity(request);
      const validation = validateProviderRequest(request);
      if (!validation.ok) {
        errorClass = "request_validation";
        errorCode = validation.code ?? "invalid_request_shape";
        validationMember = validation.member;
        const refusal = new GrpcStatusError(status.INVALID_ARGUMENT, validation.message);
        failureCause = causeOf(refusal);
        throw refusal;
      }
      const limits = request.limits;
      if (limits === undefined) {
        throw new Error("validated provider limits are absent");
      }
      const bindingHolds = (): boolean => this.options.runtimeBindingTokenVerifier.verify({
        request,
        runtimeBindingToken: request.runtimeBindingToken,
        runtimeId: caller.runtimeId,
      });
      if (!bindingHolds()) {
        throw new GrpcStatusError(status.PERMISSION_DENIED, "runtime binding token rejected");
      }
      const providerStartedAt = started;
      const providerDeadline = providerStartedAt + limits.timeoutMs;
      const admissionAskedAt = performance.now();
      const admission = await this.admission.admit({
        workspaceId: request.workspaceId,
        requestBytes: () => arrival.requestBytes ?? ProviderRequestMessage.encode(request).finish().byteLength,
        abortSignal,
        remainingMs: providerDeadline - admissionAskedAt,
        bindingHolds,
      });
      queueWaitMs = Math.round(performance.now() - admissionAskedAt);
      if (admission.outcome !== "admitted") {
        notAdmitted = true;
        const refusal = turnRefusalError(admission.outcome);
        errorClass = "provider_error";
        errorCode = refusal.code;
        failureCause = causeOf(refusal.message);
        yield* assembler.accept(providerErrorEvent(refusal));
        return;
      }
      const finishMetrics = this.metrics.startProviderStream();
      try { previewProducer = this.options.previewProducerFactory?.(request); } catch { }
      let failed = false;
      const providerAbortController = new AbortController();
      let providerTimeoutLogged = false;
      const forwardAbort = (): void => providerAbortController.abort(abortSignal.reason ?? new DOMException("Provider request cancelled.", "AbortError"));
      abortSignal.addEventListener("abort", forwardAbort, { once: true });
      try {
        if (abortSignal.aborted) throw providerAbortError(abortSignal);
        for await (const event of this.streamProviderAttempts(
          request,
          caller.runtimeId,
          providerAbortController.signal,
          providerDeadline,
          assembler,
          (timeout) => {
            providerAbortController.abort(new DOMException("Provider request timed out.", "AbortError"));
            if (providerTimeoutLogged) {
              return;
            }
            providerTimeoutLogged = true;
            logGatewayProviderTimeout(this.options.logger, request, {
              ...timeout,
              elapsedMs: performance.now() - providerStartedAt,
            });
          },
          (origin) => { providerFailureOrigin = origin; },
          (reason) => { gatewayRefusal = reason; },
          (cause) => { rejectionCause = cause; },
        )) {
          if (event.type === ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_PROVIDER_ERROR) {
            failed = true;
            errorCode = providerLogErrorCode(event.providerError?.error?.code);
            providerStatusCode = boundedProviderStatusCode(event.providerError?.error?.statusCode);
            errorClass = "provider_error";
            failureCause = providerFailureCause(providerStatusCode, providerFailureOrigin, gatewayRefusal ?? event.providerError?.error?.message ?? `the Gateway ended the model request with ${errorCode}`);
          }
          this.frameDeadlines.set(event,{deadline:providerDeadline,request,startedAt:providerStartedAt});
          yield event;
        }
      } catch (error) {
        failed = true;
        if (assembler.isTerminal) throw new GrpcStatusError(status.INTERNAL, "gateway provider stream failed after terminal");
        if (error instanceof GrpcStatusError) {
          errorClass = "grpc_status";
          errorCode = grpcStatusCodeName(error.code);
          failureCause = causeOf(error);
          throw error;
        }
        const classified = classifyProviderStreamError(error);
        errorClass = "provider_error";
        errorCode = providerLogErrorCode(classified.code);
        failureCause = causeOf(error);
        yield* assembler.accept(providerErrorEvent(classified));
      } finally {
        abortSignal.removeEventListener("abort", forwardAbort);
        finishMetrics(failed);
        admission.release();
      }
      requestOutcome = failed ? "failed" : "ok";
    } catch (error) {
      requestOutcome = "failed";
      if (error instanceof GrpcStatusError && errorCode === "stream_incomplete") {
        errorClass = "grpc_status";
        errorCode = grpcStatusCodeName(error.code);
        failureCause = causeOf(error);
      } else if (errorCode === "stream_incomplete") {
        errorCode = "internal";
        failureCause = causeOf(error);
      }
      throw error;
    } finally {
      try { previewProducer?.close(); } catch { }
      done();
      assembler.release();
      try { assemblyMetrics?.close(); } catch { }
      this.workers.delete(processController);
      try {
        const outcome = requestOutcome === "ok" ? "success"
          : abortSignal.aborted ? "cancelled"
          : errorCode === "provider_timeout" ? "timeout"
          : errorClass === "request_validation" || (errorClass === "grpc_status" && ["invalid_argument", "permission_denied", "unauthenticated"].includes(errorCode)) || notAdmitted ? "rejected" : "error";
        this.metrics.observeRequest(outcome, (performance.now() - started) / 1000);
      } catch { }
      const record = {
        event: "provider_request_streamed",
        "event.kind": "provider_request_streamed",
        operation: "StreamProviderRequest",
        component: "gateway",
        "grpc.method": "/tetral.provider_gateway.v1.ProviderGatewayService/StreamProviderRequest",
        "caller.role": callerRole,
        ...requestIdentity,
        ...(validationMember === undefined ? {} : { "validation.member": validationMember }),
        "request.outcome": requestOutcome,
        "duration.ms": Math.round(performance.now() - started),
        ...(queueWaitMs === undefined ? {} : { wait_ms: queueWaitMs }),
      } as const;
      try {
        if (requestOutcome === "ok") {
          this.options.logger.info(record);
        } else {
          const failure = {
            ...semanticErrorFields({ errorCode, cause: failureCause }),
            ...(providerStatusCode === undefined ? {} : { "provider.status_code": providerStatusCode }),
            ...(rejectionCause === undefined ? {} : { reason: rejectionCause }),
          };
          if ((errorCode === "provider_cancelled" && callerSignal?.aborted === true) || notAdmitted || errorClass === "request_validation" || (errorClass === "grpc_status" && ["canceled", "invalid_argument", "permission_denied", "unauthenticated"].includes(errorCode))) {
            this.options.logger.info({ ...record, ...failure });
          } else {
            this.options.logger.error({ ...record, event: "provider_request_streamed_failed", "event.kind": "provider_request_streamed_failed", ...failure });
          }
        }
      } catch {
      }
    }
  }

  async shutdown(
    deadline: Date,
    drainDeadline: Date = deadline,
    closeStreams?: () => void,
  ): Promise<void> {
    this.stopping = true;
    this.admission.close();
    const drainStarted = performance.now();
    const joined = Promise.all([...this.workers.values()]);
    let timer: ReturnType<typeof setTimeout> | undefined;
    const cutoff = new Promise<"cutoff">((resolve) => {
      timer = setTimeout(
        () => resolve("cutoff"),
        Math.max(0, drainDeadline.getTime() - Date.now()),
      );
    });
    const result = await Promise.race([joined, cutoff]);
    if (timer !== undefined) clearTimeout(timer);
    try { this.metrics.operations.observeShutdown("shutdown_drain", result === "cutoff" ? "timeout" : "success", (performance.now()-drainStarted)/1000, this.options.logger); } catch { }
    if (result === "cutoff") {
      const joinStarted = performance.now();
      for (const controller of this.workers.keys())
        controller.abort(new Error("Provider process draining"));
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
        closeStreams?.();
        await joined;
        try { this.metrics.operations.observeShutdown("shutdown_cancel_join", "timeout", (performance.now()-joinStarted)/1000, this.options.logger); } catch { }
        throw new Error(
          "Provider workers did not join before shutdown deadline",
        );
      }
      try { this.metrics.operations.observeShutdown("shutdown_cancel_join", "success", (performance.now()-joinStarted)/1000, this.options.logger); } catch { }
    }
  }

  metricsText(): string {
    return this.metrics.render({ ready: this.options.ready() });
  }

  ownMetricsText(): string {
    return this.metrics.renderOwn({ ready: this.options.ready() });
  }

  operationSamples(): MetricSample[] {
    return this.metrics.operations.collect();
  }

  private async authorize(metadata: Metadata, method: string): Promise<RuntimeCaller> {
    const caller = await this.options.authenticator.authenticate({ metadata, method });
    if (!caller.ok) {
      throw new GrpcStatusError(caller.code === "Unauthenticated" ? status.UNAUTHENTICATED : status.PERMISSION_DENIED, caller.message);
    }
    return caller;
  }

  private ensureReady(): void {
    if (this.stopping || !this.options.ready()) {
      throw new GrpcStatusError(status.UNAVAILABLE, "gateway service not ready");
    }
  }

  private providerStreamTimeouts(overallTimeoutMs: number): ResolvedProviderStreamTimeoutOptions {
    return {
      firstByteTimeoutMs: providerTimeoutMs(
        this.options.providerStreamTimeouts?.firstByteTimeoutMs,
        DefaultProviderStreamLimits.firstEventMs,
        overallTimeoutMs,
      ),
      interChunkTimeoutMs: providerTimeoutMs(
        this.options.providerStreamTimeouts?.interChunkTimeoutMs,
        ProviderInterEventTimeoutMs,
        overallTimeoutMs,
      ),
      semanticProgressTimeoutMs: providerTimeoutMs(
        this.options.providerStreamTimeouts?.semanticProgressTimeoutMs,
        DefaultProviderStreamLimits.progressMs,
        overallTimeoutMs,
      ),
    };
  }

  private async *streamProviderAttempts(
    request: ProviderRequest,
    runtimeId: string,
    abortSignal: AbortSignal,
    providerDeadline: number,
    assembler: ProviderBlockAssembler,
    abortOnTimeout: (timeout: ProviderTimeoutObservation) => void,
    recordFailureOrigin: (origin: "http_rejection" | "transport_failure") => void,
    recordGatewayRefusal: (reason: string | Error) => void,
    recordRejectionCause: (cause: ProviderRejectionCause | undefined) => void,
  ): AsyncGenerator<ProviderStreamEvent> {
    const overallExpired = (lastEventAt?: number, lastEventKind?: string): void => {
      abortOnTimeout({ ...overallExpiry(request, providerDeadline), ...lastEventObservation(lastEventAt, lastEventKind) });
    };
    const refusal = (error: ProviderErrorInput, cause?: unknown) => {
      if (error.message !== undefined) recordGatewayRefusal(cause === undefined ? error.message : new Error(error.message.replace(/\.$/, ""), { cause }));
      return providerErrorEvent(error.code === "credential_unavailable" ? { ...error, message: error.code } : error);
    };
    const model = request.model;
    const catalogEntry = model === undefined ? undefined : lookupGatewayModel(model.providerId, model.modelId);
    if (catalogEntry === undefined) {
      yield* assembler.accept(refusal(catalogUnavailableError()));
      return;
    }
    const settledMedia = await withinProviderDeadline(
      this.settleMedia(
        request,
        runtimeId,
        catalogEntry,
        abortSignal,
        Date.now() + Math.max(0, providerDeadline - performance.now()),
      ),
      abortSignal,
      providerDeadline,
      overallExpired,
    );
    if (!settledMedia.ok) {
      yield* assembler.accept(refusal(settledMedia.error, settledMedia.cause));
      return;
    }
    const attemptedPlatformKeyIds = new Set<string>();
    let platformAttempts = 0;
    let lastPlatformProviderError: ProviderErrorInput | undefined;
    let lastPlatformFailureAction: ProviderFailureClassification["action"] | undefined;
    let lastPlatformFailureOrigin: "http_rejection" | "transport_failure" | undefined;
    while (true) {
      const credential = await withinProviderDeadline(
        this.resolveCredential(request, attemptedPlatformKeyIds, lastPlatformProviderError, lastPlatformFailureAction),
        abortSignal,
        providerDeadline,
        overallExpired,
      );
      if (!credential.ok) {
        if (lastPlatformProviderError !== undefined && lastPlatformFailureOrigin !== undefined) {
          recordFailureOrigin(lastPlatformFailureOrigin);
        }
        yield* assembler.accept(lastPlatformProviderError === undefined ? refusal(credential.error, credential.cause) : providerErrorEvent(credential.error));
        return;
      }
      const resolvedCredential = credential.credential;
      let emitted = false;
      let lastEventAt: number | undefined;
      let lastEventKind: string | undefined;
      let lastTransportActivityAt = Date.now();
      const dispatchedAt = this.clock();
      let firstFragmentAt: number | undefined;
      let firstFragmentKind: ProviderContentKind = "none";
      let lastFragmentAt: number | undefined;
      let firstCompleteAt: number | undefined;
      let reportedUsage: RequestUsage | undefined;
      let attemptOutcome: ProviderStageOutcome = "cancelled";
      try {
        const providerEvents = controlProviderStream(this.providerStreamer.stream({
          request,
          abortSignal,
          credential: resolvedCredential,
          resolvedMedia: settledMedia.media,
          onTransportActivity: () => {
            lastTransportActivityAt = Date.now();
          },
        }), {
          abortSignal,
          abortOnTimeout: (expiry) => {
            if (expiry.kind === "overall_timeout") {
              overallExpired(lastEventAt, lastEventKind);
              return;
            }
            abortOnTimeout({ ...expiry, ...lastEventObservation(lastEventAt, lastEventKind) });
          },
          ...this.providerStreamTimeouts(providerDeadlineRemainingMs(providerDeadline)),
          overallTimeoutMs: providerDeadlineRemainingMs(providerDeadline),
          isSemanticProgress: isProviderSemanticProgress,
          joinIteratorReturn: this.providerStreamer.joinIteratorReturn===true,
          transportActivityAt: () => lastTransportActivityAt,
        });
        for await (const event of providerEvents) {
          const eventValidation = validateNormalizedProviderEvent(event);
          if (!eventValidation) {
            throw new GrpcStatusError(status.INTERNAL, "gateway provider stream contract violation");
          }
          emitted = true;
          const fragmentKind = normalizedContentKind(event);
          if (fragmentKind !== "none") {
            lastFragmentAt = this.clock();
            if (firstFragmentAt === undefined) {
              firstFragmentAt = lastFragmentAt;
              firstFragmentKind = fragmentKind;
            }
          }
          if (event.providerError !== undefined) attemptOutcome = "error";
          else if (event.finish !== undefined) {
            attemptOutcome = "success";
            reportedUsage = event.finish.usage;
          }
          lastEventAt = performance.now();
          lastEventKind = boundedProviderEventKind(event.type);
          for(const frame of assembler.accept(event)) {
            if(frame.textComplete!==undefined || frame.reasoningComplete!==undefined || frame.toolCallComplete!==undefined){
              const completedAt = this.clock();
              this.completeFrameTimes.set(frame,{completedAt,encodedBytes:ProviderStreamFrame.encode(frame).finish().byteLength});
              firstCompleteAt ??= completedAt;
            }
            yield frame;
          }
        }
        assembler.assertComplete("eof");
        return;
      } catch (error) {
        attemptOutcome = abortSignal.aborted ? "cancelled" : "error";
        const rejectionCause = rejectionCauseOf(error);
        recordRejectionCause(rejectionCause);
        this.recordProviderRejection(catalogEntry, rejectionCause);
        if (assembler.isTerminal) throw new GrpcStatusError(status.INTERNAL, "gateway provider stream failed after terminal");
        if (error instanceof GrpcStatusError) {
          throw error;
        }
        if (error instanceof ProviderAssemblyLimitError) {
          yield* assembler.accept(refusal({code:"provider_stream_limit_exceeded",message:"Provider output exceeded Gateway resource limits.",retryable:false,fatal:true,statusCode:413}));
          return;
        }
        if (error instanceof ProviderRequestLoweringError) {
          yield* assembler.accept(refusal(error.providerError, error.cause));
          return;
        }
        const providerKeyFailure = error instanceof ProviderKeyFailureError
          ? error
          : resolvedCredential?.source === "platform" && !emitted
            ? (() => {
                const input = providerAttemptFailureInput(error);
                return new ProviderKeyFailureError(
                  classifyProviderFailure(resolvedCredential.providerId, input),
                  input.networkError === true || input.timeout === true || input.statusCode === undefined
                    ? "transport_failure"
                    : "http_rejection",
                );
              })()
            : undefined;
        const capturedSemanticSignal = providerKeyFailure?.classification.semanticSignal === "deepseek_insufficient_balance";
        if (error instanceof ProviderStreamTimeoutError) {
          recordGatewayRefusal(error);
          yield* assembler.accept(providerErrorEvent(classifyProviderStreamError(error)));
          return;
        }
        if (providerKeyFailure?.origin === "transport_failure" && !capturedSemanticSignal) {
          recordFailureOrigin("transport_failure");
          yield* assembler.accept(providerErrorEvent(classifyProviderStreamError(error)));
          return;
        }
        if (providerKeyFailure === undefined) {
          if (error instanceof ProviderIncompleteStreamError) {
            logProviderStreamIncomplete(this.options.logger, request, error);
          }
          recordFailureOrigin("transport_failure");
          yield* assembler.accept(providerErrorEvent(classifyProviderStreamError(error)));
          return;
        }
        if (resolvedCredential?.source === "session") {
          recordFailureOrigin(providerKeyFailure.origin);
          yield* assembler.accept(providerErrorEvent(sessionProviderError(providerKeyFailure.classification)));
          return;
        }
        if (resolvedCredential?.source !== "platform") {
          recordFailureOrigin(providerKeyFailure.origin);
          yield* assembler.accept(providerErrorEvent(
            providerKeyFailure.classification.action === "quarantine"
              ? platformCredentialPoolUnavailableError(providerKeyFailure.classification.providerError.statusCode)
              : providerKeyFailure.classification.providerError,
          ));
          return;
        }
        const platformKeyId = resolvedCredential.platformKey.keyId;
        this.options.credentialResolver?.recordPlatformFailure(platformKeyId, providerKeyFailure.classification);
        if (emitted) {
          recordFailureOrigin(providerKeyFailure.origin);
          yield* assembler.accept(providerErrorEvent(
            providerKeyFailure.classification.action === "quarantine"
              ? platformCredentialPoolUnavailableError(providerKeyFailure.classification.providerError.statusCode)
              : providerKeyFailure.classification.providerError,
          ));
          return;
        }
        attemptedPlatformKeyIds.add(platformKeyId);
        platformAttempts += 1;
        lastPlatformProviderError = providerKeyFailure.classification.providerError;
        lastPlatformFailureAction = providerKeyFailure.classification.action;
        lastPlatformFailureOrigin = providerKeyFailure.origin;
        if (providerKeyFailure.classification.action === "fail-fast") {
          recordFailureOrigin(providerKeyFailure.origin);
          yield* assembler.accept(providerErrorEvent(providerKeyFailure.classification.providerError));
          return;
        }
        if (platformAttempts >= PlatformKeyPoolConstants.maxKeySwitchesPerTurn) {
          recordFailureOrigin(providerKeyFailure.origin);
          yield* assembler.accept(providerErrorEvent(
            providerKeyFailure.classification.action === "quarantine"
              ? platformCredentialPoolUnavailableError(providerKeyFailure.classification.providerError.statusCode)
              : providerKeyFailure.classification.providerError,
          ));
          return;
        }
      } finally {
        if (abortSignal.aborted) attemptOutcome = "cancelled";
        const finishedAt = this.clock();
        this.observeStage({stage:"provider_first_fragment",outcome:attemptOutcome,durationMs:(firstFragmentAt ?? finishedAt)-dispatchedAt});
        this.observeStage({stage:"provider_first_complete",outcome:attemptOutcome,durationMs:(firstCompleteAt ?? finishedAt)-(firstFragmentAt ?? dispatchedAt)});
        this.observeProviderStream({
          provider: catalogEntry.providerId,
          model: catalogEntry.modelId,
          outcome: attemptOutcome === "success" ? "ok" : attemptOutcome,
          dispatchedAt,
          endedAt: finishedAt,
          firstFragment: firstFragmentAt === undefined || firstFragmentKind === "none" ? undefined : { at: firstFragmentAt, kind: firstFragmentKind === "tool" ? "tool_call" : firstFragmentKind },
          lastFragmentAt,
          usage: reportedUsage === undefined ? undefined : { inputTokens: reportedUsage.inputTotalTokens, outputTokens: reportedUsage.outputTotalTokens, cachedTokens: reportedUsage.inputCacheReadTokens },
        });
      }
    }
  }

  private async resolveCredential(
    request: Pick<ProviderRequest, "workspaceId" | "sessionId" | "requestKind" | "model">,
    attemptedPlatformKeyIds: ReadonlySet<string>,
    lastPlatformProviderError: ProviderErrorInput | undefined,
    lastPlatformFailureAction: ProviderFailureClassification["action"] | undefined,
    onlyForLimits = false,
  ): Promise<{ readonly ok: true; readonly credential: ResolvedProviderCredential | undefined } | { readonly ok: false; readonly error: ProviderErrorInput; readonly cause?: unknown }> {
    if (this.options.credentialResolver === undefined) {
      return { ok: true, credential: undefined };
    }
    const resolved = await this.options.credentialResolver.resolve(request, {
      excludedPlatformKeyIds: attemptedPlatformKeyIds,
      onlyForLimits,
    });
    if (resolved.ok) {
      return resolved;
    }
    if (resolved.error.code === "platform_keys_exhausted") {
      return {
        ok: false,
        error: lastPlatformProviderError !== undefined && lastPlatformFailureAction !== "quarantine"
          ? lastPlatformProviderError
          : platformCredentialPoolUnavailableError(lastPlatformProviderError?.statusCode ?? resolved.error.statusCode),
      };
    }
    return resolved;
  }

  private async settleMedia(
    request: ProviderRequest,
    runtimeId: string,
    catalogEntry: GatewayModelCatalogEntry,
    abortSignal: AbortSignal,
    deadline: number,
  ): Promise<
    | { readonly ok: true; readonly media: readonly ResolvedRequestMedia[] }
    | { readonly ok: false; readonly error: ProviderErrorInput; readonly cause?: unknown }
  > {
    if (providerRequestMediaRefs(request.context).length === 0) {
      return { ok: true, media: [] };
    }
    const rules = lookupGatewayProviderRules(catalogEntry.providerId, catalogEntry.modelId);
    if (rules === undefined) {
      return { ok: true, media: [] };
    }
    const source = this.options.mediaSource;
    if (source === undefined) {
      return { ok: false, error: attachmentUnavailableProviderError() };
    }
    try {
      const media = await settleRequestMedia(
        request,
        {
          providerId: catalogEntry.providerId,
          modelId: catalogEntry.modelId,
          supportedMedia: rules.supportedMedia,
          imageCountLimit: catalogEntry.imageCountLimit,
          imagePixelRule: catalogEntry.imagePixelRule,
          pdfPageLimit: catalogEntry.pdfPageLimit,
          budget: this.options.mediaBudget ?? {
            triggerBytes: DefaultRequestMediaTriggerBytes,
            targetBytes: DefaultRequestMediaTargetBytes,
          },
        },
        (reference) => source.fetch({
          request,
          runtimeId,
          attachmentRef: reference.attachmentRef,
          abortSignal,
          deadline,
        }),
      );
      return { ok: true, media };
    } catch (error) {
      return { ok: false, error: attachmentUnavailableProviderError(), cause: error };
    }
  }

  private observeProviderStream(sample: ProviderStreamSample): void {
    try { this.metrics.observeProviderStream(sample); } catch { }
  }

  private recordProviderRejection(entry: GatewayModelCatalogEntry, cause: ProviderRejectionCause | undefined): void {
    try {
      if (cause !== undefined) this.metrics.recordProviderRejection(entry.providerId, cause);
    } catch { }
  }
}

function catalogUnavailableError(): ProviderErrorInput {
  return {
    code: "provider_unavailable",
    message: "Provider model is not approved by the Gateway catalog.",
    retryable: false,
    fatal: true,
    statusCode: 503,
  };
}

const TurnRefusalMessages: Readonly<Record<Exclude<TurnRefusal, "cancelled">, string>> = {
  overflow: "Gateway provider capacity is exhausted.",
  timed_out: "The turn waited too long for Gateway provider capacity.",
  binding_expired: "The turn's binding token expired while it waited for Gateway provider capacity.",
  shutdown_drained: "The Gateway stopped while the turn waited for provider capacity.",
};

function turnRefusalError(refusal: TurnRefusal): ProviderErrorInput & { readonly code: string; readonly message: string } {
  if (refusal === "cancelled") {
    return { code: "provider_cancelled", message: "Provider request was cancelled.", retryable: false, fatal: false, statusCode: 499 };
  }
  return { code: "provider_unavailable", message: TurnRefusalMessages[refusal], retryable: true, fatal: false, statusCode: 503 };
}

function platformCredentialPoolUnavailableError(statusCode: number | undefined): ProviderErrorInput {
  return {
    code: "provider_unavailable",
    message: "Provider is unavailable.",
    retryable: false,
    fatal: false,
    ...(statusCode === undefined ? {} : { statusCode }),
  };
}

const SessionCredentialMessages = {
  auth_rejected: "The provider rejected the Session's credential.",
  quota_exhausted: "The provider account of the Session's credential has no quota or credit left.",
  plan_required: "The plan of the Session's provider account does not include this model or feature.",
} as const;

function sessionProviderError(classification: ProviderFailureClassification): ProviderErrorInput {
  const { statusCode } = classification.providerError;
  const cause = providerRejectionCause(statusCode, classification.accountCause);
  if (cause === undefined || cause === "rate_limited" || cause === "overloaded") return classification.providerError;
  return {
    code: "credential_required",
    message: SessionCredentialMessages[cause],
    retryable: false,
    fatal: true,
    ...(statusCode === undefined ? {} : { statusCode }),
  };
}

function rejectionCauseOf(error: unknown): ProviderRejectionCause | undefined {
  if (!(error instanceof ProviderKeyFailureError)) return providerRejectionCause(providerAttemptFailureInput(error).statusCode);
  const { classification, origin } = error;
  return origin === "http_rejection" || classification.semanticSignal !== undefined
    ? providerRejectionCause(classification.providerError.statusCode, classification.accountCause)
    : undefined;
}

interface ProviderTimeoutObservation extends ProviderStreamExpiry {
  readonly interEventGapMs?: number | undefined;
  readonly lastEventKind?: string | undefined;
}

function overallExpiry(request: ProviderRequest, deadline: number): ProviderStreamExpiry {
  const budgetMs = request.limits!.timeoutMs;
  return { kind: "overall_timeout", budgetMs, spentMs: budgetMs - (deadline - performance.now()) };
}

function lastEventObservation(at: number | undefined, kind: string | undefined): Pick<ProviderTimeoutObservation, "interEventGapMs" | "lastEventKind"> {
  return at === undefined ? {} : { interEventGapMs: performance.now() - at, lastEventKind: kind };
}

function logGatewayProviderTimeout(
  logger: GatewayLogger,
  request: ProviderRequest,
  timeout: ProviderTimeoutObservation & {
    readonly elapsedMs: number;
  },
): void {
  const kind = timeout.kind === "first_byte_timeout"
    ? "first_event"
    : timeout.kind === "inter_chunk_timeout"
      ? "inter_event"
      : timeout.kind === "semantic_progress_timeout"
        ? "semantic_progress"
        : "overall";
  const semanticProgressExpired = timeout.kind === "semantic_progress_timeout";
  try {
    logger.error({
      event: "gateway_provider_timeout",
      "event.kind": "gateway_provider_timeout",
      operation: "StreamProviderRequest",
      component: "gateway",
      ...safeRequestIdentity(request),
      "timeout.kind": kind,
      "timeout.budget_ms": Math.round(timeout.budgetMs),
      "timeout.spent_ms": Math.round(timeout.spentMs),
      "timeout.elapsed_ms": Math.max(0, Math.round(timeout.elapsedMs)),
      ...(timeout.interEventGapMs === undefined ? {} : {
        "timeout.inter_event_gap_ms": Math.max(0, Math.round(timeout.interEventGapMs)),
      }),
      ...(timeout.lastEventKind === undefined ? {} : { "stream.last_event.kind": timeout.lastEventKind }),
      ...semanticErrorFields({
        errorCode: semanticProgressExpired ? "provider_stream_error" : "provider_timeout",
        cause: causeOf(`the provider stream passed its ${kind} deadline`),
      }),
    });
  } catch {
  }
}

function boundedProviderEventKind(type: NormalizedProviderEventType): string {
  switch (type) {
    case NormalizedProviderEventType.TextStart: return "text_start";
    case NormalizedProviderEventType.TextDelta: return "text_delta";
    case NormalizedProviderEventType.TextEnd: return "text_end";
    case NormalizedProviderEventType.ReasoningStart: return "reasoning_start";
    case NormalizedProviderEventType.ReasoningDelta: return "reasoning_delta";
    case NormalizedProviderEventType.ReasoningEnd: return "reasoning_end";
    case NormalizedProviderEventType.ToolInputStart: return "tool_input_start";
    case NormalizedProviderEventType.ToolInputDelta: return "tool_input_delta";
    case NormalizedProviderEventType.ToolInputEnd: return "tool_input_end";
    case NormalizedProviderEventType.ToolCall: return "tool_call";
    case NormalizedProviderEventType.Finish: return "finish";
    case NormalizedProviderEventType.ProviderError: return "provider_error";
    default: return "unknown";
  }
}

function safeRequestIdentity(request: ProviderRequest): Partial<{
  readonly "workspace.id": string;
  readonly "session.id": string;
  readonly "thread.id": string;
  readonly "request.id": string;
  readonly "model_request.id": string;
  readonly "provider.id": string;
  readonly "model.id": string;
}> {
  const bounded = (value: string): string | undefined =>
    value.length > 0 && new TextEncoder().encode(value).byteLength <= MaxIdBytes ? value : undefined;
  const workspaceId = bounded(request.workspaceId);
  const sessionId = bounded(request.sessionId);
  const threadId = bounded(request.sessionThreadId);
  const requestId = bounded(request.requestId);
  const modelRequestId = bounded(request.modelRequestId);
  const providerId = bounded(request.model?.providerId ?? "");
  const modelId = bounded(request.model?.modelId ?? "");
  return {
    ...(workspaceId !== undefined ? { "workspace.id": workspaceId } : {}),
    ...(sessionId !== undefined ? { "session.id": sessionId } : {}),
    ...(threadId !== undefined ? { "thread.id": threadId } : {}),
    ...(requestId !== undefined ? { "request.id": requestId } : {}),
    ...(modelRequestId !== undefined ? { "model_request.id": modelRequestId } : {}),
    ...(providerId !== undefined ? { "provider.id": providerId } : {}),
    ...(modelId !== undefined ? { "model.id": modelId } : {}),
  };
}

function providerFailureCause(statusCode: number | undefined, origin: "http_rejection" | "transport_failure" | undefined, gatewayStatement: string | Error): FailureCause {
  if (origin === "http_rejection") return causeOf(`the model backend rejected the request${statusCode === undefined ? "" : ` with HTTP ${statusCode}`}`);
  if (origin === "transport_failure") return causeOf("the connection to the model backend failed");
  return causeOf(gatewayStatement);
}

function providerLogErrorCode(value: string | undefined): string {
  const declared = providerGatewayDeclarations.events.provider_request_streamed_failed?.errors ?? {};
  return value !== undefined && Object.hasOwn(declared, value) ? value : "provider_error";
}

function boundedProviderStatusCode(value: number | undefined): number | undefined {
  return Number.isInteger(value) && value !== undefined && value >= 100 && value <= 599
    ? value
    : undefined;
}

function providerAttemptFailureInput(error: unknown): Parameters<typeof classifyProviderFailure>[1] {
  if (error instanceof DOMException && error.name === "AbortError") {
    return { networkError: true };
  }
  if (error instanceof TypeError) {
    return { networkError: true };
  }
  const record = typeof error === "object" && error !== null ? error as Record<string, unknown> : {};
  return {
    statusCode: typeof record.statusCode === "number" ? record.statusCode : undefined,
    body: record.data ?? record.responseBody ?? record.body,
    headers: providerAttemptHeaders(record.responseHeaders ?? record.headers),
    networkError: record.networkError === true,
    timeout: record.timeout === true,
  };
}

function providerAttemptHeaders(value: unknown): Readonly<Record<string, string | undefined>> | undefined {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return undefined;
  }
  return Object.fromEntries(
    Object.entries(value as Record<string, unknown>)
      .filter((entry): entry is [string, string] => typeof entry[1] === "string")
      .map(([key, headerValue]) => [key.toLowerCase(), headerValue]),
  );
}

function logProviderStreamIncomplete(
  logger: GatewayLogger,
  request: ProviderRequest,
  error: ProviderIncompleteStreamError,
): void {
  try {
    logger.error({
      event: "provider_stream_incomplete",
      "event.kind": "provider_stream_incomplete",
      operation: "StreamProviderRequest",
      component: "gateway",
      ...safeRequestIdentity(request),
      "stream.terminal_category": error.category,
      "stream.open_text_count": error.counts.text,
      "stream.open_reasoning_count": error.counts.reasoning,
      "stream.open_tool_input_count": error.counts.toolInput,
      ...semanticErrorFields({ errorCode: "provider_stream_incomplete", cause: causeOf(error) }),
    });
  } catch {
  }
}

export interface ProviderRequestArrival {
  readonly abortSignal?: AbortSignal | undefined;
  readonly requestBytes?: number | undefined;
}

export interface ProviderRequestStreamer {
  readonly joinIteratorReturn?: true;
  readonly stream: (input: ProviderRequestStreamInput) => AsyncIterable<NormalizedProviderEvent>;
}

export interface ProviderRequestStreamInput {
  readonly request: ProviderRequest;
  readonly abortSignal?: AbortSignal | undefined;
  readonly credential?: ResolvedProviderCredential | undefined;
  readonly resolvedMedia?: readonly ResolvedRequestMedia[] | undefined;
  readonly onTransportActivity?: (() => void) | undefined;
}

export interface ProviderStreamTimeoutOptions {
  readonly firstByteTimeoutMs?: number | undefined;
  readonly interChunkTimeoutMs?: number | undefined;
  readonly semanticProgressTimeoutMs?: number | undefined;
}

interface ResolvedProviderStreamTimeoutOptions {
  readonly firstByteTimeoutMs: number;
  readonly interChunkTimeoutMs: number;
  readonly semanticProgressTimeoutMs: number;
}

class CatalogGatedProviderStreamer implements ProviderRequestStreamer {
  async *stream(input: ProviderRequestStreamInput): AsyncGenerator<NormalizedProviderEvent> {
    input.abortSignal?.throwIfAborted();
    const model = input.request.model;
    const entry = model === undefined ? undefined : lookupGatewayModel(model.providerId, model.modelId);
    const message = entry === undefined
      ? "Provider model is not approved by the Gateway catalog."
      : "Provider Gateway streamer is not configured.";
    yield providerErrorEvent({
      code: "provider_unavailable",
      message,
      retryable: false,
      fatal: true,
      statusCode: 503,
    });
  }
}

const ProviderInterEventTimeoutMs = 30_000;

function isProviderSemanticProgress(value: unknown): boolean {
  const event = value as NormalizedProviderEvent;
  switch (event.type) {
    case NormalizedProviderEventType.TextDelta:
      return (event.text?.text.length ?? 0) > 0;
    case NormalizedProviderEventType.ReasoningDelta:
      return (event.reasoning?.text.length ?? 0) > 0;
    case NormalizedProviderEventType.ToolInputDelta:
      return (event.toolInput?.text.length ?? 0) > 0;
    case NormalizedProviderEventType.ToolCall:
      return true;
    default:
      return false;
  }
}

function attachmentUnavailableProviderError(): ProviderErrorInput {
  return {
    code: "attachment_unavailable",
    message: "Attachment bytes are not available to the provider request.",
    retryable: true,
    fatal: false,
    statusCode: 503,
  };
}

function providerTimeoutMs(value: number | undefined, fallback: number, overallTimeoutMs: number): number {
  if (value !== undefined && Number.isInteger(value) && value > 0) {
    return Math.min(value, overallTimeoutMs);
  }
  return Math.min(fallback, overallTimeoutMs);
}

function providerDeadlineRemainingMs(deadline: number): number {
  return Math.max(1, Math.ceil(deadline - performance.now()));
}

async function withinProviderDeadline<T>(
  operation: Promise<T>,
  abortSignal: AbortSignal,
  deadline: number,
  abortOnTimeout: () => void,
): Promise<T> {
  abortSignal.throwIfAborted();
  let timeoutHandle: ReturnType<typeof setTimeout> | undefined;
  let abortListener: (() => void) | undefined;
  const timeout = new Promise<never>((_resolve, reject) => {
    timeoutHandle = setTimeout(() => {
      reject(new ProviderStreamTimeoutError("overall_timeout"));
      abortOnTimeout();
    }, providerDeadlineRemainingMs(deadline));
  });
  const aborted = new Promise<never>((_resolve, reject) => {
    abortListener = () => reject(providerAbortError(abortSignal));
    abortSignal.addEventListener("abort", abortListener, { once: true });
  });
  try {
    return await Promise.race([operation, timeout, aborted]);
  } finally {
    if (timeoutHandle !== undefined) {
      clearTimeout(timeoutHandle);
    }
    if (abortListener !== undefined) {
      abortSignal.removeEventListener("abort", abortListener);
    }
  }
}

function providerAbortError(signal: AbortSignal): DOMException {
  return signal.reason instanceof DOMException && signal.reason.name === "AbortError"
    ? signal.reason
    : new DOMException("Provider request cancelled.", "AbortError");
}

function normalizedContentKind(event: NormalizedProviderEvent): ProviderContentKind {
  if (event.text !== undefined) return "text";
  if (event.reasoning !== undefined) return "reasoning";
  if (event.toolInput !== undefined || event.toolCall !== undefined) return "tool";
  return "none";
}
