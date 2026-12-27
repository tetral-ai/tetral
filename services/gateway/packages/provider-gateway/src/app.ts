import type { MetricSample } from "@tetral/ts-observability";
import { RoleTokenVerifier } from "@tetral/gateway-protocol/src/role-token.js";
import { createRuntimeBindingTokenVerifier } from "@tetral/gateway-protocol/src/binding-token.js";
import { createGatewayGrpcServer } from "./grpc-server.js";
import { startupFailureLogRecord } from "./logger.js";
import { ProviderGatewayServiceShell } from "./service.js";
import type { ProviderAssemblyBounds, ProviderAssemblyResources } from "./providers/block-assembler.js";
import type { GatewayGrpcServer } from "./grpc-server.js";
import type { ProviderGatewayConfig } from "./config.js";
import type { GatewayLogger } from "./logger.js";
import type { ProviderCredentialResolver } from "./providers/credentials.js";
import type { ProviderRequestStreamer } from "./service.js";
import type { RequestMediaSource } from "./media.js";
import type { PreviewRequestProducer } from "./providers/preview-publisher.js";
import type { ProviderRequest } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";

const GatewayMethods: ReadonlySet<string> = new Set([
  "/tetral.provider_gateway.v1.ProviderGatewayService/StreamProviderRequest",
  "/tetral.provider_gateway.v1.ProviderGatewayService/DescribeModelLimits",
]);

export interface ProviderGatewayAppOptions {
  readonly config: ProviderGatewayConfig;
  readonly logger: GatewayLogger;
  readonly credentialResolver?: ProviderCredentialResolver | undefined;
  readonly mediaSource?: RequestMediaSource | undefined;
  readonly providerStreamer?: ProviderRequestStreamer | undefined;
  readonly ready: () => boolean;
  readonly bootstrap?: () => Promise<void>;
  readonly assemblyBounds?: ProviderAssemblyBounds;
  readonly previewPublisher?: {
    start(): void | Promise<void>;
    close(): Promise<void>;
    createProducer(request: ProviderRequest): PreviewRequestProducer;
    metrics: { render(): string };
  };
  readonly observeAssemblyResources?: (resources:ProviderAssemblyResources,requestId:string)=>void;
}

export interface ProviderGatewayApp {
  readonly service: ProviderGatewayServiceShell;
  readonly ownMetricsText: () => string;
  readonly operationSamples: () => MetricSample[];
  readonly start: () => Promise<{ readonly grpcPort: number }>;
  readonly shutdown: (deadline?: Date, drainDeadline?: Date) => Promise<void>;
}

export function createProviderGatewayApp(options: ProviderGatewayAppOptions): ProviderGatewayApp {
  let stopped = false;
  let grpcServer: GatewayGrpcServer | undefined;
  const roles = new RoleTokenVerifier(options.config.rolePublicKey);
  const service = new ProviderGatewayServiceShell({
    logger: options.logger,
    ready: () => !stopped && options.ready(),
    runtimeBindingTokenVerifier: createRuntimeBindingTokenVerifier({
      hmacKey: options.config.runtimeBindingTokenHMACKey,
    }),
    credentialResolver: options.credentialResolver,
    mediaSource: options.mediaSource,
    mediaBudget: {
      triggerBytes: options.config.requestMediaTriggerBytes,
      targetBytes: options.config.requestMediaTargetBytes,
    },
    providerStreamer: options.providerStreamer,
    turnAdmission: options.config.turnAdmission,
    providerStreamTimeouts: {
      firstByteTimeoutMs: options.config.streamLimits.firstEventMs,
      semanticProgressTimeoutMs: options.config.streamLimits.progressMs,
    },
    ...(options.assemblyBounds === undefined ? {} : {assemblyBounds:options.assemblyBounds}),
    ...(options.previewPublisher === undefined ? {} : {previewProducerFactory:(request:ProviderRequest)=>options.previewPublisher!.createProducer(request)}),
    ...(options.observeAssemblyResources === undefined ? {} : {observeAssemblyResources:options.observeAssemblyResources}),
    authenticator: {
      authenticate: async ({ metadata, method }) => roles.runtimeCaller(metadata, method, GatewayMethods),
    },
  });
  return {
    service,
    ownMetricsText: () => service.ownMetricsText() + (options.previewPublisher?.metrics.render() ?? ""),
    operationSamples: () => service.operationSamples(),
    start: async () => {
      let causeCategory: "dependency_readiness" | "listener" = "dependency_readiness";
      try {
        await options.bootstrap?.();
        await options.previewPublisher?.start();
        causeCategory = "listener";
        grpcServer = createGatewayGrpcServer(service);
        return { grpcPort: await grpcServer.bind(options.config.grpcBindAddress) };
      } catch (error) {
        stopped = true;
        try { options.logger.error(startupFailureLogRecord({
          kind: "startup_error",
          message: "gateway service startup failed",
          error,
          causeCategory,
        })); } catch {}
        throw new Error("gateway service startup failed");
      }
    },
    shutdown: async (
      deadline = new Date(
        Date.now() +
          options.config.drainTimeoutMs +
          options.config.cancelJoinTimeoutMs,
      ),
      drainDeadline = new Date(
        deadline.getTime() - options.config.cancelJoinTimeoutMs,
      ),
    ) => {
      stopped = true;
      let failed = false,
        firstFailure: unknown;
      const previewClose = Promise.resolve().then(() => options.previewPublisher?.close()).then(
        () => ({ ok: true as const }),
        error => ({ ok: false as const, error }),
      );
      try {
        await service.shutdown(deadline, drainDeadline, () =>
          grpcServer?.server.forceShutdown(),
        );
      } catch (error) {
        failed = true;
        firstFailure = error;
      }
      const previewResult = await previewClose;
      if (!previewResult.ok) {
        if (!failed) firstFailure = previewResult.error;
        failed = true;
      }
      try {
        await grpcServer?.shutdown(deadline);
      } catch (error) {
        if (!failed) firstFailure = error;
        failed = true;
      }
      if (failed) throw firstFailure;
    },
  };
}
