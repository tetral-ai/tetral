import { completeServiceColdStart, diagnosticMetricsText, endServiceColdStartPhase } from "@tetral/ts-observability";

import { RoleTokenVerifier } from "@tetral/gateway-protocol/src/role-token.js";
import { createRuntimeBindingTokenVerifier } from "@tetral/gateway-protocol/src/binding-token.js";
import { createGatewayGrpcServer } from "./grpc-server.js";
import { createGatewayHttpServer } from "./http-server.js";
import { logWorkloadStarted, startupFailureLogRecord } from "./logger.js";
import { ProviderGatewayServiceShell } from "./service.js";
import type { ProviderAssemblyBounds, ProviderAssemblyResources } from "./providers/block-assembler.js";
import type { GatewayGrpcServer } from "./grpc-server.js";
import type { GatewayHttpServer } from "./http-server.js";
import type { ProviderGatewayConfig } from "./config.js";
import type { GatewayLogger } from "./logger.js";
import type { ProviderCredentialResolver } from "./providers/credentials.js";
import type { ProviderAttachmentResolver, ProviderRequestStreamer } from "./service.js";
import type { PreviewRequestProducer } from "./providers/preview-publisher.js";
import type { ProviderRequest } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";

const GatewayMethods: ReadonlySet<string> = new Set(["/tetral.provider_gateway.v1.ProviderGatewayService/StreamProviderRequest"]);

export interface ProviderGatewayAppOptions {
  readonly config: ProviderGatewayConfig;
  readonly logger: GatewayLogger;
  readonly credentialResolver?: ProviderCredentialResolver | undefined;
  readonly attachmentResolver?: ProviderAttachmentResolver | undefined;
  readonly providerStreamer?: ProviderRequestStreamer | undefined;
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
  readonly health: () => { readonly ok: true };
  readonly ready: () => { readonly ready: boolean };
  readonly start: () => Promise<{
    readonly grpcPort: number;
    readonly httpUrl: URL;
  }>;
  readonly shutdown: (deadline?: Date, drainDeadline?: Date) => Promise<void>;
}

export function createProviderGatewayApp(options: ProviderGatewayAppOptions): ProviderGatewayApp {
  let readyFlag = false;
  let grpcServer: GatewayGrpcServer | undefined;
  let httpServer: GatewayHttpServer | undefined;
  let boundGrpcPort: number | undefined;
  const roles = new RoleTokenVerifier(options.config.rolePublicKey);
  const service = new ProviderGatewayServiceShell({
    logger: options.logger,
    ready: () => readyFlag,
    runtimeBindingTokenVerifier: createRuntimeBindingTokenVerifier({
      hmacKey: options.config.runtimeBindingTokenHMACKey,
    }),
    credentialResolver: options.credentialResolver,
    attachmentResolver: options.attachmentResolver,
    providerStreamer: options.providerStreamer,
    maxConcurrentTurns: options.config.maxConcurrentTurns,
    ...(options.assemblyBounds === undefined ? {} : {assemblyBounds:options.assemblyBounds}),
    ...(options.previewPublisher === undefined ? {} : {previewProducerFactory:(request:ProviderRequest)=>options.previewPublisher!.createProducer(request)}),
    ...(options.observeAssemblyResources === undefined ? {} : {observeAssemblyResources:options.observeAssemblyResources}),
    authenticator: {
      authenticate: async ({ metadata, method }) => roles.runtimeCaller(metadata, method, GatewayMethods),
    },
  });
  const state = {
    health: () => ({ ok: true as const }),
    ready: () => ({ ready: readyFlag }),
    metricsText: () => service.metricsText() + (options.previewPublisher?.metrics.render() ?? "") + diagnosticMetricsText(options.logger),
  };
  return {
    service,
    health: state.health,
    ready: state.ready,
    start: async () => {
      let causeCategory: "dependency_readiness" | "listener" = "dependency_readiness";
      try {
        await options.bootstrap?.();
        await options.previewPublisher?.start();
        endServiceColdStartPhase("dependencies");
        causeCategory = "listener";
        grpcServer = createGatewayGrpcServer(service);
        boundGrpcPort = await grpcServer.bind(options.config.grpcBindAddress);
        httpServer = createGatewayHttpServer(options.config.httpBindAddress, state);
        readyFlag = true;
        completeServiceColdStart();
        logWorkloadStarted(options.logger);
      } catch (error) {
        readyFlag = false;
        try { options.logger.error(startupFailureLogRecord({
          kind: "startup_error",
          message: "gateway service startup failed",
          error,
          causeCategory,
        })); } catch {}
        throw new Error("gateway service startup failed");
      }
      if (boundGrpcPort === undefined || httpServer === undefined) {
        throw new Error("gateway service startup failed");
      }
      return { grpcPort: boundGrpcPort, httpUrl: httpServer.url };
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
      readyFlag = false;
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
        await httpServer?.stop();
      } catch (error) {
        if (!failed) firstFailure = error;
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
