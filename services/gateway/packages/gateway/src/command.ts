import { createMcpConnectorApp } from "@tetral/mcp-connector/src/app.js";
import type { McpConnectorApp } from "@tetral/mcp-connector/src/app.js";
import { buildProviderGatewayDependencies } from "@tetral/provider-gateway/src/dependencies.js";
import type { ProviderGatewayDependencies } from "@tetral/provider-gateway/src/dependencies.js";
import { createJsonLogger, logWorkloadStarted, providerGatewayDeclarations, startupFailureLogRecord } from "@tetral/provider-gateway/src/logger.js";
import type { GatewayLogRecord, GatewayLogger } from "@tetral/provider-gateway/src/logger.js";
import { openPostgresSQLOwner } from "@tetral/ts-dbconnect";
import type { PostgresSQLOwner } from "@tetral/ts-dbconnect";
import { beginServiceColdStart, causeOf, completeServiceColdStart, createDiagnosticStreamSink, createTelemetry, diagnosticMetricsText, endServiceColdStartPhase, failServiceColdStart, failServiceColdStartAtConfig, installTelemetry, processFailureLogRecord, processShutdownFailureLogRecord, registerProcessSignalHandlers, renderMetrics, runProcessEntry, semanticErrorFields } from "@tetral/ts-observability";
import type { ExecutableProcessBoundary, ProcessFailurePhase, Telemetry } from "@tetral/ts-observability";

import { SchemaVerificationError, verifyPostgreSQLReadiness } from "../../schema/src/verify.js";
import { loadGatewayConfigFromProcessEnv } from "./config.js";
import type { GatewayConfig } from "./config.js";
import { createGatewayHttpServer } from "./http-server.js";
import type { GatewayHttpServer } from "./http-server.js";

export async function runGatewayCommand(options: { readonly processBoundary?: ExecutableProcessBoundary } = {}): Promise<void> {
  const diagnosticSink = createDiagnosticStreamSink(process.stderr);
  const flushes: (() => void)[] = [];
  const newLogger = (config?: GatewayConfig): GatewayLogger => {
    const created = createJsonLogger({
      write: (line) => diagnosticSink.write(line),
      sinkFailures: () => diagnosticSink.stats().failures,
      ...(config === undefined ? {} : { deploymentEnvironment: config.deploymentEnvironment, diagnostics: config.diagnostics, serviceVersion: config.serviceVersion }),
    });
    flushes.push(() => created.flush());
    return created;
  };
  let logger = newLogger();
  const report = (record: GatewayLogRecord): void => {
    try { logger.error(record); } catch {}
  };
  let telemetry: Telemetry | undefined;
  let restoreTelemetry: (() => void) | undefined;
  let sql: PostgresSQLOwner | undefined;
  let providerGateway: ProviderGatewayDependencies | undefined;
  let mcpConnector: McpConnectorApp | undefined;
  let httpServer: GatewayHttpServer | undefined;
  let ready = false;
  let drainTimeoutMs: number = 0, cancelJoinTimeoutMs: number = 0;
  let stopping: Promise<void> | undefined;
  const shutdown = (): Promise<void> => {
    ready = false;
    if (stopping !== undefined) return stopping;
    const drainDeadline = new Date(Date.now() + drainTimeoutMs);
    const deadline = new Date(drainDeadline.getTime() + cancelJoinTimeoutMs);
    const disarmExit = options.processBoundary?.beginShutdown(deadline.getTime(), () => report(processShutdownFailureLogRecord()));
    const steps: { readonly phase: ProcessFailurePhase; readonly close: () => unknown }[] = [
      { phase: "app", close: async () => {
        const results = await Promise.allSettled([
          providerGateway?.app.shutdown(deadline, drainDeadline),
          mcpConnector?.shutdown(deadline, drainDeadline),
        ]);
        for (const result of results) if (result.status === "rejected") throw result.reason;
      } },
      { phase: "http", close: () => httpServer?.stop() },
      { phase: "dependency", close: () => providerGateway?.close(deadline) },
      { phase: "database", close: () => sql?.close({ deadline }) },
    ];
    stopping = (async () => {
      let failed = false;
      let firstFailure: unknown;
      try {
        for (const step of steps) {
          try {
            await step.close();
          } catch (error) {
            if (!failed) firstFailure = error;
            failed = true;
            report(processFailureLogRecord(step.phase, error, true));
          }
        }
      } finally {
        disarmExit?.();
        await telemetry?.shutdown();
        restoreTelemetry?.();
        for (const flush of flushes) { try { flush(); } catch {} }
        diagnosticSink.close();
      }
      if (failed) throw firstFailure;
    })();
    return stopping;
  };
  let phase: ProcessFailurePhase = "configuration", failureReported = false, failed = false;
  let releaseSignals: (() => void) | undefined;
  try {
    const loaded = loadGatewayConfigFromProcessEnv();
    if (!loaded.ok) {
      failureReported = true;
      report(startupFailureLogRecord({ kind: "config_error", message: loaded.problem }));
      failServiceColdStartAtConfig("gateway", logger);
      throw new Error("gateway config error");
    }
    const config = loaded.config;
    logger = newLogger(config);
    telemetry = createTelemetry({ serviceName: "gateway", serviceVersion: config.serviceVersion, deploymentEnvironment: config.deploymentEnvironment, logger, declarations: providerGatewayDeclarations, diagnostics: config.diagnostics });
    restoreTelemetry = installTelemetry(telemetry);
    beginServiceColdStart(telemetry);
    endServiceColdStartPhase("config");
    drainTimeoutMs = config.drainTimeoutMs;
    cancelJoinTimeoutMs = config.cancelJoinTimeoutMs;
    phase = "dependency";
    try {
      sql = await openDatabase(config, logger);
      providerGateway = await buildProviderGatewayDependencies({ config: config.providerGateway, logger, sql, ready: () => ready });
      mcpConnector = createMcpConnectorApp({ config: config.mcpConnector, logger, sql, ready: () => ready });
    } catch (error) {
      failureReported = true;
      report(startupFailureLogRecord({ kind: "startup_error", message: "gateway service startup failed", error, causeCategory: error instanceof SchemaVerificationError ? "schema" : "dependency_readiness" }));
      throw new Error("gateway service startup error");
    }
    releaseSignals = registerProcessSignalHandlers(shutdown);
    const endpoints = config.providerGateway.endpoints;
    const reloadEndpoints = (): void => {
      if (endpoints === undefined) return;
      const status = endpoints.reload();
      const fields = { operation: "provider_endpoints.reload", component: "gateway", "endpoints.sha256": status.sha256 };
      if (status.refused === "") {
        logger.info({ event: "provider_endpoints.reloaded", "event.kind": "provider_endpoints.reloaded", ...fields });
      } else {
        logger.error({ event: "provider_endpoints.reload_refused", "event.kind": "provider_endpoints.reload_refused", ...fields, ...semanticErrorFields({ errorCode: "config_error", cause: causeOf(status.refused) }) });
      }
    };
    process.on("SIGHUP", reloadEndpoints);
    const releaseProcessSignals = releaseSignals;
    releaseSignals = () => {
      process.off("SIGHUP", reloadEndpoints);
      releaseProcessSignals();
    };
    phase = "listener";
    await providerGateway.app.start();
    await mcpConnector.start();
    endServiceColdStartPhase("dependencies");
    const parts = [providerGateway.app, mcpConnector];
    const collected = telemetry;
    const started = logger;
    const owner = sql;
    const pool = {
      generations: collected.registry.gauge("db_pool_generations", "Database pools the Gateway holds; two while it replaces one."),
      operations: collected.registry.gauge("db_pool_operations_in_progress", "Database operations that hold the Gateway's pool, waiting for a connection included."),
      maxConnections: collected.registry.gauge("db_pool_max_open_connections", "Connections the Gateway's pools may open together."),
    };
    httpServer = createGatewayHttpServer(config.httpBindAddress, {
      health: () => ({ ok: true }),
      ready: () => ({ ready }),
      ...(endpoints === undefined ? {} : { endpoints: () => endpoints.status() }),
      metricsText: () => {
        const held = owner.stats();
        pool.generations.set(held.generations);
        pool.operations.set(held.operations);
        pool.maxConnections.set(held.maxConnections);
        return renderMetrics([...parts.flatMap((part) => part.operationSamples()), ...collected.collect()]) +
          parts.map((part) => part.ownMetricsText()).join("") +
          diagnosticMetricsText(started);
      },
    });
    ready = true;
    completeServiceColdStart();
    logWorkloadStarted(logger);
    phase = "wait";
    await new Promise<never>(() => undefined);
  } catch (error) {
    failed = true;
    failServiceColdStart("startup_error");
    if (!failureReported) report(processFailureLogRecord(phase, error));
    throw error;
  } finally {
    releaseSignals?.();
    try {
      await shutdown();
    } catch (error) {
      if (!failed) throw error;
    }
  }
}

async function openDatabase(config: GatewayConfig, logger: GatewayLogger): Promise<PostgresSQLOwner> {
  let schemaFailure: unknown;
  try {
    return await openPostgresSQLOwner({
      url: config.databaseUrl,
      pool: config.databasePool,
      observe: (event) => {
        if (event.kind !== "reload_failed" && event.kind !== "reload_recovered") return;
        const reloadFailed = event.kind === "reload_failed";
        const name = reloadFailed ? "transport.credential_reload_failed" : "transport.credential_reload_recovered";
        try {
          const record = {
            event: name,
            "event.kind": name,
            component: "database",
            "transport.stage": "credential_reload",
            "transport.outcome": !reloadFailed ? "recovered" : event.reason === "candidate_verification_failed" ? "candidate_verification_failed" : "invalid_generation",
            "failed.count": event.failedCount ?? 0,
          };
          if (reloadFailed) logger.error({ ...record, ...semanticErrorFields({ errorCode: "operation_failed", cause: causeOf(event.error ?? "a replaced database pool did not close") }) });
          else logger.info(record);
        } catch {}
      },
      ...(config.databaseTLS !== undefined ? { tls: config.databaseTLS } : {}),
      verify: async (actual) => {
        try {
          await verifyPostgreSQLReadiness(actual);
        } catch (error) {
          schemaFailure = error;
          throw error;
        }
      },
    });
  } catch (error) {
    throw schemaFailure ?? error;
  }
}

declare const TETRAL_BUILD_VERSION: string | undefined;

if (import.meta.main) {
  if (process.argv.length === 3 && process.argv[2] === "--version") {
    process.stdout.write(`${typeof TETRAL_BUILD_VERSION === "string" && TETRAL_BUILD_VERSION !== "" ? TETRAL_BUILD_VERSION : "dev"}\n`);
  } else {
    await runProcessEntry((processBoundary) => runGatewayCommand({ processBoundary }));
  }
}
