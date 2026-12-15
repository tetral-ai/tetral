import { causeOf, createTetralJsonLogger, semanticErrorFields, serviceDeclarations } from "@tetral/ts-observability";
import type { DiagnosticConfig, TetralDiagnosticLogger, TetralJsonLogger, TetralLogRecord, UndeclaredNamePolicy } from "@tetral/ts-observability";
import observabilityTable from "../../../observability.json";

export const providerGatewayDeclarations = serviceDeclarations(observabilityTable);

export type GatewayLogRecord = TetralLogRecord & {
  readonly event?: string;
  readonly kind?: string;
  readonly "startup.cause_category"?: GatewayStartupCauseCategory;
};

export type GatewayStartupCauseCategory = "configuration" | "schema" | "listener" | "dependency_readiness" | "unknown";

export type GatewayLogger = TetralJsonLogger<GatewayLogRecord>;

export function createJsonLogger(options: {
  readonly write: (line: string) => unknown;
  readonly sinkFailures?: (() => number) | undefined;
  readonly diagnostics?: DiagnosticConfig;
  readonly serviceName?: string;
  readonly deploymentEnvironment?: string;
  readonly serviceVersion?: string;
  readonly clock?: (() => Date) | undefined;
  readonly undeclared?: UndeclaredNamePolicy;
}): TetralDiagnosticLogger<GatewayLogRecord> {
  return createTetralJsonLogger<GatewayLogRecord>({
    write: options.write,
    sinkFailures: options.sinkFailures,
    diagnostics: options.diagnostics,
    serviceName: options.serviceName ?? "gateway",
    deploymentEnvironment: options.deploymentEnvironment,
    serviceVersion: options.serviceVersion,
    clock: options.clock,
    declarations: providerGatewayDeclarations,
    undeclared: options.undeclared,
  });
}

export function startupFailureLogRecord(input: {
  readonly kind: "config_error" | "startup_error";
  readonly message: string;
  readonly error?: unknown;
  readonly causeCategory?: GatewayStartupCauseCategory;
}): GatewayLogRecord {
  const safeMessage = input.kind === "config_error" ? input.message : "gateway service startup failed";
  const causeCategory = input.kind === "config_error" ? "configuration" : input.causeCategory ?? "unknown";
  return {
    event: "startup_failed",
    "event.kind": "startup_failed",
    operation: "startup",
    component: "gateway",
    kind: input.kind,
    message: safeMessage,
    "startup.cause_category": causeCategory,
    ...(input.kind === "config_error" ? { "startup.config_problem": input.message } : {}),
    ...semanticErrorFields({ errorCode: input.kind, cause: causeOf(input.kind === "config_error" ? input.message : input.error ?? input.message) }),
  };
}


export function workloadStartedLogRecord(): GatewayLogRecord {
  return {
    event: "workload.started",
    "event.kind": "started",
    operation: "workload.lifecycle",
    component: "workload",
    "listener.transport": "tcp",
    "readiness.state": "ready",
  };
}

export function logWorkloadStarted(logger: GatewayLogger): void {
  try {
    logger.info(workloadStartedLogRecord());
  } catch {
  }
}
