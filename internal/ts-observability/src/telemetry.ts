import type { Tracer } from "@opentelemetry/api";
import type { SpanExporter, SpanProcessor } from "@opentelemetry/sdk-trace-base";
import type { DiagnosticConfig, LogLevel } from "./config.js";
import { diagnosticDefaults } from "./config.js";
import { ensureContextManager } from "./context.js";
import type { Fields } from "./context.js";
import { defaultUndeclaredNamePolicy, FailureRecordError, UndeclaredNameError } from "./declarations.js";
import type { Declarations, UndeclaredNamePolicy } from "./declarations.js";
import type { TetralDiagnosticLogger, TetralJsonLogger, TetralLogRecord } from "./index.js";
import { processInstanceId } from "./instance.js";
import { MetricRegistry, renderMetrics } from "./metric-registry.js";
import type { Histogram, MetricSample } from "./metric-registry.js";
import { startObservation } from "./observe.js";
import type { Observation } from "./observe.js";
import type { OperationMetricsRegistry } from "./operation-metrics.js";
import { createTracing, otlpTraceExporter } from "./tracing.js";
import type { Tracing } from "./tracing.js";

type TelemetryLogger = TetralJsonLogger<TetralLogRecord> & Partial<Pick<TetralDiagnosticLogger<TetralLogRecord>, "debug" | "warn">>;

export interface TelemetryOptions<TRecord extends TetralLogRecord = TetralLogRecord> {
  readonly serviceName: string;
  readonly serviceVersion?: string | undefined;
  readonly deploymentEnvironment?: string | undefined;
  readonly instanceId?: string | undefined;
  readonly logger?: TetralJsonLogger<TRecord> & Partial<Pick<TetralDiagnosticLogger<TRecord>, "debug" | "warn">> | undefined;
  readonly declarations?: Declarations | undefined;
  readonly diagnostics?: Pick<DiagnosticConfig, "traceSampleRatio" | "traceEndpoint"> | undefined;
  readonly exporter?: SpanExporter | undefined;
  readonly spanProcessors?: readonly SpanProcessor[] | undefined;
  readonly monotonicClock?: (() => number) | undefined;
  readonly undeclared?: UndeclaredNamePolicy | undefined;
}

export class Telemetry {
  readonly service: string;
  readonly declarations: Declarations | undefined;
  readonly undeclared: UndeclaredNamePolicy;
  readonly registry: MetricRegistry;
  readonly tracer: Tracer;
  readonly monotonicClock: () => number;
  readonly operations: Histogram;
  readonly longOperations: Histogram;
  readonly coldStartPhases: Histogram;
  readonly coldStarts: Histogram;
  readonly grpcRequests: Histogram;
  readonly #tracing: Tracing;
  readonly #logger: TelemetryLogger | undefined;

  constructor(options: TelemetryOptions) {
    ensureContextManager();
    this.service = options.serviceName;
    this.declarations = options.declarations;
    this.undeclared = options.undeclared ?? defaultUndeclaredNamePolicy();
    this.registry = new MetricRegistry(options.declarations, this.undeclared);
    this.monotonicClock = options.monotonicClock ?? (() => performance.now());
    this.#logger = options.logger;
    const endpoint = options.diagnostics?.traceEndpoint;
    this.#tracing = createTracing({
      serviceName: options.serviceName,
      serviceVersion: options.serviceVersion ?? "unknown",
      deploymentEnvironment: options.deploymentEnvironment ?? "unknown",
      instanceId: options.instanceId ?? processInstanceId,
      sampleRatio: options.diagnostics?.traceSampleRatio ?? diagnosticDefaults.traceSampleRatio,
      exporter: options.exporter ?? (endpoint === undefined ? undefined : otlpTraceExporter(endpoint)),
      spanProcessors: options.spanProcessors,
    });
    this.tracer = this.#tracing.tracer;
    const labels = ["service", "operation", "outcome"];
    this.operations = this.registry.histogram("tetral_operation_duration_seconds", "Duration of a completed operation.", labels);
    this.longOperations = this.registry.histogram("tetral_long_operation_duration_seconds", "Duration of a completed long operation.", labels);
    this.coldStartPhases = this.registry.histogram("cold_start_phase_seconds", "Duration of one completed cold start phase.", ["service", "kind", "phase"]);
    this.coldStarts = this.registry.histogram("cold_start_seconds", "Duration of a completed cold start, in total and Engine's part.", ["service", "kind", "scope"]);
    this.grpcRequests = this.registry.histogram("grpc_server_request_duration_seconds", "Duration of one internal gRPC call.", ["service", "method", "code"]);
  }

  observe(operation: string, fields: Fields = {}): Observation {
    return startObservation(this, operation, fields);
  }

  record(level: LogLevel, record: Readonly<Record<string, string | number | boolean | undefined>> | TetralLogRecord): void {
    try {
      const logger = this.#logger;
      if (logger === undefined) return;
      const typed = record as TetralLogRecord;
      if (level === "debug") logger.debug?.(typed);
      else if (level === "warn") (logger.warn ?? logger.error)(typed);
      else logger[level](typed);
    } catch (error) {
      if (error instanceof UndeclaredNameError || error instanceof FailureRecordError) throw error;
    }
  }

  get droppedSpans(): number { return this.#tracing.processor?.dropped ?? 0; }

  collect(): MetricSample[] {
    return [...this.registry.collect(), {
      name: "tetral_diagnostic_spans_dropped_total", family: "tetral_diagnostic_spans_dropped_total",
      help: "Spans refused because the export queue was full.", type: "counter", labels: [], value: this.droppedSpans,
    }];
  }

  async shutdown(budgetMs = 1_000): Promise<void> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    await Promise.race([
      this.#tracing.shutdown(),
      new Promise<void>((resolve) => { timer = setTimeout(resolve, budgetMs); }),
    ]);
    clearTimeout(timer);
  }
}

export function createTelemetry<TRecord extends TetralLogRecord>(options: TelemetryOptions<TRecord>): Telemetry {
  return new Telemetry(options as TelemetryOptions);
}

let installed: Telemetry | undefined;
let fallback: Telemetry | undefined;

export function installTelemetry(telemetry: Telemetry): () => void {
  const previous = installed;
  installed = telemetry;
  return () => { installed = previous; };
}

export function currentTelemetry(): Telemetry {
  return installed ?? (fallback ??= new Telemetry({ serviceName: "unknown" }));
}

export function operationMetricsText(operations: OperationMetricsRegistry, telemetry: Telemetry = currentTelemetry()): string {
  return renderMetrics([...operations.collect(), ...telemetry.collect()]);
}
