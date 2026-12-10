import { OperationMetricsRegistry, operationMetricsText } from "@tetral/ts-observability";
import { mcpConnectorDeclarations } from "./logger.js";

export type McpConnectorRefreshAttemptOutcome = "success" | "failed";

export interface McpConnectorRunToolMetric {
  readonly tool: string;
  readonly status: "completed" | "runtime_error" | "unspecified";
  readonly errorKind: string;
  readonly durationSeconds: number;
}

type RunToolLabels = {
  readonly tool: string;
  readonly status: string;
  readonly error_kind: string;
};

type RunToolBucket = {
  calls: number;
  latencyCount: number;
  latencySum: number;
};

export class McpConnectorMetricsRegistry {
  readonly operations = new OperationMetricsRegistry("mcp-connector", ["RunMcpTool", "ListMcpTools", "shutdown_drain", "shutdown_cancel_join"], mcpConnectorDeclarations);
  readonly #runToolBuckets = new Map<string, RunToolBucket>();
  #sessionsActive = 0;
  #refreshAttempts: Record<McpConnectorRefreshAttemptOutcome, number> = {
    success: 0,
    failed: 0,
  };

    recordRunTool(input: McpConnectorRunToolMetric): void {
    const labels = {
      tool: input.tool,
      status: input.status,
      error_kind: input.errorKind,
    };
    const key = runToolKey(labels);
    const bucket = this.#runToolBuckets.get(key) ?? { calls: 0, latencyCount: 0, latencySum: 0 };
    bucket.calls += 1;
    bucket.latencyCount += 1;
    bucket.latencySum += Math.max(0, input.durationSeconds);
    this.#runToolBuckets.set(key, bucket);
  }

    setSessionsActive(count: number): void {
    this.#sessionsActive = Math.max(0, Math.trunc(count));
  }

    recordRefreshAttempt(outcome: McpConnectorRefreshAttemptOutcome): void {
    this.#refreshAttempts[outcome] += 1;
  }

    render(): string {
    return this.renderOwn() + operationMetricsText(this.operations);
  }

  renderOwn(): string {
    const lines: string[] = [
      "# HELP mcpconnector_calls_total MCP connector tool calls by tool, status, and error kind.",
      "# TYPE mcpconnector_calls_total counter",
    ];
    for (const [key, bucket] of sortedEntries(this.#runToolBuckets)) {
      lines.push(`mcpconnector_calls_total${formatRunToolLabels(JSON.parse(key) as RunToolLabels)} ${bucket.calls}`);
    }
    lines.push(
      "# HELP mcpconnector_call_latency_seconds MCP connector tool call latency in seconds.",
      "# TYPE mcpconnector_call_latency_seconds summary",
    );
    for (const [key, bucket] of sortedEntries(this.#runToolBuckets)) {
      const labels = formatRunToolLabels(JSON.parse(key) as RunToolLabels);
      lines.push(`mcpconnector_call_latency_seconds_count${labels} ${bucket.latencyCount}`);
      lines.push(`mcpconnector_call_latency_seconds_sum${labels} ${formatNumber(bucket.latencySum)}`);
    }
    lines.push(
      "# HELP mcpconnector_sessions_active Active MCP connector SDK sessions.",
      "# TYPE mcpconnector_sessions_active gauge",
      `mcpconnector_sessions_active ${this.#sessionsActive}`,
      "# HELP mcpconnector_refresh_attempts_total MCP OAuth refresh attempts by outcome.",
      "# TYPE mcpconnector_refresh_attempts_total counter",
      `mcpconnector_refresh_attempts_total{outcome="success"} ${this.#refreshAttempts.success}`,
      `mcpconnector_refresh_attempts_total{outcome="failed"} ${this.#refreshAttempts.failed}`,
    );
    return `${lines.join("\n")}\n`;
  }
}

function sortedEntries<T>(input: Map<string, T>): Array<readonly [string, T]> {
  return [...input.entries()].sort(([left], [right]) => left.localeCompare(right));
}

function runToolKey(labels: RunToolLabels): string {
  return JSON.stringify({
    tool: labels.tool,
    status: labels.status,
    error_kind: labels.error_kind,
  });
}

function formatRunToolLabels(labels: RunToolLabels): string {
  return `{tool="${escapeLabelValue(labels.tool)}",status="${escapeLabelValue(labels.status)}",error_kind="${escapeLabelValue(labels.error_kind)}"}`;
}

function escapeLabelValue(value: string): string {
  return value.replaceAll("\\", "\\\\").replaceAll("\n", "\\n").replaceAll("\"", "\\\"");
}

function formatNumber(value: number): string {
  return Number.isFinite(value) ? value.toString() : "0";
}
