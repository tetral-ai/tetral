import libraryTable from "../observability.json";

export interface Declarations {
  readonly service: string;
  readonly events: Readonly<Record<string, EventDeclaration>>;
  readonly operations: Readonly<Record<string, OperationDeclaration>>;
  readonly metrics: Readonly<Record<string, MetricDeclaration>>;
  readonly spans: Readonly<Record<string, SpanDeclaration>>;
}
export type DeclaredLevel = "DEBUG" | "INFO" | "WARN" | "ERROR";
export type FieldType = "string" | "integer" | "number" | "boolean";
export type Audience = "operators" | "benchmarks" | "developers";
export interface EventDeclaration {
  readonly level: DeclaredLevel;
  readonly log_type: "app" | "audit";
  readonly audience: Audience;
  readonly burst?: number;
  readonly fields: Readonly<Record<string, FieldType>>;
  readonly errors?: Readonly<Record<string, ErrorDeclaration>>;
}
export interface ErrorDeclaration {
  readonly class: string;
  readonly message_safe: string;
  readonly cause?: true;
  readonly no_cause?: NoCauseSource;
}
export const noCauseSources = ["command_output", "tool_output", "mcp_server_response", "model_response", "cli_report", "panic_message"] as const;
export type NoCauseSource = (typeof noCauseSources)[number];
export interface OperationDeclaration {
  readonly long: boolean;
  readonly errors?: readonly string[];
}
export interface MetricDeclaration {
  readonly type: "counter" | "gauge" | "histogram" | "summary";
  readonly audience: Audience;
  readonly labels: Readonly<Record<string, readonly string[] | string>>;
  readonly buckets?: "request" | "long" | readonly number[];
}
export interface SpanDeclaration {
  readonly attributes: readonly string[];
}

const eventNamePattern = /^[a-z][a-z0-9_.-]{0,127}$/;
const levels = new Set(["DEBUG", "INFO", "WARN", "ERROR"]);
const fieldTypes = new Set(["string", "integer", "number", "boolean"]);
const audiences = new Set(["operators", "benchmarks", "developers"]);
const metricTypes = new Set(["counter", "gauge", "histogram", "summary"]);

export function parseDeclarations(value: unknown): Declarations {
  const table = object(value, "observability table", ["service", "events", "operations", "metrics", "spans"]);
  if (typeof table.service !== "string" || table.service === "") throw new Error("observability table has no service");
  const events = object(table.events, "events");
  for (const [name, raw] of Object.entries(events)) {
    const event = object(raw, `event ${name}`, ["level", "log_type", "audience", "burst", "fields", "errors"]);
    if (!eventNamePattern.test(name)) throw new Error(`event ${name} is not a valid event name`);
    if (!levels.has(event.level as string)) throw new Error(`event ${name} has an invalid level`);
    if (event.log_type !== "app" && event.log_type !== "audit") throw new Error(`event ${name} has an invalid log_type`);
    if (!audiences.has(event.audience as string)) throw new Error(`event ${name} has an invalid audience`);
    if (event.burst !== undefined && (!Number.isInteger(event.burst) || (event.burst as number) < 1 || (event.burst as number) > 1_000)) {
      throw new Error(`event ${name} declares a burst outside 1 to 1000`);
    }
    for (const [field, type] of Object.entries(object(event.fields, `event ${name} fields`))) {
      if (!fieldTypes.has(type as string)) throw new Error(`event ${name} field ${field} has an invalid type`);
    }
    if (event.errors !== undefined) {
      for (const [code, rawError] of Object.entries(object(event.errors, `event ${name} errors`))) {
        const declared = object(rawError, `event ${name} error ${code}`, ["class", "message_safe", "cause", "no_cause"]);
        if (code === "" || typeof declared.class !== "string" || declared.class === "" || typeof declared.message_safe !== "string" || declared.message_safe === "") {
          throw new Error(`event ${name} has an incomplete error ${code}`);
        }
        if ((declared.cause === true) === (declared.no_cause !== undefined) || (declared.cause !== undefined && declared.cause !== true)) {
          throw new Error(`event ${name} error ${code} declares neither or both of cause and no_cause`);
        }
        if (declared.no_cause !== undefined && !(noCauseSources as readonly unknown[]).includes(declared.no_cause)) {
          throw new Error(`event ${name} error ${code} names an unknown no_cause source`);
        }
      }
    }
  }
  for (const [name, raw] of Object.entries(object(table.operations, "operations"))) {
    const operation = object(raw, `operation ${name}`, ["long", "errors"]);
    if (typeof operation.long !== "boolean") throw new Error(`operation ${name} has no long flag`);
    if (operation.errors !== undefined && (!Array.isArray(operation.errors) || operation.errors.some((code) => typeof code !== "string"))) {
      throw new Error(`operation ${name} has invalid errors`);
    }
  }
  for (const [name, raw] of Object.entries(object(table.metrics, "metrics"))) {
    const metric = object(raw, `metric ${name}`, ["type", "audience", "labels", "buckets"]);
    if (!metricTypes.has(metric.type as string)) throw new Error(`metric ${name} has an invalid type`);
    if (!audiences.has(metric.audience as string)) throw new Error(`metric ${name} has an invalid audience`);
    for (const [label, values] of Object.entries(object(metric.labels, `metric ${name} labels`))) {
      if (typeof values !== "string" && (!Array.isArray(values) || values.length === 0 || values.some((value) => typeof value !== "string"))) {
        throw new Error(`metric ${name} label ${label}: labels list values or name a domain`);
      }
    }
    if ((metric.type === "histogram") !== (metric.buckets !== undefined)) throw new Error(`metric ${name}: only a histogram declares buckets`);
    const buckets = metric.buckets;
    if (buckets !== undefined && buckets !== "request" && buckets !== "long" && (!Array.isArray(buckets) || buckets.length === 0
      || buckets.some((bound, i) => typeof bound !== "number" || (i > 0 && bound < (buckets[i - 1] as number))))) {
      throw new Error(`metric ${name}: buckets are request, long or an ascending list`);
    }
  }
  for (const [name, raw] of Object.entries(object(table.spans, "spans"))) {
    const span = object(raw, `span ${name}`, ["attributes"]);
    if (!Array.isArray(span.attributes)) throw new Error(`span ${name} has no attributes`);
  }
  return table as unknown as Declarations;
}

function object(value: unknown, what: string, keys?: readonly string[]): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) throw new Error(`${what} is not an object`);
  if (keys !== undefined) {
    for (const key of Object.keys(value)) if (!keys.includes(key)) throw new Error(`${what} has unknown key ${key}`);
  }
  return value as Record<string, unknown>;
}

export const libraryDeclarations: Declarations = parseDeclarations(libraryTable);

export function serviceDeclarations(value: unknown): Declarations {
  const table = parseDeclarations(value);
  for (const name of Object.keys(table.events)) {
    if (Object.hasOwn(libraryDeclarations.events, name)) throw new Error(`service ${table.service} redeclares library event ${name}`);
  }
  for (const name of Object.keys(table.operations)) {
    if (Object.hasOwn(libraryDeclarations.operations, name)) throw new Error(`service ${table.service} redeclares library operation ${name}`);
  }
  return table;
}

export function lookupEvent(table: Declarations | undefined, event: string): EventDeclaration | undefined {
  if (Object.hasOwn(libraryDeclarations.events, event)) return libraryDeclarations.events[event];
  return table !== undefined && Object.hasOwn(table.events, event) ? table.events[event] : undefined;
}

export function lookupOperation(table: Declarations | undefined, operation: string): OperationDeclaration | undefined {
  if (Object.hasOwn(libraryDeclarations.operations, operation)) return libraryDeclarations.operations[operation];
  return table !== undefined && Object.hasOwn(table.operations, operation) ? table.operations[operation] : undefined;
}

export function lookupMetric(table: Declarations | undefined, name: string): MetricDeclaration | undefined {
  if (Object.hasOwn(libraryDeclarations.metrics, name)) return libraryDeclarations.metrics[name];
  return table !== undefined && Object.hasOwn(table.metrics, name) ? table.metrics[name] : undefined;
}

export type UndeclaredNamePolicy = "throw" | "record";

export function defaultUndeclaredNamePolicy(): UndeclaredNamePolicy {
  return process.env.NODE_ENV === "test" ? "throw" : "record";
}

export class FailureRecordError extends Error {
  constructor(problem: string) {
    super(`${problem}; written at ${writingSite(new Error().stack)}`);
    this.name = "FailureRecordError";
  }
}

function writingSite(stack: string | undefined): string {
  for (const frame of stack?.split("\n").slice(1) ?? []) {
    if (frame.includes("/ts-observability/src/")) continue;
    const site = /([^()\s]+:\d+):\d+\)?$/.exec(frame)?.[1];
    if (site !== undefined && !site.startsWith("node:") && !site.startsWith("native:")) return site;
  }
  return "an unknown site";
}

export class UndeclaredNameError extends Error {
  constructor(kind: "event" | "operation" | "metric family", name: string) {
    super(`undeclared ${kind} ${JSON.stringify(name)}; declare it in the service's observability.json`);
    this.name = "UndeclaredNameError";
  }
}
