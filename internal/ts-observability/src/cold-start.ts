import type { TetralLogRecord } from "./index.js";
import type { Telemetry, TelemetryOptions } from "./telemetry.js";
import { createTelemetry, currentTelemetry } from "./telemetry.js";

export class ColdStart {
  readonly #telemetry: Telemetry;
  readonly #kind: string;
  readonly #startKind: string;
  readonly #phases: readonly string[];
  readonly #external = new Set<string>();
  readonly #durations: number[];
  #phaseStarted: number;
  #current = 0;
  #finished = false;

  constructor(telemetry: Telemetry, started: number, kind: string, startKind: string, phases: readonly string[]) {
    this.#telemetry = telemetry;
    this.#kind = kind;
    this.#startKind = startKind;
    this.#phases = phases;
    this.#durations = phases.map(() => 0);
    this.#phaseStarted = started;
    this.#recordPhaseStarted();
  }

  external(...phases: string[]): this {
    for (const phase of phases) this.#external.add(phase);
    return this;
  }

  phase(): string | undefined {
    return this.#finished ? undefined : this.#phases[this.#current];
  }

  advance(): void {
    if (this.#finished) return;
    this.#completePhase();
    if (this.#current === this.#phases.length) this.#complete("ok");
    else this.#recordPhaseStarted();
  }

  complete(): void {
    if (this.#finished) return;
    while (this.#current < this.#phases.length) {
      this.#completePhase();
      if (this.#current < this.#phases.length) this.#recordPhaseStarted();
    }
    this.#complete("ok");
  }

  fail(code: string): void {
    if (this.#finished) return;
    this.#durations[Math.min(this.#current, this.#phases.length - 1)] = this.#telemetry.monotonicClock() - this.#phaseStarted;
    this.#complete(code);
  }

  #completePhase(): void {
    const now = this.#telemetry.monotonicClock();
    const elapsed = Math.max(0, now - this.#phaseStarted);
    const phase = this.#phases[this.#current]!;
    this.#durations[this.#current] = elapsed;
    this.#telemetry.record("info", { event: "cold_start.phase_completed", "cold_start.kind": this.#kind, "cold_start.phase": phase, [`${phase}_ms`]: Math.trunc(elapsed) });
    this.#current++;
    this.#phaseStarted = now;
  }

  #recordPhaseStarted(): void {
    this.#telemetry.record("info", { event: "cold_start.phase_started", "cold_start.kind": this.#kind, "cold_start.phase": this.#phases[this.#current] });
  }

  #complete(outcome: string): void {
    this.#finished = true;
    const record: Record<string, string | number> = { event: "cold_start.completed", "cold_start.kind": this.#kind, "cold_start.start_kind": this.#startKind, outcome };
    let total = 0, engine = 0;
    this.#phases.forEach((phase, i) => {
      const duration = this.#durations[i]!;
      record[`${phase}_ms`] = Math.trunc(duration);
      total += duration;
      if (!this.#external.has(phase)) engine += duration;
    });
    this.#telemetry.record("info", record);
    if (outcome !== "ok") return;
    const service = this.#telemetry.service;
    this.#phases.forEach((phase, i) => this.#telemetry.coldStartPhases.observe(this.#durations[i]! / 1000, service, this.#kind, phase));
    this.#telemetry.coldStarts.observe(total / 1000, service, this.#kind, "total");
    this.#telemetry.coldStarts.observe(engine / 1000, service, this.#kind, "engine");
  }
}

export function beginColdStart(kind: string, startKind: "new" | "reloaded" | "taken_over", phases: readonly string[], telemetry: Telemetry = currentTelemetry()): ColdStart {
  return new ColdStart(telemetry, telemetry.monotonicClock(), kind, startKind, phases);
}

let processColdStart: ColdStart | undefined;

export function beginServiceColdStart(telemetry: Telemetry = currentTelemetry()): ColdStart {
  processColdStart = new ColdStart(telemetry, 0, "service", "new", ["config", "dependencies", "ready"]);
  return processColdStart;
}

export function endServiceColdStartPhase(phase: "config" | "dependencies"): void {
  if (processColdStart?.phase() === phase) processColdStart.advance();
}

export function failServiceColdStart(code: string): void {
  const coldStart = processColdStart;
  processColdStart = undefined;
  coldStart?.fail(code);
}

export function failServiceColdStartAtConfig<TRecord extends TetralLogRecord>(serviceName: string, logger: TelemetryOptions<TRecord>["logger"]): void {
  beginServiceColdStart(createTelemetry({ serviceName, logger }));
  failServiceColdStart("config_error");
}

export function completeServiceColdStart(): void {
  const coldStart = processColdStart;
  processColdStart = undefined;
  coldStart?.complete();
}
