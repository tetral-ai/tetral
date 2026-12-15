import type { Counter, MetricRegistry } from "./metric-registry.js";
import type { Telemetry } from "./telemetry.js";
import { currentTelemetry } from "./telemetry.js";

const rejectionEpisodeGapMs = 60_000;

export class Rejection extends Error {
  constructor(readonly point: string, readonly pressureCause: string) {
    super(`${point} refused work: ${pressureCause}`);
    this.name = "Rejection";
  }
}

export class PressurePoint {
  readonly #name: string;
  readonly #causes: ReadonlySet<string>;
  readonly #rejected: Counter;
  readonly #telemetry: Telemetry | undefined;
  readonly #clock: (() => number) | undefined;
  readonly #episodes = new Map<string, { last: number; count: number }>();

  constructor(registry: MetricRegistry, point: string, causes: readonly string[], options: { readonly telemetry?: Telemetry; readonly clock?: () => number } = {}) {
    this.#name = point;
    this.#causes = new Set(causes);
    this.#rejected = registry.counter(`${point}_rejected_total`, "Work refused at this point, by cause.", ["cause"]);
    this.#telemetry = options.telemetry;
    this.#clock = options.clock;
  }

  reject(cause: string): Rejection {
    if (!this.#causes.has(cause)) throw new Error(`pressure point ${this.#name} has no cause ${cause}`);
    const now = this.#now();
    this.#endQuietEpisodes(now);
    let episode = this.#episodes.get(cause);
    if (episode === undefined) {
      episode = { last: now, count: 0 };
      this.#episodes.set(cause, episode);
      this.#record("pressure.rejecting_started", cause);
    }
    episode.last = now;
    episode.count++;
    this.#rejected.add(1, cause);
    return new Rejection(this.#name, cause);
  }

  admit(): void {
    if (this.#episodes.size > 0) this.#endQuietEpisodes(this.#now());
  }

  #now(): number {
    return this.#clock?.() ?? (this.#telemetry ?? currentTelemetry()).monotonicClock();
  }

  #endQuietEpisodes(now: number): void {
    for (const [cause, episode] of this.#episodes) {
      if (now - episode.last < rejectionEpisodeGapMs) continue;
      this.#record("pressure.rejecting_ended", cause, episode.count);
      this.#episodes.delete(cause);
    }
  }

  #record(event: string, cause: string, rejected?: number): void {
    (this.#telemetry ?? currentTelemetry()).record("warn", {
      event, "pressure.point": this.#name, "pressure.cause": cause,
      ...(rejected === undefined ? {} : { "pressure.rejected": rejected }),
    });
  }
}
