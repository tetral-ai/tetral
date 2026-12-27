import { expect, test } from "bun:test";
import { DefaultProviderStreamLimits, controlProviderStream } from "../../src/providers/stream-control.js";
import type { ProviderStreamClock, ProviderStreamExpiry } from "../../src/providers/stream-control.js";

type Happening = "progress" | "marker" | "bytes" | "end" | "abort";

function manualClock() {
  let now = 0;
  let made = 0;
  const waiting = new Map<number, { at: number; run: () => void }>();
  const clock: ProviderStreamClock = {
    now: () => now,
    setTimeout: (run, delayMs) => {
      made += 1;
      waiting.set(made, { at: now + delayMs, run });
      return made as unknown as ReturnType<typeof setTimeout>;
    },
    clearTimeout: (handle) => { waiting.delete(handle as unknown as number); },
  };
  const settled = () => new Promise<void>((resolve) => setImmediate(resolve));
  return {
    clock,
    runUntil: async (end: number) => {
      for (;;) {
        await settled();
        const next = [...waiting].filter(([, timer]) => timer.at <= end).sort(([a, one], [b, other]) => one.at - other.at || a - b)[0];
        if (next === undefined) return;
        waiting.delete(next[0]);
        now = next[1].at;
        next[1].run();
      }
    },
  };
}

async function followed(limits: { first: number; progress: number; overall: number }, happenings: readonly (readonly [number, Happening])[]) {
  const { clock, runUntil } = manualClock();
  const abort = new AbortController();
  const arrived: Happening[] = [];
  let bytesAt = 0;
  let wake: () => void = () => undefined;
  for (const [at, happening] of happenings) {
    clock.setTimeout(() => {
      bytesAt = at;
      if (happening === "abort") abort.abort();
      else if (happening !== "bytes") { arrived.push(happening); wake(); }
    }, at);
  }
  const expired: (ProviderStreamExpiry & { at: number })[] = [];
  const read: unknown[] = [];
  let ended = "open";
  const events = controlProviderStream((async function* () {
    for (;;) {
      while (arrived.length === 0) await new Promise<void>((resolve) => { wake = resolve; });
      const next = arrived.shift();
      if (next === "end") return;
      yield next;
    }
  })(), {
    abortSignal: abort.signal,
    abortOnTimeout: (expiry) => { expired.push({ ...expiry, at: clock.now() }); },
    firstByteTimeoutMs: limits.first,
    interChunkTimeoutMs: 30_000,
    semanticProgressTimeoutMs: limits.progress,
    overallTimeoutMs: limits.overall,
    isSemanticProgress: (event) => event === "progress",
    transportActivityAt: () => bytesAt,
    clock,
  });
  const reading = (async () => {
    try {
      for await (const event of events) read.push(event);
      ended = "finished";
    } catch (error) {
      ended = (error as Error).name;
    }
  })();
  await runUntil(1_000_000);
  await reading;
  return { read: read.length, ended, expired };
}

test("each wait of a stream ends at its own limit, whatever the transport carries, and never after the request's own deadline or a cancellation", async () => {
  const usual = { first: DefaultProviderStreamLimits.firstEventMs, progress: DefaultProviderStreamLimits.progressMs, overall: 900_000 };
  const patient = { first: 90_000, progress: 90_000, overall: 900_000 };
  const bytes = (from: number, to: number) => Array.from({ length: (to - from) / 10_000 + 1 }, (_, index) => [from + index * 10_000, "bytes"] as const);
  for (const [what, limits, happenings, read, kind, budgetMs, at, spentMs] of [
    ["a silent provider", usual, [], 0, "first_byte_timeout", 30_000, 30_000, 30_000],
    ["a silent provider with a longer start", patient, [], 0, "first_byte_timeout", 90_000, 90_000, 90_000],
    ["bytes and no event", patient, bytes(0, 200_000), 0, "first_byte_timeout", 90_000, 90_000, 90_000],
    ["a stall after a late start", patient, [[85_000, "progress"]], 1, "inter_chunk_timeout", 30_000, 115_000, 30_000],
    ["bytes after the last progress", usual, [[1_000, "progress"], ...bytes(10_000, 200_000)], 1, "semantic_progress_timeout", 60_000, 61_000, 60_000],
    ["a first event that is no progress", usual, [[29_000, "marker"], ...bytes(30_000, 200_000)], 1, "semantic_progress_timeout", 60_000, 60_000, 60_000],
    ["a shorter request", { ...patient, overall: 20_000 }, [], 0, "overall_timeout", 20_000, 20_000, 20_000],
    ["a request that ends soon after a late start", { ...patient, overall: 95_000 }, [[85_000, "progress"]], 1, "overall_timeout", 95_000, 95_000, 95_000],
  ] as const) {
    expect({ what, ...await followed(limits, happenings) }).toEqual({
      what, read, ended: kind === "semantic_progress_timeout" ? "ProviderSemanticProgressError" : "ProviderStreamTimeoutError", expired: [{ kind, budgetMs, spentMs, at }],
    });
  }
  expect(await followed(patient, [[85_000, "progress"], [86_000, "end"]])).toEqual({ read: 1, ended: "finished", expired: [] });
  expect(await followed(patient, [[89_999, "abort"]])).toEqual({ read: 0, ended: "AbortError", expired: [] });
});
