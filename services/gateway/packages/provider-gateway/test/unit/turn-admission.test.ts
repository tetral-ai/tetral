import { describe, expect, test } from "bun:test";
import { credentials, Metadata } from "@grpc/grpc-js";
import { NormalizedProviderEventType } from "@tetral/gateway-lowering/src/normalized-stream.js";
import type { NormalizedProviderEvent } from "@tetral/gateway-lowering/src/normalized-stream.js";
import { createRuntimeBindingTokenVerifier } from "@tetral/gateway-protocol/src/binding-token.js";
import type { RuntimeBindingTokenVerifier } from "@tetral/gateway-protocol/src/binding-token.js";
import {
  ProviderFinishReason,
  ProviderGatewayServiceClient,
  ProviderRequest as ProviderRequestMessage,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { ProviderRequest, ProviderStreamEvent } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { TurnAdmissionLimits } from "../../src/admission.js";
import { parseProviderGatewaySettings } from "../../src/config.js";
import { createGatewayGrpcServer } from "../../src/grpc-server.js";
import { ProviderGatewayServiceShell } from "../../src/service.js";
import type { ProviderRequestArrival, ProviderRequestStreamer, ProviderStreamTimeoutOptions } from "../../src/service.js";
import { signedRuntimeBindingToken, validProviderRequest, writtenLogs } from "./fixtures.js";

const RuntimeId = "runtime_admission";
const BindingTokenKey = "gateway-turn-admission-binding-token-key";
const limits: TurnAdmissionLimits = { maxConcurrentTurns: 1, maxQueuedTurns: 8, maxQueuedBytes: 1_048_576, maxQueueWaitMs: 30_000 };

describe("provider turn admission", () => {
  test("a free slot goes to the workspace with the fewest running turns, ties take turns, and one workspace's turns keep their order", async () => {
    for (const [slots, arrivals, finishing, started] of [
      [2, ["A1", "A2", "A3", "A4", "B1"], ["A1", "A2", "B1", "A3", "A4"], ["A1", "A2", "B1", "A3", "A4"]],
      [1, ["A1", "A2", "A3", "B1", "B2", "C1"], ["A1", "B1", "C1", "A2", "B2", "A3"], ["A1", "B1", "C1", "A2", "B2", "A3"]],
      [3, ["A1", "A2", "B1", "A3", "B2", "C1"], ["A1", "B1", "A2", "C1", "B2", "A3"], ["A1", "A2", "B1", "C1", "B2", "A3"]],
      [2, ["B1", "A1", "B2", "A2"], ["A1", "A2", "B1", "B2"], ["B1", "A1", "A2", "B2"]],
      [4, ["A1", "A2", "A3", "A4"], ["A4", "A3", "A2", "A1"], ["A1", "A2", "A3", "A4"]],
    ] as const) {
      const gateway = heldGateway({ ...limits, maxConcurrentTurns: slots });
      const turns: Promise<string>[] = [];
      for (const [n, id] of arrivals.entries()) {
        turns.push(gateway.turn(id));
        await (n < slots ? gateway.started(n + 1) : gateway.queued(n + 1 - slots));
      }
      let running = Math.min(slots, arrivals.length);
      for (const id of finishing) {
        gateway.finish(id);
        running = Math.min(arrivals.length, running + 1);
        await gateway.started(running);
      }
      expect(await Promise.all(turns)).toEqual(arrivals.map(() => "finished"));
      expect(gateway.dispatched).toEqual([...started]);
      expect(gateway.idle()).toBe(true);
    }
  });

  test("a workspace that fills its share of the waiting places or bytes leaves room for another's small turn", async () => {
    const bytes = ProviderRequestMessage.encode(request("A1")).finish().byteLength;
    for (const bounds of [{ maxQueuedTurns: 3 }, { maxQueuedTurns: 4, maxQueuedBytes: bytes * 3 }]) {
      const gateway = heldGateway({ ...limits, ...bounds });
      const turns = [gateway.turn("A1")];
      await gateway.started(1);
      for (const [n, id] of ["A2", "A3"].entries()) {
        turns.push(gateway.turn(id));
        await gateway.queued(n + 1);
      }
      expect(await gateway.turn("A4")).toBe("provider_unavailable retryable: Gateway provider capacity is exhausted.");
      turns.push(gateway.turn("B1"));
      await gateway.queued(3);
      expect(await gateway.turn("C1")).toBe("provider_unavailable retryable: Gateway provider capacity is exhausted.");

      for (const id of ["A1", "B1", "A2", "A3"]) gateway.finish(id);
      expect(await Promise.all(turns)).toEqual(turns.map(() => "finished"));
      expect(gateway.dispatched).toEqual(["A1", "B1", "A2", "A3"]);
      expect(gateway.outcomes()).toEqual({ admitted: 3, overflow: 2 });
      expect(gateway.idle()).toBe(true);
    }
  });

  test("turns of one workspace past the slots wait and start in the order they arrived", async () => {
    const gateway = heldGateway({ ...limits, maxConcurrentTurns: 2 });
    const turns = ["a", "b", "c", "d", "e"].map((id) => gateway.turn(id));
    await gateway.started(2);
    expect(gateway.dispatched).toEqual(["a", "b"]);
    expect(gateway.metric("providergateway_turns_queued")).toBe(3);

    gateway.finish("b");
    await gateway.started(3);
    gateway.finish("a");
    await gateway.started(4);
    gateway.finish("d");
    await gateway.started(5);
    gateway.finish("c");
    gateway.finish("e");

    expect(await Promise.all(turns)).toEqual(Array.from({ length: 5 }, () => "finished"));
    expect(gateway.dispatched).toEqual(["a", "b", "c", "d", "e"]);
    expect(gateway.outcomes()).toEqual({ admitted: 3 });
    expect(gateway.metric("providergateway_turns_queue_wait_seconds_count")).toBe(3);
    expect(gateway.idle()).toBe(true);
  });

  test("a turn past the waiting places or the waiting bytes is refused as retryable, and one after it is served", async () => {
    const bytes = ProviderRequestMessage.encode(request("b")).finish().byteLength;
    for (const bounds of [{ maxQueuedTurns: 1 }, { maxQueuedTurns: 1, maxQueuedBytes: bytes * 2 - 1 }, { maxQueuedTurns: 8, maxQueuedBytes: bytes * 2 - 1 }, { maxQueuedTurns: 0 }]) {
      const waits = bounds.maxQueuedTurns !== 0;
      const gateway = heldGateway({ ...limits, ...bounds });
      const first = gateway.turn("a");
      await gateway.started(1);
      const second = waits ? gateway.turn("b") : undefined;

      expect(await gateway.turn("c")).toBe("provider_unavailable retryable: Gateway provider capacity is exhausted.");
      expect(gateway.metric("providergateway_turns_queued_bytes")).toBe(waits ? bytes : 0);

      gateway.finish("a");
      expect(await first).toBe("finished");
      if (second !== undefined) {
        await gateway.started(2);
        gateway.finish("b");
        expect(await second).toBe("finished");
      }
      gateway.finish("d");
      expect(await gateway.turn("d")).toBe("finished");
      expect(gateway.dispatched).not.toContain("c");
      expect(gateway.outcomes()).toEqual(waits ? { admitted: 1, overflow: 1 } : { overflow: 1 });
      expect(gateway.idle()).toBe(true);
    }
  });

  test("a turn cancelled while it waits asks no provider and gives its place to the next", async () => {
    const gateway = heldGateway(limits);
    const first = gateway.turn("a");
    await gateway.started(1);
    const caller = new AbortController();
    const cancelled = gateway.turn("b", { abortSignal: caller.signal });
    const third = gateway.turn("c");
    await gateway.queued(2);
    caller.abort();
    expect(await cancelled).toBe("provider_cancelled final: Provider request was cancelled.");

    gateway.finish("a");
    await gateway.started(2);
    gateway.finish("c");
    expect(await Promise.all([first, third])).toEqual(["finished", "finished"]);
    expect(gateway.dispatched).toEqual(["a", "c"]);
    expect(gateway.outcomes()).toEqual({ admitted: 1, cancelled: 1 });
    expect(gateway.idle()).toBe(true);
  });

  test("a turn cancelled between its grant and its dispatch asks no provider and returns its slot", async () => {
    const caller = new AbortController();
    let checks = 0;
    const gateway = heldGateway(limits, {
      verifier: {
        verify: ({ request: checked }) => {
          if (checked.sessionThreadId === "thread_b" && ++checks === 2) queueMicrotask(() => caller.abort());
          return true;
        },
      },
    });
    const first = gateway.turn("a");
    await gateway.started(1);
    const cancelled = gateway.turn("b", { abortSignal: caller.signal });
    const third = gateway.turn("c");

    gateway.finish("a");
    expect(await cancelled).toBe("provider_cancelled final: Provider request was cancelled.");
    await gateway.started(2);
    gateway.finish("c");
    expect(await Promise.all([first, third])).toEqual(["finished", "finished"]);
    expect(gateway.dispatched).toEqual(["a", "c"]);
    expect(gateway.outcomes()).toEqual({ admitted: 2 });
    expect(gateway.idle()).toBe(true);
  });

  test("a turn whose binding token expired while it waited asks no provider, is refused as retryable and gives its slot to the next", async () => {
    let now = new Date("2027-01-01T00:00:00Z");
    const gateway = heldGateway(limits, { verifier: createRuntimeBindingTokenVerifier({ hmacKey: BindingTokenKey, now: () => now }) });
    const first = gateway.turn("a");
    await gateway.started(1);
    const expired = gateway.turn("b", {}, "2027-01-01T00:05:00Z");
    const third = gateway.turn("c", {}, "2027-01-01T00:10:00Z");
    await gateway.queued(2);
    now = new Date("2027-01-01T00:05:00Z");

    gateway.finish("a");
    expect(await expired).toBe("provider_unavailable retryable: The turn's binding token expired while it waited for Gateway provider capacity.");
    await gateway.started(2);
    gateway.finish("c");
    expect(await Promise.all([first, third])).toEqual(["finished", "finished"]);
    expect(gateway.dispatched).toEqual(["a", "c"]);
    expect(gateway.outcomes()).toEqual({ admitted: 1, binding_expired: 1 });
    expect(gateway.idle()).toBe(true);
  });

  test("a turn waits no longer than the queue allows and no longer than its own time", async () => {
    for (const [bounds, timeoutMs] of [[{ maxQueueWaitMs: 10 }, 30_000], [{}, 10]] as const) {
      const gateway = heldGateway({ ...limits, ...bounds });
      const first = gateway.turn("a");
      await gateway.started(1);
      expect(await gateway.turn("b", {}, undefined, timeoutMs)).toBe("provider_unavailable retryable: The turn waited too long for Gateway provider capacity.");
      gateway.finish("a");
      expect(await first).toBe("finished");
      expect(gateway.dispatched).toEqual(["a"]);
      expect(gateway.outcomes()).toEqual({ timed_out: 1 });
      expect(gateway.metric('providergateway_turns_rejected_total{cause="queue_timeout"}')).toBe(1);
      expect(gateway.idle()).toBe(true);
    }
  });

  test("the wait for a slot is not counted as provider silence", async () => {
    const gateway = heldGateway(limits, { timeouts: { firstByteTimeoutMs: 40 }, startsAtOnce: true });
    const first = gateway.turn("a");
    await gateway.started(1);
    const second = gateway.turn("b");
    await new Promise((resolve) => setTimeout(resolve, 80));
    gateway.finish("a");
    await gateway.started(2);
    gateway.finish("b");
    expect(await Promise.all([first, second])).toEqual(["finished", "finished"]);
  });

  test("a shutdown answers every waiting turn at once, starts none of them and lets the running one end", async () => {
    const gateway = heldGateway(limits);
    const first = gateway.turn("a");
    await gateway.started(1);
    const waiting = [gateway.turn("b"), gateway.turn("c")];
    await gateway.queued(2);
    const deadline = new Date(Date.now() + 30_000);
    const stopped = gateway.service.shutdown(deadline);

    expect(await Promise.all(waiting)).toEqual(Array.from({ length: 2 }, () => "provider_unavailable retryable: The Gateway stopped while the turn waited for provider capacity."));
    expect(gateway.metric("providergateway_turns_in_progress")).toBe(1);
    gateway.finish("a");
    expect(await first).toBe("finished");
    await stopped;
    expect(gateway.dispatched).toEqual(["a"]);
    expect(gateway.outcomes()).toEqual({ shutdown_drained: 2 });
    expect(gateway.idle()).toBe(true);
  });

  test("the record of a turn that waited names how long, and why it was not admitted", async () => {
    const gateway = heldGateway({ ...limits, maxQueueWaitMs: 10 });
    const first = gateway.turn("a");
    await gateway.started(1);
    await gateway.turn("b");
    gateway.finish("a");
    await first;
    const record = gateway.records.find((written) => written["model_request.id"] === "b");
    expect(record).toMatchObject({
      level: "INFO",
      event: "provider_request_streamed",
      "error.code": "provider_unavailable",
      "error.message": "The turn waited too long for Gateway provider capacity.",
    });
    expect(record?.["wait_ms"]).toBeGreaterThanOrEqual(9);
  });

  test("the transport gives the size of the request as it arrived", async () => {
    const arrivals: ProviderRequestArrival[] = [];
    const gateway = heldGateway(limits).service;
    const server = createGatewayGrpcServer(Object.assign(Object.create(gateway) as ProviderGatewayServiceShell, {
      streamProviderRequest: async function* (_request: ProviderRequest, _metadata: Metadata, arrival: ProviderRequestArrival): AsyncGenerator<ProviderStreamEvent> {
        arrivals.push(arrival);
      },
    }));
    const port = await server.bind("127.0.0.1:0");
    const client = new ProviderGatewayServiceClient(`127.0.0.1:${port}`, credentials.createInsecure());
    const sent = request("a");
    try {
      for await (const _ of client.streamProviderRequest(sent, new Metadata())) { }
      expect(arrivals.map((arrival) => arrival.requestBytes)).toEqual([ProviderRequestMessage.encode(sent).finish().byteLength]);
    } finally {
      client.close();
      await server.shutdown();
    }
  });

  test("its four limits are settings, the waiting places may be none, and a limit that is no bound refuses the start", () => {
    const settings = (env: Record<string, string>) => parseProviderGatewaySettings({ TETRAL_PROVIDER_GATEWAY_GRPC_ADDR: "127.0.0.1:0", ...env });
    expect(settings({})).toMatchObject({ ok: true, settings: { turnAdmission: { maxConcurrentTurns: 16, maxQueuedTurns: 32, maxQueuedBytes: 67_108_864, maxQueueWaitMs: 15_000 } } });
    expect(settings({
      TETRAL_PROVIDER_GATEWAY_MAX_CONCURRENT_TURNS: "3",
      TETRAL_PROVIDER_GATEWAY_MAX_QUEUED_TURNS: "0",
      TETRAL_PROVIDER_GATEWAY_MAX_QUEUED_BYTES: "5",
      TETRAL_PROVIDER_GATEWAY_MAX_QUEUE_WAIT_MS: "2147483647",
    })).toMatchObject({ ok: true, settings: { turnAdmission: { maxConcurrentTurns: 3, maxQueuedTurns: 0, maxQueuedBytes: 5, maxQueueWaitMs: 2_147_483_647 } } });
    for (const [name, value] of [
      ["MAX_CONCURRENT_TURNS", "0"],
      ["MAX_QUEUED_TURNS", "-1"],
      ["MAX_QUEUED_BYTES", "0"],
      ["MAX_QUEUE_WAIT_MS", "2147483648"],
    ]) {
      expect(settings({ [`TETRAL_PROVIDER_GATEWAY_${name}`]: value! })).toEqual({ ok: false, problem: "invalid provider gateway turn admission" });
    }
  });
});

function request(id: string, expiresAt?: string, timeoutMs = 30_000): ProviderRequest {
  const workspaceId = `wksp_${/^[A-Z]+/.exec(id)?.[0] ?? "solo"}`;
  const base = validProviderRequest({
    workspaceId,
    sessionId: `sesn_${id}`,
    requestId: id,
    modelRequestId: id,
    sessionThreadId: `thread_${id}`,
    model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" },
    limits: { maxOutputTokens: 1024, timeoutMs },
  });
  return { ...base, runtimeBindingToken: signedRuntimeBindingToken(base, RuntimeId, BindingTokenKey, expiresAt) };
}

function heldGateway(turnAdmission: TurnAdmissionLimits, options: {
  readonly verifier?: RuntimeBindingTokenVerifier;
  readonly timeouts?: ProviderStreamTimeoutOptions;
  readonly startsAtOnce?: boolean;
} = {}) {
  const dispatched: string[] = [];
  const records: Record<string, unknown>[] = [];
  const gates = new Map<string, { readonly opened: Promise<void>; readonly open: () => void }>();
  const gate = (id: string) => {
    let held = gates.get(id);
    if (held === undefined) {
      let open!: () => void;
      held = { opened: new Promise<void>((resolve) => { open = resolve; }), open: () => open() };
      gates.set(id, held);
    }
    return held;
  };
  const providerStreamer: ProviderRequestStreamer = {
    stream: async function* ({ request: asked }): AsyncGenerator<NormalizedProviderEvent> {
      dispatched.push(asked.requestId);
      if (options.startsAtOnce === true) yield text(NormalizedProviderEventType.TextStart, "");
      await gate(asked.requestId).opened;
      if (options.startsAtOnce !== true) yield text(NormalizedProviderEventType.TextStart, "");
      yield text(NormalizedProviderEventType.TextDelta, "hi");
      yield text(NormalizedProviderEventType.TextEnd, "");
      yield finished;
    },
  };
  const service = new ProviderGatewayServiceShell({
    authenticator: { authenticate: () => ({ ok: true, runtimeId: RuntimeId }) },
    runtimeBindingTokenVerifier: options.verifier ?? { verify: () => true },
    ready: () => true,
    logger: writtenLogs(records),
    providerStreamer,
    turnAdmission,
    ...(options.timeouts === undefined ? {} : { providerStreamTimeouts: options.timeouts }),
  });
  const metric = (series: string): number => {
    const line = service.metricsText().split("\n").find((written) => written.startsWith(`${series} `));
    return line === undefined ? 0 : Number(line.slice(series.length + 1));
  };
  const until = async (holds: () => boolean): Promise<void> => {
    const deadline = performance.now() + 5_000;
    while (!holds()) {
      if (performance.now() > deadline) throw new Error(`the awaited state was not reached; dispatched ${dispatched.join(",")}`);
      await new Promise((resolve) => setTimeout(resolve, 1));
    }
  };
  return {
    service,
    dispatched,
    records,
    metric,
    started: (count: number) => until(() => dispatched.length === count),
    queued: (count: number) => until(() => metric("providergateway_turns_queued") === count),
    finish: (id: string) => gate(id).open(),
    idle: () => metric("providergateway_turns_in_progress") === 0 && metric("providergateway_turns_queued") === 0 && metric("providergateway_turns_queued_bytes") === 0,
    outcomes: () => Object.fromEntries([...service.metricsText().matchAll(/^providergateway_turns_queue_outcomes_total\{outcome="(\w+)"\} (\d+)$/gm)].map(([, outcome, count]) => [outcome, Number(count)])),
    turn: async (id: string, arrival: ProviderRequestArrival = {}, expiresAt?: string, timeoutMs?: number): Promise<string> => {
      let last: ProviderStreamEvent | undefined;
      for await (const event of service.streamProviderRequest(request(id, expiresAt, timeoutMs), new Metadata(), arrival)) last = event;
      if (last?.finish !== undefined) return "finished";
      const error = last?.providerError?.error;
      return `${error?.code} ${error?.retryable === true ? "retryable" : "final"}: ${error?.message}`;
    },
  };
}

function text(type: NormalizedProviderEventType.TextStart | NormalizedProviderEventType.TextDelta | NormalizedProviderEventType.TextEnd, written: string): NormalizedProviderEvent {
  return { type, text: { id: "text-1", text: written, metadataJson: "{}" } };
}

const finished: NormalizedProviderEvent = {
  type: NormalizedProviderEventType.Finish,
  finish: {
    reason: ProviderFinishReason.PROVIDER_FINISH_REASON_STOP,
    usage: { inputTotalTokens: 1, inputUncachedTokens: 1, outputTotalTokens: 2, totalTokens: 3, providerUsageJson: "{}" },
    metadataJson: "{}",
  },
};
