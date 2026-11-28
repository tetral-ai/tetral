import { createInterface } from "node:readline";
import type { Metadata } from "@grpc/grpc-js";
import { ProviderStreamEventType, type ProviderRequest, type ProviderStreamEvent } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { createGatewayGrpcServer } from "../../src/grpc-server.js";
import type { ProviderGatewayServiceShell } from "../../src/service.js";

interface StreamScript {
  readonly events: number;
  readonly textBytes: number;
  readonly then: "end" | "hold";
  readonly group?: string;
  readonly groupSize?: number;
}

const scripts = new Map<string, StreamScript>();
const groups = new Map<string, { started: number; release: () => void; released: Promise<void> }>();
const sequenceOf = new WeakMap<ProviderStreamEvent, { requestId: string; sequence: number }>();

function emit(line: Record<string, unknown>): void {
  process.stdout.write(`${JSON.stringify(line)}\n`);
}

function joinGroup(name: string, size: number): Promise<void> {
  let group = groups.get(name);
  if (group === undefined) {
    let release!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    group = { started: 0, release, released };
    groups.set(name, group);
  }
  group.started += 1;
  if (group.started === size) group.release();
  return group.released;
}

function untilAborted(signal: AbortSignal): Promise<void> {
  return new Promise(resolve => {
    if (signal.aborted) resolve();
    signal.addEventListener("abort", () => resolve(), { once: true });
  });
}

async function* scripted(request: ProviderRequest, signal: AbortSignal): AsyncGenerator<ProviderStreamEvent> {
  const script = scripts.get(request.requestId);
  if (script === undefined) throw new Error(`no script for ${request.requestId}`);
  emit({ kind: "started", request_id: request.requestId });
  if (script.group !== undefined) await joinGroup(script.group, script.groupSize ?? 1);
  for (let sequence = 1; sequence <= script.events; sequence += 1) {
    const event: ProviderStreamEvent = {
      type: ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_TEXT_COMPLETE,
      frameSequence: sequence,
      textComplete: { providerPartId: `part-${sequence}`, eventId: `event-${sequence}`, text: "x".repeat(script.textBytes) },
    };
    sequenceOf.set(event, { requestId: request.requestId, sequence });
    yield event;
  }
  if (script.then === "hold") {
    await untilAborted(signal);
    emit({ kind: "aborted", request_id: request.requestId, while: "holding" });
  }
}

const handlers = {
  streamProviderRequest: (request: ProviderRequest, _metadata: Metadata, options: { readonly abortSignal?: AbortSignal } = {}) =>
    scripted(request, options.abortSignal ?? new AbortController().signal),
  providerFrameDeadline: (): number | undefined => undefined,
  recordProviderWriteTimeout: (): void => undefined,
  recordCompleteFrameWriteStarted: (): void => undefined,
  recordCompleteFrameWriteCallback: (): void => undefined,
  recordCompleteFrameWrite: (event: ProviderStreamEvent, outcome: "success" | "error" | "cancelled" = "success"): void => {
    const owner = sequenceOf.get(event);
    emit({ kind: "write", request_id: owner?.requestId, sequence: owner?.sequence, outcome });
  },
  runWeb: () => Promise.reject(new Error("the scripted Gateway serves no web call")),
};

const gateway = createGatewayGrpcServer(handlers as unknown as ProviderGatewayServiceShell);
const port = await gateway.bind("127.0.0.1:0");
emit({ kind: "listening", port });

for await (const line of createInterface({ input: process.stdin })) {
  const command = JSON.parse(line) as { kind: string; request_id: string; events: number; text_bytes: number; then: "end" | "hold"; group?: string; group_size?: number };
  if (command.kind === "script") {
    scripts.set(command.request_id, {
      events: command.events,
      textBytes: command.text_bytes,
      then: command.then,
      ...(command.group === undefined ? {} : { group: command.group }),
      ...(command.group_size === undefined ? {} : { groupSize: command.group_size }),
    });
    emit({ kind: "scripted", request_id: command.request_id });
  }
}
await gateway.shutdown();
