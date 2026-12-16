import { grpcCloseBy } from "@tetral/gateway-protocol/src/service-lifecycle.js";
import { MaxProviderResponseFrameBytes } from "@tetral/gateway-protocol/src/bounds.js";
import { ProviderStreamEvent as ProviderStreamFrame } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";

import {
  Metadata,
  Server,
  ServerCredentials,
  status,
} from "@grpc/grpc-js";
import type {
  sendUnaryData,
  ServerUnaryCall,
  ServerWritableStream,
  ServiceError,
} from "@grpc/grpc-js";
import {
  ProviderGatewayServiceService,
  ProviderRequest,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type {
  DescribeModelLimitsRequest,
  DescribeModelLimitsResponse,
  ProviderGatewayServiceServer,
  ProviderStreamEvent,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { continueGrpcTraces } from "@tetral/ts-observability";
import { grpcServerOptions } from "./bounds.js";
import { GrpcStatusError } from "./errors.js";
import type { ProviderGatewayServiceShell } from "./service.js";

export interface GatewayGrpcServer {
  readonly server: Server;
  readonly bind: (address: string) => Promise<number>;
  readonly shutdown: (deadline?: Date) => Promise<void>;
}

export type GatewayGrpcService = Pick<ProviderGatewayServiceShell, "streamProviderRequest" | "describeModelLimits" | "providerFrameDeadline" | "recordProviderWriteTimeout" | "recordCompleteFrameWriteStarted" | "recordCompleteFrameWriteCallback" | "recordCompleteFrameWrite">;

export function createGatewayGrpcServer(service: GatewayGrpcService): GatewayGrpcServer {
  const server = new Server(grpcServerOptions());
  const handlers = new Set<Promise<void>>();
  const requestBytes = new WeakMap<ProviderRequest, number>();
  const definition: typeof ProviderGatewayServiceService = {
    ...ProviderGatewayServiceService,
    streamProviderRequest: {
      ...ProviderGatewayServiceService.streamProviderRequest,
      requestDeserialize: (encoded: Buffer) => {
        const request = ProviderRequest.decode(encoded);
        requestBytes.set(request, encoded.byteLength);
        return request;
      },
    },
  };
  const implementation: ProviderGatewayServiceServer = {
    streamProviderRequest: (call) => {
      const handler = streamProviderRequest(service, call, requestBytes.get(call.request));
      handlers.add(handler);
      void handler.then(() => handlers.delete(handler), () => handlers.delete(handler));
    },
    describeModelLimits: (call, callback) => {
      const handler = describeModelLimits(service, call, callback);
      handlers.add(handler);
      void handler.then(() => handlers.delete(handler), () => handlers.delete(handler));
    },
  };
  server.addService(definition, continueGrpcTraces(definition, implementation));
  return {
    server,
    bind: async (address) =>
      await new Promise<number>((resolve, reject) => {
        server.bindAsync(
          address,
          ServerCredentials.createInsecure(),
          (error, port) => {
            if (error !== null) {
              reject(new Error("grpc listener unavailable"));
              return;
            }
            resolve(port);
          },
        );
      }),
    shutdown: async (deadline = new Date(Date.now() + 5000)) => {
      await new Promise<void>((resolve) => {
        const timer = setTimeout(
          () => {
            server.forceShutdown();
            resolve();
          },
          grpcCloseBy(deadline),
        );
        server.tryShutdown(() => {
          clearTimeout(timer);
          resolve();
        });
      });
      await Promise.all(handlers);
    },
  };
}

async function streamProviderRequest(
  service: GatewayGrpcService,
  call: ServerWritableStream<ProviderRequest, ProviderStreamEvent>,
  requestBytes: number | undefined,
): Promise<void> {
  const abortController = new AbortController();
  const custody = new Set<Promise<void>>();
  const registerWriteCustody = (joined: Promise<void>): void => {
    custody.add(joined);
    void joined.then(() => custody.delete(joined));
  };
  const abort = (): void => abortController.abort();
  call.once("cancelled", abort);
  call.once("error", abort);
  call.once("close", abort);
  try {
    await writeProviderStreamEvents(call, service.streamProviderRequest(call.request, call.metadata, { abortSignal: abortController.signal, requestBytes }), {registerWriteCustody,deadline:event=>service.providerFrameDeadline(event),onDeadline:event=>{service.recordProviderWriteTimeout(event);abortController.abort(new DOMException("Provider request timed out.","AbortError"));},onWriteStarted:event=>service.recordCompleteFrameWriteStarted(event),onWriteCallback:event=>service.recordCompleteFrameWriteCallback(event),onWriteSettled:(event,outcome)=>service.recordCompleteFrameWrite(event,outcome)});
    if (!call.cancelled) {
      call.end();
    }
  } catch (error) {
    if (!call.cancelled) {
      call.emit("error", toServiceError(error));
    }
  } finally {
    abortController.abort();
    await Promise.all(custody);
    call.off("cancelled", abort);
    call.off("error", abort);
    call.off("close", abort);
  }
}

async function describeModelLimits(
  service: GatewayGrpcService,
  call: ServerUnaryCall<DescribeModelLimitsRequest, DescribeModelLimitsResponse>,
  callback: sendUnaryData<DescribeModelLimitsResponse>,
): Promise<void> {
  try {
    callback(null, await service.describeModelLimits(call.request, call.metadata));
  } catch (error) {
    callback(toServiceError(error));
  }
}

export async function writeProviderStreamEvents(
  call: ProviderWritableStream,
  events: AsyncIterable<ProviderStreamEvent>,
  options: { readonly registerWriteCustody?: (joined: Promise<void>) => void; readonly onWriteStarted?: (event: ProviderStreamEvent) => void; readonly onWriteCallback?: (event: ProviderStreamEvent) => void; readonly onWriteSettled?: (event: ProviderStreamEvent, outcome: "success" | "error" | "cancelled") => void; readonly deadline?: (event:ProviderStreamEvent)=>number|undefined; readonly onDeadline?: (event:ProviderStreamEvent)=>void; readonly clock?: ProviderWriteClock } = {},
): Promise<void> {
  for await (const event of events) {
    if (call.cancelled) { try { options.onWriteSettled?.(event,"cancelled"); } catch {} return; }
    if (ProviderStreamFrame.encode(event).finish().byteLength > MaxProviderResponseFrameBytes) {
      try { options.onWriteSettled?.(event,"error"); } catch {}
      throw new GrpcStatusError(status.RESOURCE_EXHAUSTED,"gateway response frame exceeds transport bound");
    }
    try { options.onWriteStarted?.(event); } catch {}
    const pending = writeFrame(call,event,options.onWriteCallback,options.onWriteSettled,options.deadline?.(event),()=>{try{options.onDeadline?.(event);}catch{}},options.clock ?? SystemWriteClock);
    try { options.registerWriteCustody?.(pending.custody); } catch {}
    const written = await pending.result;
    if (!written) return;
  }
}

export interface ProviderWritableStream {
  readonly cancelled: boolean;
  readonly write: (event: ProviderStreamEvent, callback: (error?: Error | null) => void) => boolean;
  readonly on: (event: "cancelled" | "drain" | "error" | "close", listener: (...args: any[]) => void) => unknown;
  readonly off: (event: "cancelled" | "drain" | "error" | "close", listener: (...args: any[]) => void) => unknown;
}

function writeFrame(
  call: ProviderWritableStream,
  event: ProviderStreamEvent,
  onCallback: ((event: ProviderStreamEvent) => void) | undefined,
  onReleased: ((event: ProviderStreamEvent, outcome: "success" | "error" | "cancelled") => void) | undefined,
  deadline: number | undefined,
  onDeadline: () => void,
  clock: ProviderWriteClock,
): { readonly result: Promise<boolean>; readonly custody: Promise<void> } {
  const holder = { event: event as ProviderStreamEvent | undefined, onCallback, onReleased };
  let deadlineObserver: (() => void) | undefined = onDeadline;
  let releaseCustody!: () => void;
  const custody = new Promise<void>(resolve => { releaseCustody = resolve; });
  const result = new Promise<boolean>((resolve, reject) => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    let submitted = false, returned = false, callbackDone = false, needsDrain = false, drained = false, closed = false;
    let outcome: "success" | "error" | "cancelled" | undefined;
    const release = (): void => {
      if (outcome === undefined || holder.event === undefined) return;
      if (submitted && !callbackDone && !closed) return;
      const owned = holder.event;
      const observe = holder.onReleased;
      holder.event = undefined; holder.onCallback = undefined; holder.onReleased = undefined;
      call.off("close", close);
      try { observe?.(owned, outcome); } catch {}
      releaseCustody();
    };
    const cleanupOutcome = (): void => {
      if (timer !== undefined) clock.clearTimeout(timer);
      deadlineObserver = undefined;
      call.off("cancelled", cancelled); call.off("drain", drain); call.off("error", error);
    };
    const finish = (written: boolean, failure?: unknown): void => {
      if (outcome !== undefined) return;
      outcome = failure !== undefined ? "error" : written ? "success" : "cancelled";
      cleanupOutcome();
      failure === undefined ? resolve(written) : reject(failure);
      release();
    };
    const complete = (): void => { if (returned && callbackDone && (!needsDrain || drained)) finish(true); };
    const cancelled = (): void => finish(false);
    const close = (): void => { closed = true; finish(false); release(); };
    const error = (failure: unknown): void => finish(false, failure ?? new Error("provider transport failed"));
    const drain = (): void => { drained = true; complete(); };
    call.on("cancelled", cancelled); call.on("drain", drain); call.on("error", error); call.on("close", close);
    if (call.cancelled) { cancelled(); return; }
    const timedOut = (): void => { deadlineObserver?.(); error(new GrpcStatusError(status.DEADLINE_EXCEEDED,"gateway provider request deadline exceeded")); };
    if (deadline !== undefined) {
      const remaining = deadline - clock.now();
      if (remaining <= 0) { timedOut(); return; }
      timer = clock.setTimeout(timedOut, remaining);
    }
    try {
      submitted = true;
      needsDrain = !call.write(event, (failure) => {
        if (!callbackDone) {
          callbackDone = true;
          if (holder.event !== undefined) {
            try { holder.onCallback?.(holder.event); } catch {}
          }
        }
        if (failure != null) error(failure); else complete();
        release();
      });
      returned = true; complete();
    } catch (failure) {
      submitted = false; error(failure);
    }
  });
  return { result, custody };
}

function toServiceError(error: unknown): ServiceError {
  if (error instanceof GrpcStatusError) {
    return serviceError(error.code, error.message, error.cause);
  }
  return serviceError(status.INTERNAL, "gateway service failed");
}

function serviceError(code: status, message: string, cause?: unknown): ServiceError {
  const error = new Error(message, cause === undefined ? undefined : { cause }) as ServiceError;
  error.code = code;
  error.details = message;
  error.metadata = new Metadata();
  return error;
}

export interface ProviderWriteClock {
  readonly now:()=>number;
  readonly setTimeout:(callback:()=>void,delayMs:number)=>ReturnType<typeof setTimeout>;
  readonly clearTimeout:(timer:ReturnType<typeof setTimeout>)=>void;
}
const SystemWriteClock:ProviderWriteClock={now:()=>performance.now(),setTimeout:(callback,delay)=>setTimeout(callback,delay),clearTimeout:timer=>clearTimeout(timer)};
