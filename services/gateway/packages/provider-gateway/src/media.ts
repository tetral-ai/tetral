import { credentials } from "@grpc/grpc-js";
import { traceparentClientInterceptor } from "@tetral/ts-observability";
import type {
  CallOptions,
  ClientUnaryCall,
  ChannelOptions,
  Metadata,
  ServiceError,
} from "@grpc/grpc-js";
import { AgentControllerServiceClient } from "@tetral/gateway-protocol/src/gen-agent-controller/tetral/agent_controller/v1/agent_controller.js";
import type {
  ResolveAttachmentRequest,
  ResolveAttachmentResponse,
} from "@tetral/gateway-protocol/src/gen-agent-controller/tetral/agent_controller/v1/agent_controller.js";
import type {
  ProviderMediaRef,
  ProviderRequest,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { ProviderMediaSupport } from "@tetral/gateway-lowering/src/rules/rules.js";
import type { ResolvedRequestMedia } from "@tetral/gateway-lowering/src/request.js";
import { roleMetadata } from "@tetral/gateway-protocol/src/role-token.js";
import { GatewayGrpcKeepaliveTimeMs, GatewayGrpcKeepaliveTimeoutMs } from "./bounds.js";
import { imageSize } from "./media-measure.js";

export const AgentControllerAttachmentGrpcMessageBytes = 10 * 1024 * 1024 + 64 * 1024;

export const DefaultRequestMediaTriggerBytes = 26_214_400;
export const DefaultRequestMediaTargetBytes = 15_728_640;
export const LargestAttachmentBase64Bytes = 13_981_016;

export const ExpiredImageNote = "[This image is no longer visible. Do not make claims about its contents from memory. If needed, retrieve it again with an available tool or ask the user to attach it again.]";
export const ExpiredDocumentNote = "[This document is no longer available. Do not make claims about its contents from memory. If needed, ask the user to attach it again.]";
export const RemovedImageNote = "[This image was removed to reduce the request size and is no longer visible. Do not make claims about its contents from memory. If needed, retrieve it again with an available tool or ask the user to attach it again.]";
export const RemovedDocumentNote = "[This document was removed to reduce the request size and is no longer visible. Do not make claims about its contents from memory. If needed, ask the user to attach it again.]";

export function unsupportedMediaText(mime: string, providerId: string, modelId: string): string {
  return `ERROR: media ${mime} is not supported by ${providerId}/${modelId}.`;
}

export function agentControllerAttachmentGrpcChannelOptions(): ChannelOptions {
  return {
    "grpc.max_receive_message_length": AgentControllerAttachmentGrpcMessageBytes,
    "grpc.max_send_message_length": AgentControllerAttachmentGrpcMessageBytes,
    "grpc.keepalive_time_ms": GatewayGrpcKeepaliveTimeMs,
    "grpc.keepalive_timeout_ms": GatewayGrpcKeepaliveTimeoutMs,
    "grpc.keepalive_permit_without_calls": 0,
  };
}

export interface FetchedMedia {
  readonly mediaType: string;
  readonly data: Uint8Array;
  readonly pdfPageCount?: number | undefined;
}

const PdfMediaType = "application/pdf";

function statedPdfPages(pdfPageCount: number | undefined): number {
  if (pdfPageCount === undefined || !Number.isSafeInteger(pdfPageCount) || pdfPageCount < 0) {
    throw new Error("a PDF attachment states no valid page count");
  }
  return pdfPageCount;
}

export interface MediaFetchInput {
  readonly request: ProviderRequest;
  readonly runtimeId: string;
  readonly attachmentRef: string;
  readonly abortSignal?: AbortSignal | undefined;
  readonly deadline: number;
}

export interface RequestMediaSource {
  readonly fetch: (input: MediaFetchInput) => Promise<FetchedMedia | undefined>;
}

export interface RequestMediaBudget {
  readonly triggerBytes: number;
  readonly targetBytes: number;
}

export interface RequestMediaPolicy {
  readonly providerId: string;
  readonly modelId: string;
  readonly supportedMedia: ProviderMediaSupport;
  readonly imageCountLimit: number;
  readonly imagePixelRule?: { readonly aboveImageCount: number; readonly maxEdgePx: number } | undefined;
  readonly pdfPageLimit: number;
  readonly budget: RequestMediaBudget;
}

export function validRequestMediaBudget(budget: RequestMediaBudget): boolean {
  return budget.targetBytes >= LargestAttachmentBase64Bytes && budget.targetBytes < budget.triggerBytes;
}

type Kept =
  | { readonly kind: "image"; readonly mediaType: string; readonly data: Uint8Array }
  | { readonly kind: "pdf"; readonly data: Uint8Array };

export async function settleRequestMedia(
  request: ProviderRequest,
  policy: RequestMediaPolicy,
  fetch: (reference: ProviderMediaRef) => Promise<FetchedMedia | undefined>,
): Promise<ResolvedRequestMedia[]> {
  const settled: ResolvedRequestMedia[] = [];
  const kept: { readonly at: number; readonly media: Kept; readonly pdfPages: number }[] = [];
  for (const entry of request.context) {
    for (const item of entry.content) {
      const reference = item.media;
      if (reference === undefined) {
        continue;
      }
      const plainText = reference.mime === "text/plain";
      if (!plainText && !accepts(policy.supportedMedia, reference.mime)) {
        settled.push({ kind: "text", text: unsupportedMediaText(reference.mime, policy.providerId, policy.modelId) });
        continue;
      }
      const image = reference.mime.startsWith("image/");
      const fetched = await fetch(reference);
      if (fetched === undefined) {
        settled.push({ kind: "text", text: image ? ExpiredImageNote : ExpiredDocumentNote });
        continue;
      }
      if (plainText) {
        settled.push({ kind: "text", text: new TextDecoder("utf-8", { fatal: false }).decode(fetched.data) });
        continue;
      }
      const media: Kept = image
        ? { kind: "image", mediaType: reference.mime, data: fetched.data }
        : { kind: "pdf", data: fetched.data };
      kept.push({ at: settled.length, media, pdfPages: image ? 0 : statedPdfPages(fetched.pdfPageCount) });
      settled.push(media);
    }
  }

  const removeOldest = (kinds: readonly Kept["kind"][]): boolean => {
    const index = kept.findIndex((held) => kinds.includes(held.media.kind));
    if (index < 0) {
      return false;
    }
    const [removed] = kept.splice(index, 1);
    settled[removed!.at] = {
      kind: "text",
      text: removed!.media.kind === "image" ? RemovedImageNote : RemovedDocumentNote,
    };
    return true;
  };
  const images = () => kept.filter((held) => held.media.kind === "image");

  while (images().length > policy.imageCountLimit && removeOldest(["image"])) {}

  const rule = policy.imagePixelRule;
  if (rule !== undefined) {
    const oversized = new Map(images().map((held) => {
      const size = imageSize(held.media.data);
      return [held.at, size !== undefined && (size.width > rule.maxEdgePx || size.height > rule.maxEdgePx)];
    }));
    while (
      images().length > rule.aboveImageCount &&
      images().some((held) => oversized.get(held.at) === true) &&
      removeOldest(["image"])
    ) {}
  }

  const encodedBytes = () => kept.reduce((sum, held) => sum + 4 * Math.ceil(held.media.data.length / 3), 0);
  if (encodedBytes() > policy.budget.triggerBytes) {
    while (encodedBytes() > policy.budget.targetBytes && removeOldest(["image", "pdf"])) {}
  }

  const heldPages = () => kept.reduce((sum, held) => sum + held.pdfPages, 0);
  while (heldPages() > policy.pdfPageLimit && removeOldest(["pdf"])) {}

  return settled;
}

function accepts(support: ProviderMediaSupport, mime: string): boolean {
  return support.exactMimes.includes(mime) || support.mimePrefixes.some((prefix) => mime.startsWith(prefix));
}

export interface AgentControllerMediaSourceOptions {
  readonly address: string;
  readonly roleToken: string;
  readonly client?: AgentControllerAttachmentClient;
}

export interface AgentControllerAttachmentClient {
  resolveAttachment(
    request: ResolveAttachmentRequest,
    metadata: Metadata,
    options: CallOptions,
    callback: (error: ServiceError | null, response: ResolveAttachmentResponse) => void,
  ): unknown;
}

export class AgentControllerMediaSource implements RequestMediaSource {
  private readonly client: AgentControllerAttachmentClient;
  private readonly calls = new Map<ClientUnaryCall, Promise<void>>();
  private closing = false;
  private closed: Promise<void> | undefined;

  constructor(private readonly options: AgentControllerMediaSourceOptions) {
    this.client = options.client ?? new AgentControllerServiceClient(options.address, credentials.createInsecure(), { ...agentControllerAttachmentGrpcChannelOptions(), interceptors: [traceparentClientInterceptor] });
  }

  close(): Promise<void> {
    if (this.closed !== undefined) return this.closed;
    this.closing = true;
    this.closed = (async () => {
      const active = [...this.calls.entries()];
      for (const [call] of active) call.cancel();
      await Promise.all(active.map(([, join]) => join));
      if (this.client instanceof AgentControllerServiceClient)
        this.client.close();
    })();
    return this.closed;
  }

  async fetch(input: MediaFetchInput): Promise<FetchedMedia | undefined> {
    const response = await this.call(
      {
        scope: {
          workspaceId: input.request.workspaceId,
          sessionId: input.request.sessionId,
          sessionThreadId: input.request.sessionThreadId,
          binding: {
            bindingId: input.request.bindingId,
            bindingGeneration: input.request.bindingGeneration,
            targetRuntimeId: input.runtimeId,
            runtimeProcessId: input.request.runtimeProcessId,
          },
        },
        attachmentId: input.attachmentRef,
      },
      roleMetadata(this.options.roleToken),
      input.deadline,
      input.abortSignal,
    );
    if (response.unavailable !== undefined && response.resolved === undefined) {
      return undefined;
    }
    if (response.resolved === undefined || response.unavailable !== undefined) {
      throw new Error("Agent Controller attachment answer names no outcome");
    }
    const { mediaType, data, pdfPageCount } = response.resolved;
    if (mediaType !== PdfMediaType) {
      return { mediaType, data: new Uint8Array(data) };
    }
    return { mediaType, data: new Uint8Array(data), pdfPageCount: statedPdfPages(pdfPageCount) };
  }

  private async call(
    request: ResolveAttachmentRequest,
    metadata: Metadata,
    deadline: number,
    signal?: AbortSignal,
  ): Promise<ResolveAttachmentResponse> {
    if (this.closing) throw new Error("Agent Controller attachment client closing");
    signal?.throwIfAborted();
    if (!Number.isFinite(deadline) || deadline <= Date.now())
      throw new Error("Provider attachment deadline exhausted");
    let call: ClientUnaryCall | undefined,
      settled = false,
      joined!: () => void;
    const join = new Promise<void>((resolve) => {
      joined = resolve;
    });
    const cancel = () => call?.cancel();
    try {
      return await new Promise<ResolveAttachmentResponse>((resolve, reject) => {
        call = this.client.resolveAttachment(
          request,
          metadata,
          { deadline },
          (error, response) => {
            settled = true;
            joined();
            if (error !== null) reject(error);
            else resolve(response);
          },
        ) as ClientUnaryCall;
        if (!settled) this.calls.set(call, join);
        signal?.addEventListener("abort", cancel, { once: true });
        if (signal?.aborted) cancel();
      });
    } finally {
      signal?.removeEventListener("abort", cancel);
      if (call !== undefined) this.calls.delete(call);
    }
  }
}
