import { describe, expect, test } from "bun:test";
import { Server, ServerCredentials, status } from "@grpc/grpc-js";
import type { sendUnaryData, ServerUnaryCall } from "@grpc/grpc-js";
import {
  AgentControllerServiceService,
  ResolveAttachmentResponse as ResolveAttachmentResponseMessage,
} from "@tetral/gateway-protocol/src/gen-agent-controller/tetral/agent_controller/v1/agent_controller.js";
import type {
  AgentControllerServiceServer,
  ResolveAttachmentRequest,
  ResolveAttachmentResponse,
} from "@tetral/gateway-protocol/src/gen-agent-controller/tetral/agent_controller/v1/agent_controller.js";
import { ProviderContextRole } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { ProviderContextItem, ProviderRequest } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { parseProviderGatewaySettings } from "../../src/config.js";
import {
  AgentControllerMediaSource,
  RemovedDocumentNote,
  RemovedImageNote,
  settleRequestMedia,
} from "../../src/media.js";
import type { AgentControllerAttachmentClient, RequestMediaPolicy } from "../../src/media.js";
import { imageSize } from "../../src/media-measure.js";
import type { ResolvedRequestMedia } from "@tetral/gateway-lowering/src/request.js";
import { validProviderRequest } from "./fixtures.js";

const LargestPdfBytes = 10_485_760;
describe("the media of one provider request", () => {
  test("replaces the oldest images over the model's image count and never counts a plain text document", async () => {
    const stored = {
      att_first: png(10, 10),
      att_notes: new TextEncoder().encode("the notes"),
      att_second: png(20, 20),
      att_third: png(30, 30),
    };

    const settled = await settle(
      [[image("att_first"), document("att_notes", "text/plain")], [image("att_second"), image("att_third")]],
      stored,
      { imageCountLimit: 2 },
    );

    expect(settled).toEqual([
      { kind: "text", text: RemovedImageNote },
      { kind: "text", text: "the notes" },
      { kind: "image", mediaType: "image/png", data: stored.att_second },
      { kind: "image", mediaType: "image/png", data: stored.att_third },
    ]);
  });

  test("counts the images of tool results with a user's and replaces the oldest wherever each stands", async () => {
    const stored = {
      att_sent: png(10, 10),
      att_viewed_first: png(20, 20),
      att_viewed_then: png(30, 30),
      att_sent_last: png(40, 40),
    };
    const viewed = (modelToolCallId: string, ...parts: ({ text: string } | { attachmentRef: string })[]): ProviderContextItem => ({
      toolResult: {
        modelToolCallId,
        isError: false,
        text: undefined,
        parts: parts.map((part) => "text" in part
          ? { text: part.text, media: undefined }
          : { text: undefined, media: { attachmentRef: part.attachmentRef, mime: "image/png" } }),
      },
    });
    const call = (modelToolCallId: string): ProviderContextItem => ({ toolCall: { modelToolCallId, name: "view_image", inputJson: "{}" } });

    const settled = await settleContext(
      [
        { role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER, content: [image("att_sent")] },
        {
          role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
          content: [
            call("call_first"),
            call("call_then"),
            viewed("call_first", { attachmentRef: "att_viewed_first" }),
            viewed("call_then", { text: "here" }, { attachmentRef: "att_viewed_then" }),
          ],
        },
        { role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER, content: [image("att_sent_last")] },
      ],
      stored,
      { imageCountLimit: 2 },
    );

    expect(settled).toEqual([
      { kind: "text", text: RemovedImageNote },
      { kind: "text", text: RemovedImageNote },
      { kind: "image", mediaType: "image/png", data: stored.att_viewed_then },
      { kind: "image", mediaType: "image/png", data: stored.att_sent_last },
    ]);
  });

  test("under a pixel rule, replaces the oldest images while more than the allowed count remain and one is over the edge", async () => {
    const rule = { imagePixelRule: { aboveImageCount: 2, maxEdgePx: 2000 } };
    const small = png(2000, 2000);
    const removed: ResolvedRequestMedia = { kind: "text", text: RemovedImageNote };
    const kept = (data: Uint8Array): ResolvedRequestMedia => ({ kind: "image", mediaType: "image/png", data });

    for (const oversized of [png(2001, 10), png(10, 2001), jpeg(2001, 10), gif(10, 2001), webpExtended(2001, 10), webpLossless(10, 2001), webpLossy(2001, 10)]) {
      expect(await settle([[image("a"), image("b"), image("c")]], { a: small, b: small, c: oversized }, rule)).toEqual([
        removed,
        kept(small),
        kept(oversized),
      ]);
      expect(await settle([[image("a"), image("b"), image("c"), image("d")]], { a: oversized, b: small, c: small, d: small }, rule)).toEqual([
        removed,
        kept(small),
        kept(small),
        kept(small),
      ]);
      expect(await settle([[image("a"), image("b")]], { a: oversized, b: small }, rule)).toEqual([
        kept(oversized),
        kept(small),
      ]);
    }
    expect(await settle([[image("a"), image("b"), image("c")]], { a: small, b: small, c: small }, rule)).toEqual([
      kept(small),
      kept(small),
      kept(small),
    ]);
    expect(await settle([[image("a"), image("b"), image("c")]], { a: small, b: small, c: png(2001, 10) }, {})).toEqual([
      kept(small),
      kept(small),
      kept(png(2001, 10)),
    ]);
  });

  test("past the trigger, replaces the oldest images and PDFs until their encoded bytes are within the target", async () => {
    const budget = { budget: { triggerBytes: 1000, targetBytes: 600 } };
    const fourHundred = new Uint8Array(300).fill(1);
    const fourHundredFour = new Uint8Array(301).fill(2);
    const twoHundred = new Uint8Array(150).fill(3);
    const notes = new Uint8Array(4000).fill(0x61);

    expect(await settle(
      [[image("a"), document("b", "application/pdf"), document("notes", "text/plain"), image("c")]],
      { a: fourHundred, b: pdf(1, fourHundred), notes, c: twoHundred },
      budget,
    )).toEqual([
      { kind: "image", mediaType: "image/png", data: fourHundred },
      { kind: "pdf", data: fourHundred },
      { kind: "text", text: "a".repeat(4000) },
      { kind: "image", mediaType: "image/png", data: twoHundred },
    ]);
    expect(await settle(
      [[image("a"), document("b", "application/pdf")], [image("c")]],
      { a: fourHundredFour, b: pdf(1, fourHundred), c: twoHundred },
      budget,
    )).toEqual([
      { kind: "text", text: RemovedImageNote },
      { kind: "pdf", data: fourHundred },
      { kind: "image", mediaType: "image/png", data: twoHundred },
    ]);
    expect(await settle(
      [[document("a", "application/pdf"), image("b")], [image("c")]],
      { a: pdf(1, fourHundred), b: fourHundredFour, c: twoHundred },
      budget,
    )).toEqual([
      { kind: "text", text: RemovedDocumentNote },
      { kind: "text", text: RemovedImageNote },
      { kind: "image", mediaType: "image/png", data: twoHundred },
    ]);
  });

  test("replaces the oldest PDFs while the pages stated for the remaining PDFs are more than the model reads", async () => {
    const stored = { a: pdf(3), b: pdf(4), c: pdf(2), d: png(10, 10) };
    const content = [[document("a", "application/pdf"), image("d"), document("b", "application/pdf")], [document("c", "application/pdf")]];

    expect(await settle(content, stored, { pdfPageLimit: 9 })).toEqual([
      { kind: "pdf", data: stored.a.data },
      { kind: "image", mediaType: "image/png", data: stored.d },
      { kind: "pdf", data: stored.b.data },
      { kind: "pdf", data: stored.c.data },
    ]);
    expect(await settle(content, stored, { pdfPageLimit: 6 })).toEqual([
      { kind: "text", text: RemovedDocumentNote },
      { kind: "image", mediaType: "image/png", data: stored.d },
      { kind: "pdf", data: stored.b.data },
      { kind: "pdf", data: stored.c.data },
    ]);
    expect(await settle(content, stored, { pdfPageLimit: 5 })).toEqual([
      { kind: "text", text: RemovedDocumentNote },
      { kind: "image", mediaType: "image/png", data: stored.d },
      { kind: "text", text: RemovedDocumentNote },
      { kind: "pdf", data: stored.c.data },
    ]);
  });

  test("replaces the older of two PDFs of 60 pages for a model that reads 100 and keeps a PDF of no pages", async () => {
    const stored = { older: pdf(60), blank: pdf(0), later: pdf(60), short: pdf(40) };
    const three = (last: "later" | "short") => [[document("older", "application/pdf"), document("blank", "application/pdf")], [document(last, "application/pdf")]];

    expect(await settle([[document("older", "application/pdf")], [document("later", "application/pdf")]], stored, { pdfPageLimit: 100 })).toEqual([
      { kind: "text", text: RemovedDocumentNote },
      { kind: "pdf", data: stored.later.data },
    ]);
    expect(await settle(three("later"), stored, { pdfPageLimit: 100 })).toEqual([
      { kind: "text", text: RemovedDocumentNote },
      { kind: "pdf", data: stored.blank.data },
      { kind: "pdf", data: stored.later.data },
    ]);
    expect(await settle(three("short"), stored, { pdfPageLimit: 100 })).toEqual([
      { kind: "pdf", data: stored.older.data },
      { kind: "pdf", data: stored.blank.data },
      { kind: "pdf", data: stored.short.data },
    ]);
  });

  test("fails on a PDF whose pages are not stated as a count, and never takes it for a PDF of no pages", async () => {
    const outcomes: Record<string, string> = {};
    for (const [name, stated] of Object.entries({ none: undefined, negative: -1, fraction: 1.5, "not a number": Number.NaN, "past the safe integers": 2 ** 53 })) {
      const stored = { counted: pdf(60), uncounted: { data: new Uint8Array([7]), pdfPageCount: stated } };
      outcomes[name] = await settle([[document("counted", "application/pdf")], [document("uncounted", "application/pdf")]], stored, { pdfPageLimit: 100 })
        .then(() => "settled", (error: Error) => error.message);
    }
    const refused = "a PDF attachment states no valid page count";
    expect(outcomes).toEqual({ none: refused, negative: refused, fraction: refused, "not a number": refused, "past the safe integers": refused });
  });

  test("reads an image's width and height from its header", () => {
    expect([png(640, 480), jpeg(641, 481), gif(642, 482), webpExtended(643, 483), webpLossless(644, 484), webpLossy(645, 485)].map(imageSize)).toEqual([
      { width: 640, height: 480 },
      { width: 641, height: 481 },
      { width: 642, height: 482 },
      { width: 643, height: 483 },
      { width: 644, height: 484 },
      { width: 645, height: 485 },
    ]);
    expect(imageSize(new Uint8Array([1, 2, 3, 4]))).toBeUndefined();
  });
});

describe("attachments read from the Agent Controller", () => {
  test("asks under the request's own scope and takes the largest PDF whole in one answer", async () => {
    const largest = new Uint8Array(LargestPdfBytes).fill(0x25);
    const asked: { request: ResolveAttachmentRequest; authorization: unknown }[] = [];
    const controller = await agentController((call, answer) => {
      asked.push({ request: call.request, authorization: call.metadata.get("authorization") });
      answer(null, { resolved: { mediaType: "application/pdf", data: Buffer.from(largest), pdfPageCount: 3 } });
    });
    const source = new AgentControllerMediaSource({ address: controller.address, roleToken: "role-token" });
    try {
      const request = validProviderRequest();

      const fetched = await source.fetch({ request, runtimeId: "runtime-1", attachmentRef: "att_largest", deadline: Date.now() + 20_000 });

      expect([fetched?.mediaType, fetched?.pdfPageCount]).toEqual(["application/pdf", 3]);
      expect(Buffer.from(fetched!.data).equals(Buffer.from(largest))).toBe(true);
      expect(asked).toEqual([{
        request: {
          scope: {
            workspaceId: request.workspaceId,
            sessionId: request.sessionId,
            sessionThreadId: request.sessionThreadId,
            binding: {
              bindingId: request.bindingId,
              bindingGeneration: request.bindingGeneration,
              targetRuntimeId: "runtime-1",
              runtimeProcessId: request.runtimeProcessId,
            },
          },
          attachmentId: "att_largest",
        },
        authorization: ["bearer role-token"],
      }]);
    } finally {
      await source.close();
      controller.stop();
    }
  });

  test("takes an answer of exactly 10 MiB and 64 KiB and fails the read on one byte more, a refused call or an answer without an outcome", async () => {
    const framing = 29;
    const atTheBound: ResolveAttachmentResponse = { resolved: { mediaType: "application/pdf", data: Buffer.alloc(10_551_296 - framing), pdfPageCount: 3 } };
    expect(ResolveAttachmentResponseMessage.encode(atTheBound).finish().length).toBe(10_551_296);
    const answers: ((answer: sendUnaryData<ResolveAttachmentResponse>) => void)[] = [
      (answer) => answer(null, atTheBound),
      (answer) => answer(null, { resolved: { mediaType: "application/pdf", data: Buffer.alloc(10_551_296 - framing + 1), pdfPageCount: 3 } }),
      (answer) => answer({ code: status.INTERNAL, details: "internal error" }),
      (answer) => answer(null, {}),
      (answer) => answer(null, { unavailable: {} }),
    ];
    const controller = await agentController((_call, answer) => answers.shift()!(answer));
    const source = new AgentControllerMediaSource({ address: controller.address, roleToken: "role-token" });
    const fetch = () => source.fetch({ request: validProviderRequest(), runtimeId: "runtime-1", attachmentRef: "att_1", deadline: Date.now() + 20_000 });
    const failureOf = (read: Promise<unknown>) => read.then(() => undefined, (error: unknown) => error);
    try {
      expect((await fetch())?.data.length).toBe(10_551_296 - framing);
      expect(await failureOf(fetch())).toMatchObject({ code: status.RESOURCE_EXHAUSTED });
      expect(await failureOf(fetch())).toMatchObject({ code: status.INTERNAL });
      expect(await failureOf(fetch())).toMatchObject({ message: "Agent Controller attachment answer names no outcome" });
      expect(await fetch()).toBeUndefined();
    } finally {
      await source.close();
      controller.stop();
    }
  });

  test("hands on the pages the answer states for a PDF and fails the read of a PDF whose pages are not stated as a count", async () => {
    const data = Buffer.from([1, 2, 3]);
    const answers: ResolveAttachmentResponse[] = [
      { resolved: { mediaType: "application/pdf", data, pdfPageCount: 60 } },
      { resolved: { mediaType: "application/pdf", data, pdfPageCount: 0 } },
      { resolved: { mediaType: "image/png", data } },
      { resolved: { mediaType: "application/pdf", data } },
      { resolved: { mediaType: "application/pdf", data, pdfPageCount: -1 } },
    ];
    const controller = await agentController((_call, answer) => answer(null, answers.shift()!));
    const source = new AgentControllerMediaSource({ address: controller.address, roleToken: "role-token" });
    const read = (from: AgentControllerMediaSource) =>
      from.fetch({ request: validProviderRequest(), runtimeId: "runtime-1", attachmentRef: "att_1", deadline: Date.now() + 20_000 })
        .then((fetched) => [fetched?.mediaType, fetched?.pdfPageCount], (error: Error) => error.message);
    const refused = "a PDF attachment states no valid page count";
    try {
      expect([await read(source), await read(source), await read(source), await read(source), await read(source)]).toEqual([
        ["application/pdf", 60],
        ["application/pdf", 0],
        ["image/png", undefined],
        refused,
        refused,
      ]);
    } finally {
      await source.close();
      controller.stop();
    }

    const fraction: AgentControllerAttachmentClient = {
      resolveAttachment: (_request, _metadata, _options, callback) => {
        callback(null, { resolved: { mediaType: "application/pdf", data, pdfPageCount: 1.5 } });
        return { cancel: () => undefined };
      },
    };
    expect(await read(new AgentControllerMediaSource({ address: "127.0.0.1:1", roleToken: "role-token", client: fraction }))).toEqual(refused);
  });

  test("closing ends a read still waiting for its answer", async () => {
    let arrived!: () => void;
    const waiting = new Promise<void>((resolve) => {
      arrived = resolve;
    });
    const controller = await agentController(() => arrived());
    const source = new AgentControllerMediaSource({ address: controller.address, roleToken: "role-token" });
    try {
      const read = source.fetch({ request: validProviderRequest(), runtimeId: "runtime-1", attachmentRef: "att_1", deadline: Date.now() + 20_000 });
      const outcome = read.then(() => "answered", (error: { code?: unknown }) => error.code);
      await waiting;

      await source.close();

      expect(await outcome).toBe(status.CANCELLED);
    } finally {
      controller.stop();
    }
  });
});

describe("the request media budget settings", () => {
  const settings = (env: Record<string, string>) => parseProviderGatewaySettings({ TETRAL_PROVIDER_GATEWAY_GRPC_ADDR: "127.0.0.1:0", ...env });

  test("default to a 26,214,400 byte trigger and a 15,728,640 byte target", () => {
    expect(settings({})).toMatchObject({
      ok: true,
      settings: { requestMediaTriggerBytes: 26_214_400, requestMediaTargetBytes: 15_728_640 },
    });
    expect(settings({
      TETRAL_GATEWAY_REQUEST_MEDIA_TRIGGER_BYTES: "13981017",
      TETRAL_GATEWAY_REQUEST_MEDIA_TARGET_BYTES: "13981016",
    })).toMatchObject({
      ok: true,
      settings: { requestMediaTriggerBytes: 13_981_017, requestMediaTargetBytes: 13_981_016 },
    });
  });

  test("refuse a target under one largest attachment or not under the trigger", () => {
    for (const env of [
      { TETRAL_GATEWAY_REQUEST_MEDIA_TARGET_BYTES: "13981015" },
      { TETRAL_GATEWAY_REQUEST_MEDIA_TRIGGER_BYTES: "15728640" },
      { TETRAL_GATEWAY_REQUEST_MEDIA_TRIGGER_BYTES: "14000000", TETRAL_GATEWAY_REQUEST_MEDIA_TARGET_BYTES: "14000001" },
      { TETRAL_GATEWAY_REQUEST_MEDIA_TRIGGER_BYTES: "many" },
    ]) {
      expect(settings(env)).toEqual({ ok: false, problem: "invalid provider gateway request media budget" });
    }
  });
});

function image(attachmentRef: string): ProviderContextItem {
  return { media: { attachmentRef, mime: "image/png" } };
}

function document(attachmentRef: string, mime: string): ProviderContextItem {
  return { media: { attachmentRef, mime } };
}

interface StoredPdf {
  readonly data: Uint8Array;
  readonly pdfPageCount: number | undefined;
}

function pdf(pages: number, data: Uint8Array = new TextEncoder().encode(`a PDF of ${pages} pages`)): StoredPdf {
  return { data, pdfPageCount: pages };
}

function settle(
  entries: ProviderContextItem[][],
  stored: Record<string, Uint8Array | StoredPdf>,
  overrides: Partial<RequestMediaPolicy>,
) {
  return settleContext(entries.map((content) => ({ role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER, content })), stored, overrides);
}

function settleContext(
  context: ProviderRequest["context"],
  stored: Record<string, Uint8Array | StoredPdf>,
  overrides: Partial<RequestMediaPolicy>,
) {
  const request: ProviderRequest = validProviderRequest({ context });
  return settleRequestMedia(
    request,
    {
      providerId: "anthropic",
      modelId: "claude-opus-5-5",
      supportedMedia: { exactMimes: ["application/pdf"], mimePrefixes: ["image/"] },
      imageCountLimit: 100,
      pdfPageLimit: 100,
      budget: { triggerBytes: 26_214_400, targetBytes: 15_728_640 },
      ...overrides,
    },
    async (reference) => {
      const held = stored[reference.attachmentRef]!;
      return held instanceof Uint8Array ? { mediaType: reference.mime, data: held } : { mediaType: reference.mime, ...held };
    },
  );
}

async function agentController(
  resolveAttachment: (
    call: ServerUnaryCall<ResolveAttachmentRequest, ResolveAttachmentResponse>,
    answer: sendUnaryData<ResolveAttachmentResponse>,
  ) => void,
): Promise<{ readonly address: string; readonly stop: () => void }> {
  const server = new Server({
    "grpc.max_send_message_length": -1,
    "grpc.max_receive_message_length": -1,
  });
  server.addService(AgentControllerServiceService, { resolveAttachment } as unknown as AgentControllerServiceServer);
  const port = await new Promise<number>((resolve, reject) => {
    server.bindAsync("127.0.0.1:0", ServerCredentials.createInsecure(), (error, bound) => {
      if (error !== null) {
        reject(error);
        return;
      }
      resolve(bound);
    });
  });
  return { address: `127.0.0.1:${port}`, stop: () => server.forceShutdown() };
}

function bytes(...parts: (string | readonly number[])[]): Uint8Array {
  const encoded = parts.map((part) => typeof part === "string" ? Buffer.from(part, "latin1") : Uint8Array.from(part));
  const out = new Uint8Array(encoded.reduce((sum, part) => sum + part.length, 0));
  let at = 0;
  for (const part of encoded) {
    out.set(part, at);
    at += part.length;
  }
  return out;
}

function big(value: number, width: number): number[] {
  return Array.from({ length: width }, (_, index) => (value >>> (8 * (width - 1 - index))) & 0xff);
}

function little(value: number, width: number): number[] {
  return big(value, width).reverse();
}

function png(width: number, height: number): Uint8Array {
  return bytes([0x89], "PNG", [0x0d, 0x0a, 0x1a, 0x0a], big(13, 4), "IHDR", big(width, 4), big(height, 4), [8, 6, 0, 0, 0]);
}

function jpeg(width: number, height: number): Uint8Array {
  return bytes(
    [0xff, 0xd8],
    [0xff, 0xe0], big(16, 2), "JFIF", [0, 1, 1, 0, 0, 1, 0, 1, 0, 0],
    [0xff, 0xc0], big(17, 2), [8], big(height, 2), big(width, 2), [3, 1, 0x22, 0, 2, 0x11, 1, 3, 0x11, 1],
  );
}

function gif(width: number, height: number): Uint8Array {
  return bytes("GIF89a", little(width, 2), little(height, 2), [0, 0, 0]);
}

function webpExtended(width: number, height: number): Uint8Array {
  return bytes("RIFF", little(22, 4), "WEBP", "VP8X", little(10, 4), [0, 0, 0, 0], little(width - 1, 3), little(height - 1, 3));
}

function webpLossless(width: number, height: number): Uint8Array {
  return bytes("RIFF", little(22, 4), "WEBP", "VP8L", little(10, 4), [0x2f], little((width - 1) | ((height - 1) << 14), 4), [0, 0, 0, 0, 0]);
}

function webpLossy(width: number, height: number): Uint8Array {
  return bytes("RIFF", little(22, 4), "WEBP", "VP8 ", little(10, 4), [0, 0, 0], [0x9d, 0x01, 0x2a], little(width, 2), little(height, 2));
}
