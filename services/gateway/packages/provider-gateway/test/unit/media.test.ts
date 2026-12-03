import { describe, expect, test } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import { deflateSync } from "node:zlib";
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
import type { RequestMediaPolicy } from "../../src/media.js";
import { imageSize, pdfPageCount } from "../../src/media-measure.js";
import type { ResolvedRequestMedia } from "@tetral/gateway-lowering/src/request.js";
import { validProviderRequest } from "./fixtures.js";

const LargestPdfBytes = 10_485_760;
const admittedPdfs = new URL("../../../../../../testdata/admitted-pdfs/", import.meta.url);

function admittedPdf(name: string): { readonly pages: number; readonly pdf: Uint8Array } {
  const vector = JSON.parse(readFileSync(new URL(`${name}.json`, admittedPdfs), "utf8")) as { pages: number; pdf_base64: string };
  return { pages: vector.pages, pdf: new Uint8Array(Buffer.from(vector.pdf_base64, "base64")) };
}

function withFilterNames(pdf: Uint8Array, names: Readonly<Record<string, string>>): Uint8Array {
  let text = Buffer.from(pdf).toString("latin1");
  for (const [long, other] of Object.entries(names)) {
    text = text.replaceAll(`/${long}`, `/${other}`.padEnd(long.length + 1));
  }
  return new Uint8Array(Buffer.from(text, "latin1"));
}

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
      { a: fourHundred, b: fourHundred, notes, c: twoHundred },
      budget,
    )).toEqual([
      { kind: "image", mediaType: "image/png", data: fourHundred },
      { kind: "pdf", data: fourHundred },
      { kind: "text", text: "a".repeat(4000) },
      { kind: "image", mediaType: "image/png", data: twoHundred },
    ]);
    expect(await settle(
      [[image("a"), document("b", "application/pdf")], [image("c")]],
      { a: fourHundredFour, b: fourHundred, c: twoHundred },
      budget,
    )).toEqual([
      { kind: "text", text: RemovedImageNote },
      { kind: "pdf", data: fourHundred },
      { kind: "image", mediaType: "image/png", data: twoHundred },
    ]);
    expect(await settle(
      [[document("a", "application/pdf"), image("b")], [image("c")]],
      { a: fourHundred, b: fourHundredFour, c: twoHundred },
      budget,
    )).toEqual([
      { kind: "text", text: RemovedDocumentNote },
      { kind: "text", text: RemovedImageNote },
      { kind: "image", mediaType: "image/png", data: twoHundred },
    ]);
  });

  test("replaces the oldest PDFs while the remaining PDFs hold more pages than the model reads", async () => {
    const stored = { a: pdfWithTable(3), b: pdfWithStreams(4, "predicted"), c: pdfWithStreams(2, "plain"), d: png(10, 10) };
    const content = [[document("a", "application/pdf"), image("d"), document("b", "application/pdf")], [document("c", "application/pdf")]];

    expect(await settle(content, stored, { pdfPageLimit: 9 })).toEqual([
      { kind: "pdf", data: stored.a },
      { kind: "image", mediaType: "image/png", data: stored.d },
      { kind: "pdf", data: stored.b },
      { kind: "pdf", data: stored.c },
    ]);
    expect(await settle(content, stored, { pdfPageLimit: 6 })).toEqual([
      { kind: "text", text: RemovedDocumentNote },
      { kind: "image", mediaType: "image/png", data: stored.d },
      { kind: "pdf", data: stored.b },
      { kind: "pdf", data: stored.c },
    ]);
    expect(await settle(content, stored, { pdfPageLimit: 5 })).toEqual([
      { kind: "text", text: RemovedDocumentNote },
      { kind: "image", mediaType: "image/png", data: stored.d },
      { kind: "text", text: RemovedDocumentNote },
      { kind: "pdf", data: stored.c },
    ]);
  });

  test("replaces the older of two PDFs of 60 pages for a model that reads 100, however each spells its page count", async () => {
    const stored = { plain: pdfWithTable(60), commented: pdfOfPageTree("<< /Type /Pages /Count % the pages of this tree\n 60 /Kids [] >>") };
    for (const [older, later] of [["plain", "commented"], ["commented", "plain"]] as const) {
      expect(await settle([[document(older, "application/pdf")], [document(later, "application/pdf")]], stored, { pdfPageLimit: 100 })).toEqual([
        { kind: "text", text: RemovedDocumentNote },
        { kind: "pdf", data: stored[later] },
      ]);
    }
  });

  test("reads a PDF's page count from the root of its page tree by the syntax of PDF", () => {
    const counted = [
      pdfOfPageTree("<< /Type /Pages /Count % the pages of this tree\n 60 /Kids [] >>"),
      pdfOfPageTree("<</Type/Pages/Count\r\n\t\f60/Kids[]>>"),
      pdfOfPageTree("<< /Type /Pages /Cou#6Et 60 /Kids [] >>"),
      pdfOfPageTree("<< /Type /Pages /Count 3 0 R /Kids [] >>", "% the count of the tree\n60"),
      pdfOfPageTree("<< /Type /Pages /Resources << /Count 7 >> /Kids [] /Count 60 >>"),
      pdfOfPageTree("<< /Type /Pages /Count 60 /Kids [] /Resources << /Count 7 >> >>"),
      pdfOfPageTree("<< /Type /Pages /Title (a title with /Count 7 and \\( one bracket) /Count 60 /Kids [] >>"),
      pdfOfPageTree("<< /Type /Pages /Count 60 % >> no end of the dictionary\n /Kids [] >>"),
      pdfOfPageTree("<< /Type /Pages /Kids [] /Count 60 >>").map((byte) => (byte === 0x0a ? 0x0d : byte)),
    ];
    expect(counted.map(pdfPageCount)).toEqual([60, 60, 60, 60, 60, 60, 60, 60, 60]);
    const uncounted = [
      pdfOfPageTree("<< /Type /Pages /Kids [] >>"),
      pdfOfPageTree("<< /Type /Pages /Count -60 /Kids [] >>"),
      pdfOfPageTree("<< /Type /Pages /Count (60) /Kids [] >>"),
      pdfOfPageTree("<< /Type /Pages /Count 60 /Kids [] "),
    ];
    expect(uncounted.map(pdfPageCount)).toEqual([0, 0, 0, 0]);
  });

  test("counts the pages the entry counted in every PDF it admitted, however the PDF stores its cross-reference and object streams", () => {
    const stored = [
      "ascii-85",
      "ascii-85-over-lzw",
      "ascii-hex",
      "ascii-hex-over-flate",
      "flate",
      "flate-with-a-filter-of-each-row",
      "flate-with-the-tiff-predictor",
      "length-in-an-object-of-its-own",
      "lzw",
      "lzw-without-early-change",
      "page-added-in-a-later-section",
      "run-length",
      "unfiltered",
    ];
    expect(readdirSync(admittedPdfs).map((file) => file.replace(/\.json$/, "")).sort()).toEqual(stored);
    const counted = (read: (pdf: Uint8Array) => Uint8Array) =>
      Object.fromEntries(stored.map((name) => [name, pdfPageCount(read(admittedPdf(name).pdf))]));
    const admitted = Object.fromEntries(stored.map((name) => [name, admittedPdf(name).pages]));
    expect(admitted).toEqual(Object.fromEntries(stored.map((name) => [name, 60])));
    expect(counted((pdf) => pdf)).toEqual(admitted);

    const abbreviated = { ASCIIHexDecode: "AHx", ASCII85Decode: "A85", FlateDecode: "Fl", LZWDecode: "LZW", RunLengthDecode: "RL" };
    expect(counted((pdf) => withFilterNames(pdf, abbreviated))).toEqual(admitted);
    const unknown = { ASCIIHexDecode: "Hex", ASCII85Decode: "Base85", FlateDecode: "Deflate", LZWDecode: "Welch", RunLengthDecode: "Runs" };
    expect(counted((pdf) => withFilterNames(pdf, unknown))).toEqual({
      ...Object.fromEntries(stored.map((name) => [name, 0])),
      unfiltered: 60,
    });
  });

  test("reads an image's width and height from its header and a PDF's pages from its page tree", () => {
    expect([png(640, 480), jpeg(641, 481), gif(642, 482), webpExtended(643, 483), webpLossless(644, 484), webpLossy(645, 485)].map(imageSize)).toEqual([
      { width: 640, height: 480 },
      { width: 641, height: 481 },
      { width: 642, height: 482 },
      { width: 643, height: 483 },
      { width: 644, height: 484 },
      { width: 645, height: 485 },
    ]);
    expect(imageSize(new Uint8Array([1, 2, 3, 4]))).toBeUndefined();
    expect([pdfWithTable(7), pdfWithStreams(11, "plain"), pdfWithStreams(13, "predicted"), new TextEncoder().encode("not a PDF")].map(pdfPageCount)).toEqual([7, 11, 13, 0]);
  });
});

describe("attachments read from the Agent Controller", () => {
  test("asks under the request's own scope and takes the largest PDF whole in one answer", async () => {
    const largest = pdfWithTable(3, LargestPdfBytes);
    expect(largest.length).toBe(LargestPdfBytes);
    const asked: { request: ResolveAttachmentRequest; authorization: unknown }[] = [];
    const controller = await agentController((call, answer) => {
      asked.push({ request: call.request, authorization: call.metadata.get("authorization") });
      answer(null, { resolved: { mediaType: "application/pdf", data: Buffer.from(largest) } });
    });
    const source = new AgentControllerMediaSource({ address: controller.address, roleToken: "role-token" });
    try {
      const request = validProviderRequest();

      const fetched = await source.fetch({ request, runtimeId: "runtime-1", attachmentRef: "att_largest", deadline: Date.now() + 20_000 });

      expect(fetched?.mediaType).toBe("application/pdf");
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
    const framing = 27;
    const atTheBound: ResolveAttachmentResponse = { resolved: { mediaType: "application/pdf", data: Buffer.alloc(10_551_296 - framing) } };
    expect(ResolveAttachmentResponseMessage.encode(atTheBound).finish().length).toBe(10_551_296);
    const answers: ((answer: sendUnaryData<ResolveAttachmentResponse>) => void)[] = [
      (answer) => answer(null, atTheBound),
      (answer) => answer(null, { resolved: { mediaType: "application/pdf", data: Buffer.alloc(10_551_296 - framing + 1) } }),
      (answer) => answer({ code: status.INTERNAL, details: "internal error" }),
      (answer) => answer(null, {}),
      (answer) => answer(null, { unavailable: {} }),
    ];
    const controller = await agentController((_call, answer) => answers.shift()!(answer));
    const source = new AgentControllerMediaSource({ address: controller.address, roleToken: "role-token" });
    const fetch = () => source.fetch({ request: validProviderRequest(), runtimeId: "runtime-1", attachmentRef: "att_1", deadline: Date.now() + 20_000 });
    try {
      expect((await fetch())?.data.length).toBe(10_551_296 - framing);
      await expect(fetch()).rejects.toMatchObject({ code: status.RESOURCE_EXHAUSTED });
      await expect(fetch()).rejects.toMatchObject({ code: status.INTERNAL });
      await expect(fetch()).rejects.toThrow("Agent Controller attachment answer names no outcome");
      expect(await fetch()).toBeUndefined();
    } finally {
      await source.close();
      controller.stop();
    }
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

function settle(
  entries: ProviderContextItem[][],
  stored: Record<string, Uint8Array>,
  overrides: Partial<RequestMediaPolicy>,
) {
  const request: ProviderRequest = validProviderRequest({
    context: entries.map((content) => ({ role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER, content })),
  });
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
    async (reference) => ({ mediaType: reference.mime, data: stored[reference.attachmentRef]! }),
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

function pdfWithTable(pages: number, totalBytes?: number): Uint8Array {
  return pdfOfPageTree(`<< /Type /Pages /Count ${pages} /Kids [] >>`, undefined, totalBytes);
}

function pdfOfPageTree(tree: string, third?: string, totalBytes?: number): Uint8Array {
  const objects = ["<< /Type /Catalog /Pages 2 0 R >>", tree, ...(third === undefined ? [] : [third])];
  const head = "%PDF-1.4\n";
  const tail = (padding: number) => {
    let body = head + (padding > 0 ? `%${"p".repeat(padding - 2)}\n` : "");
    const offsets: number[] = [];
    for (const [index, object] of objects.entries()) {
      offsets.push(body.length);
      body += `${index + 1} 0 obj\n${object}\nendobj\n`;
    }
    const table = body.length;
    body += `xref\n0 ${objects.length + 1}\n0000000000 65535 f \n${offsets.map((offset) => `${String(offset).padStart(10, "0")} 00000 n \n`).join("")}`;
    body += `trailer\n<< /Size ${objects.length + 1} /Root 1 0 R >>\nstartxref\n${table}\n%%EOF\n`;
    return body;
  };
  if (totalBytes === undefined) {
    return bytes(tail(0));
  }
  let padding = totalBytes - tail(0).length;
  while (tail(padding).length > totalBytes) {
    padding -= 1;
  }
  const body = tail(padding);
  return bytes(body, " ".repeat(totalBytes - body.length));
}

function pdfWithStreams(pages: number, rows: "plain" | "predicted"): Uint8Array {
  const packed = ["<< /Type /Catalog /Pages 2 0 R >>", `<< /Type /Pages /Count ${pages} /Kids [] >>`];
  const index = `1 0 2 ${packed[0]!.length + 1} `;
  const pack = deflateSync(bytes(index, packed.join(" ")));
  const chunks: Uint8Array[] = [bytes("%PDF-1.5\n")];
  const length = () => chunks.reduce((sum, chunk) => sum + chunk.length, 0);
  const packAt = length();
  chunks.push(bytes(`3 0 obj\n<< /Type /ObjStm /N 2 /First ${index.length} /Length ${pack.length} /Filter /FlateDecode >>\nstream\n`), pack, bytes("\nendstream\nendobj\n"));
  const tableAt = length();
  const entries = [
    [0, 0, 255],
    [2, 3, 0],
    [2, 3, 1],
    [1, packAt, 0],
    [1, tableAt, 0],
  ].map(([kind, second, third]) => [kind!, ...big(second!, 2), third!]);
  const filtered = rows === "plain"
    ? entries.flat()
    : entries.flatMap((entry, row) => [2, ...entry.map((value, column) => (value - (row === 0 ? 0 : entries[row - 1]![column]!)) & 0xff)]);
  const table = deflateSync(Uint8Array.from(filtered));
  const predictor = rows === "plain" ? "" : " /DecodeParms << /Predictor 12 /Columns 4 >>";
  chunks.push(
    bytes(`4 0 obj\n<< /Type /XRef /Size 5 /W [1 2 1] /Root 1 0 R /Length ${table.length} /Filter /FlateDecode${predictor} >>\nstream\n`),
    table,
    bytes(`\nendstream\nendobj\nstartxref\n${tableAt}\n%%EOF\n`),
  );
  const out = new Uint8Array(length());
  let at = 0;
  for (const chunk of chunks) {
    out.set(chunk, at);
    at += chunk.length;
  }
  return out;
}
