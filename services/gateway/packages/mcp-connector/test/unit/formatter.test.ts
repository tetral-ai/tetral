import { describe, expect, test } from "bun:test";
import {
  MCP_RESULT_JSON_MAX_BYTES,
  MCP_RESULT_MEDIA_MAX_BYTES,
  prepareMcpToolResult,
} from "../../src/formatter.js";
import { readImageHeader } from "../../src/image-header.js";
import { base64, gifBytes, jpegBytes, pngBytes, webpBytes } from "../fixtures/images.js";

describe("MCP tool result preparation", () => {
  test("keeps content, structuredContent and isError and drops _meta", () => {
    const prepared = prepareMcpToolResult({
      content: [{ type: "text", text: "hello" }, { type: "resource_link", uri: "https://example.com/a", name: "a" }],
      structuredContent: { ok: false },
      isError: true,
      _meta: { trace: "x" },
    });

    expect(prepared).toEqual({
      ok: true,
      resultJson: JSON.stringify({
        content: [{ type: "text", text: "hello" }, { type: "resource_link", uri: "https://example.com/a", name: "a" }],
        structuredContent: { ok: false },
        isError: true,
      }),
      media: [],
      contentItems: 2,
    });
  });

  test("stores images and image blobs and replaces other binary content with a text block", () => {
    const first = pngBytes(10, 20);
    const second = jpegBytes(30, 40);
    const blob = pngBytes(50, 60, 64);
    const audio = new Uint8Array([1, 2, 3]);
    const pdf = new Uint8Array([0x25, 0x50, 0x44, 0x46, 0x2d]);
    const prepared = prepareMcpToolResult({
      content: [
        { type: "image", data: base64(first), mimeType: "image/png" },
        { type: "text", text: "between" },
        { type: "image", data: base64(second), mimeType: "image/jpeg", annotations: { audience: ["user"] } },
        { type: "resource", resource: { uri: "file:///shots/chart.png", mimeType: "image/png", blob: base64(blob) } },
        { type: "audio", data: base64(audio), mimeType: "audio/wav" },
        { type: "resource", resource: { uri: "https://example.com/report.pdf", mimeType: "application/pdf", blob: base64(pdf) } },
        { type: "resource", resource: { uri: "https://example.com/notes.txt", mimeType: "text/plain", text: "notes" } },
      ],
    });

    expect(prepared).toEqual({
      ok: true,
      resultJson: JSON.stringify({
        content: [
          { type: "image", attachment_ref: "", size_bytes: first.byteLength, mimeType: "image/png" },
          { type: "text", text: "between" },
          { type: "image", attachment_ref: "", size_bytes: second.byteLength, mimeType: "image/jpeg" },
          { type: "resource", resource: { uri: "file:///shots/chart.png", mimeType: "image/png", attachment_ref: "", size_bytes: 64 } },
          { type: "text", text: "[Binary MCP content omitted: audio/wav, 3 bytes]" },
          { type: "text", text: "[Binary MCP content omitted: application/pdf, 5 bytes]" },
          { type: "resource", resource: { uri: "https://example.com/notes.txt", mimeType: "text/plain", text: "notes" } },
        ],
      }),
      media: [
        { data: first, mime: "image/png", suggestedFilename: "mcp-image-1.png" },
        { data: second, mime: "image/jpeg", suggestedFilename: "mcp-image-2.jpg" },
        { data: blob, mime: "image/png", suggestedFilename: "chart.png" },
      ],
      contentItems: 7,
    });
  });

  test("accepts media that decode to exactly the limit and refuses one byte more", () => {
    const half = MCP_RESULT_MEDIA_MAX_BYTES / 2;
    const atLimit = prepareMcpToolResult({
      content: [
        { type: "audio", data: base64(new Uint8Array(half)), mimeType: "audio/wav" },
        { type: "resource", resource: { uri: "https://example.com/b.bin", mimeType: "application/octet-stream", blob: base64(new Uint8Array(half)) } },
      ],
    });
    expect(atLimit).toEqual({
      ok: true,
      resultJson: JSON.stringify({
        content: [
          { type: "text", text: `[Binary MCP content omitted: audio/wav, ${half} bytes]` },
          { type: "text", text: `[Binary MCP content omitted: application/octet-stream, ${half} bytes]` },
        ],
      }),
      media: [],
      contentItems: 2,
    });

    const over = prepareMcpToolResult({
      content: [
        { type: "audio", data: base64(new Uint8Array(half)), mimeType: "audio/wav" },
        { type: "image", data: base64(pngBytes(1, 1, half + 1)), mimeType: "image/png" },
      ],
    });
    expect(over).toEqual({ ok: false, message: "the result's media decode to 10485761 bytes; the limit is 10485760 bytes" });
  });

  test("accepts exactly the JSON limit without media and refuses one byte more", () => {
    const empty = JSON.stringify({ content: [{ type: "text", text: "" }, { type: "image", data: "", mimeType: "image/png" }] }).length;
    const image = base64(pngBytes(4, 4));
    const fill = "a".repeat(MCP_RESULT_JSON_MAX_BYTES - empty);
    const atLimit = prepareMcpToolResult({ content: [{ type: "text", text: fill }, { type: "image", data: image, mimeType: "image/png" }] });
    expect(atLimit.ok).toBe(true);

    const over = prepareMcpToolResult({ content: [{ type: "text", text: `${fill}a` }, { type: "image", data: image, mimeType: "image/png" }] });
    expect(over).toEqual({ ok: false, message: "the result is 262145 bytes of JSON without its media; the limit is 262144 bytes" });
  });

  test("omits images larger than the supported models accept", () => {
    const cases: { readonly bytes: Uint8Array; readonly width: number; readonly height: number }[] = [
      { bytes: pngBytes(100, 100, 7_500_001), width: 100, height: 100 },
      { bytes: pngBytes(8_001, 10), width: 8_001, height: 10 },
      { bytes: pngBytes(10, 8_001), width: 10, height: 8_001 },
      { bytes: pngBytes(6_400, 4_801), width: 6_400, height: 4_801 },
    ];
    for (const { bytes, width, height } of cases) {
      expect(prepareMcpToolResult({ content: [{ type: "image", data: base64(bytes), mimeType: "image/png" }] })).toEqual({
        ok: true,
        resultJson: JSON.stringify({ content: [{ type: "text", text: `Image omitted: it is ${bytes.byteLength} bytes and ${width}x${height} pixels, larger than the supported models accept (at most 7500000 bytes, 8000 pixels per side and 30000 patches of 32x32 pixels).` }] }),
        media: [],
        contentItems: 1,
      });
    }
  });

  test("stores an image exactly at the byte, side and patch limits", () => {
    for (const bytes of [pngBytes(100, 100, 7_500_000), pngBytes(8_000, 10), pngBytes(6_400, 4_800)]) {
      const prepared = prepareMcpToolResult({ content: [{ type: "image", data: base64(bytes), mimeType: "image/png" }] });
      expect(prepared).toEqual({
        ok: true,
        resultJson: JSON.stringify({ content: [{ type: "image", attachment_ref: "", size_bytes: bytes.byteLength, mimeType: "image/png" }] }),
        media: [{ data: bytes, mime: "image/png", suggestedFilename: "mcp-image-1.png" }],
        contentItems: 1,
      });
    }
  });

  test("treats an image whose bytes are not its declared type, carry no size or are another type, and audio with image bytes, as binary content", () => {
    const noSize = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 1, 2]);
    const svg = new TextEncoder().encode("<svg/>");
    const prepared = prepareMcpToolResult({
      content: [
        { type: "image", data: base64(jpegBytes(5, 5)), mimeType: "image/png" },
        { type: "image", data: base64(noSize), mimeType: "image/png" },
        { type: "image", data: base64(svg), mimeType: "image/svg+xml" },
        { type: "audio", data: base64(pngBytes(2, 2)), mimeType: "image/png" },
      ],
    });
    expect(prepared).toEqual({
      ok: true,
      resultJson: JSON.stringify({
        content: [
          { type: "text", text: `[Binary MCP content omitted: image/png, ${jpegBytes(5, 5).byteLength} bytes]` },
          { type: "text", text: "[Binary MCP content omitted: image/png, 10 bytes]" },
          { type: "text", text: "[Binary MCP content omitted: image/svg+xml, 6 bytes]" },
          { type: "text", text: `[Binary MCP content omitted: image/png, ${pngBytes(2, 2).byteLength} bytes]` },
        ],
      }),
      media: [],
      contentItems: 4,
    });
  });
});

describe("image header", () => {
  test("reads the type and pixel size of each stored format", () => {
    expect(readImageHeader(pngBytes(640, 480))).toEqual({ mime: "image/png", size: { width: 640, height: 480 } });
    expect(readImageHeader(gifBytes(320, 200))).toEqual({ mime: "image/gif", size: { width: 320, height: 200 } });
    expect(readImageHeader(jpegBytes(1024, 768))).toEqual({ mime: "image/jpeg", size: { width: 1024, height: 768 } });
    expect(readImageHeader(webpBytes("VP8 ", 300, 150))).toEqual({ mime: "image/webp", size: { width: 300, height: 150 } });
    expect(readImageHeader(webpBytes("VP8L", 9000, 16384))).toEqual({ mime: "image/webp", size: { width: 9000, height: 16384 } });
    expect(readImageHeader(webpBytes("VP8X", 20000, 7))).toEqual({ mime: "image/webp", size: { width: 20000, height: 7 } });
  });

  test("returns no size when the header is cut short and no type for other bytes", () => {
    expect(readImageHeader(pngBytes(640, 480).subarray(0, 20))).toEqual({ mime: "image/png", size: undefined });
    expect(readImageHeader(jpegBytes(10, 10).subarray(0, 12))).toEqual({ mime: "image/jpeg", size: undefined });
    expect(readImageHeader(new TextEncoder().encode("plain text"))).toBeUndefined();
  });
});
