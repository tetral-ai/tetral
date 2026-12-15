import { readImageHeader } from "./image-header.js";

export const MCP_RESULT_MEDIA_MAX_BYTES = 10 * 1024 * 1024;
export const MCP_RESULT_JSON_MAX_BYTES = 256 * 1024;
export const MCP_IMAGE_MAX_BYTES = 7_500_000;
export const MCP_IMAGE_MAX_SIDE_PIXELS = 8_000;
export const MCP_IMAGE_MAX_PATCHES = 30_000;

const storedImageMimes: ReadonlySet<string> = new Set(["image/png", "image/jpeg", "image/gif", "image/webp"]);

export interface McpCallToolResult {
  readonly isError?: boolean | undefined;
  readonly content?: readonly McpContentItem[] | undefined;
  readonly structuredContent?: unknown;
  readonly refreshTriggered?: boolean | undefined;
  readonly [key: string]: unknown;
}

export type McpContentItem = { readonly type: string; readonly [key: string]: unknown };

export interface McpInlineMedia {
  readonly data: Uint8Array;
  readonly mime: string;
  readonly suggestedFilename: string;
}

export type PreparedMcpToolResult =
  | { readonly ok: true; readonly resultJson: string; readonly media: readonly McpInlineMedia[]; readonly contentItems: number }
  | { readonly ok: false; readonly message: string };

type Decoded = { readonly bytes: Uint8Array; readonly mime: string };

export function prepareMcpToolResult(result: McpCallToolResult): PreparedMcpToolResult {
  const content = Array.isArray(result.content) ? result.content : [];
  const decoded = new Map<number, Decoded>();
  let mediaBytes = 0;
  const emptied = content.map((block, index) => {
    const binary = binaryOf(block);
    if (binary === undefined) return block;
    const bytes = new Uint8Array(Buffer.from(binary.data, "base64"));
    decoded.set(index, { bytes, mime: binary.mime });
    mediaBytes += bytes.byteLength;
    return binary.emptied;
  });
  if (mediaBytes > MCP_RESULT_MEDIA_MAX_BYTES) {
    return { ok: false, message: `the result's media decode to ${mediaBytes} bytes; the limit is ${MCP_RESULT_MEDIA_MAX_BYTES} bytes` };
  }
  const jsonBytes = Buffer.byteLength(JSON.stringify(withContent(result, emptied)), "utf8");
  if (jsonBytes > MCP_RESULT_JSON_MAX_BYTES) {
    return { ok: false, message: `the result is ${jsonBytes} bytes of JSON without its media; the limit is ${MCP_RESULT_JSON_MAX_BYTES} bytes` };
  }
  const media: McpInlineMedia[] = [];
  const final = content.map((block, index) => {
    const binary = decoded.get(index);
    if (binary === undefined) return block;
    const stored = storedImage(binary, block.type !== "audio");
    if (stored.kind === "omitted") return textBlock(stored.text);
    media.push({ data: binary.bytes, mime: binary.mime, suggestedFilename: suggestedFilename(block, binary.mime, media.length + 1) });
    if (block.type === "image") return { type: "image", attachment_ref: "", size_bytes: binary.bytes.byteLength, mimeType: binary.mime };
    const resource = block.resource as { readonly uri: string };
    return { type: "resource", resource: { uri: resource.uri, mimeType: binary.mime, attachment_ref: "", size_bytes: binary.bytes.byteLength } };
  });
  return { ok: true, resultJson: JSON.stringify(withContent(result, final)), media, contentItems: content.length };
}

function withContent(result: McpCallToolResult, content: readonly unknown[]): Record<string, unknown> {
  return {
    content,
    ...(result.structuredContent === undefined ? {} : { structuredContent: result.structuredContent }),
    ...(result.isError === undefined ? {} : { isError: result.isError }),
  };
}

function binaryOf(block: McpContentItem): { readonly data: string; readonly mime: string; readonly emptied: McpContentItem } | undefined {
  if ((block.type === "image" || block.type === "audio") && typeof block.data === "string") {
    return { data: block.data, mime: typeof block.mimeType === "string" ? block.mimeType : "application/octet-stream", emptied: { ...block, data: "" } };
  }
  const resource = block.type === "resource" ? block.resource as Record<string, unknown> | undefined : undefined;
  if (resource !== undefined && resource !== null && typeof resource.blob === "string") {
    return { data: resource.blob, mime: typeof resource.mimeType === "string" ? resource.mimeType : "application/octet-stream", emptied: { ...block, resource: { ...resource, blob: "" } } };
  }
  return undefined;
}

function storedImage(binary: Decoded, imageCarrier: boolean): { readonly kind: "stored" } | { readonly kind: "omitted"; readonly text: string } {
  const omitted = { kind: "omitted", text: `[Binary MCP content omitted: ${binary.mime}, ${binary.bytes.byteLength} bytes]` } as const;
  if (!imageCarrier || !storedImageMimes.has(binary.mime)) return omitted;
  const header = readImageHeader(binary.bytes);
  if (header === undefined || header.mime !== binary.mime || header.size === undefined) return omitted;
  const { width, height } = header.size;
  if (
    binary.bytes.byteLength > MCP_IMAGE_MAX_BYTES ||
    width > MCP_IMAGE_MAX_SIDE_PIXELS ||
    height > MCP_IMAGE_MAX_SIDE_PIXELS ||
    Math.ceil(width / 32) * Math.ceil(height / 32) > MCP_IMAGE_MAX_PATCHES
  ) {
    return { kind: "omitted", text: `Image omitted: it is ${binary.bytes.byteLength} bytes and ${width}x${height} pixels, larger than the supported models accept (at most ${MCP_IMAGE_MAX_BYTES} bytes, ${MCP_IMAGE_MAX_SIDE_PIXELS} pixels per side and ${MCP_IMAGE_MAX_PATCHES} patches of 32x32 pixels).` };
  }
  return { kind: "stored" };
}

function textBlock(text: string): McpContentItem {
  return { type: "text", text };
}

function suggestedFilename(block: McpContentItem, mime: string, index: number): string {
  if (block.type === "resource") {
    const uri = (block.resource as { readonly uri?: unknown }).uri;
    try {
      const leaf = typeof uri === "string" ? new URL(uri).pathname.split("/").filter(Boolean).at(-1) : undefined;
      if (leaf !== undefined && leaf.length > 0 && Buffer.byteLength(leaf, "utf8") <= 255) return leaf;
    } catch {
    }
    return `mcp-resource-${index}${extensionForMime(mime)}`;
  }
  return `mcp-image-${index}${extensionForMime(mime)}`;
}

function extensionForMime(mime: string): string {
  switch (mime) {
    case "image/png":
      return ".png";
    case "image/jpeg":
      return ".jpg";
    case "image/gif":
      return ".gif";
    default:
      return ".webp";
  }
}
