import { inflateSync } from "node:zlib";

export interface ImageSize {
  readonly width: number;
  readonly height: number;
}

export function imageSize(bytes: Uint8Array): ImageSize | undefined {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  if (startsWith(bytes, [0x89, 0x50, 0x4e, 0x47]) && bytes.length >= 24) {
    return { width: view.getUint32(16), height: view.getUint32(20) };
  }
  if (startsWith(bytes, [0x47, 0x49, 0x46]) && bytes.length >= 10) {
    return { width: view.getUint16(6, true), height: view.getUint16(8, true) };
  }
  if (startsWith(bytes, [0xff, 0xd8])) {
    return jpegSize(bytes, view);
  }
  if (startsWith(bytes, [0x52, 0x49, 0x46, 0x46]) && ascii(bytes, 8, 12) === "WEBP" && bytes.length >= 30) {
    return webpSize(bytes, view);
  }
  return undefined;
}

function startsWith(bytes: Uint8Array, prefix: readonly number[]): boolean {
  return bytes.length >= prefix.length && prefix.every((byte, index) => bytes[index] === byte);
}

function ascii(bytes: Uint8Array, start: number, end: number): string {
  return String.fromCharCode(...bytes.subarray(start, end));
}

function jpegSize(bytes: Uint8Array, view: DataView): ImageSize | undefined {
  let offset = 2;
  while (offset + 4 <= bytes.length) {
    if (bytes[offset] !== 0xff) {
      return undefined;
    }
    const marker = bytes[offset + 1]!;
    if (marker === 0xff) {
      offset += 1;
      continue;
    }
    if (marker === 0x01 || (marker >= 0xd0 && marker <= 0xd9)) {
      offset += 2;
      continue;
    }
    const frame = marker >= 0xc0 && marker <= 0xcf && marker !== 0xc4 && marker !== 0xc8 && marker !== 0xcc;
    if (frame) {
      return offset + 9 <= bytes.length
        ? { width: view.getUint16(offset + 7), height: view.getUint16(offset + 5) }
        : undefined;
    }
    offset += 2 + view.getUint16(offset + 2);
  }
  return undefined;
}

function webpSize(bytes: Uint8Array, view: DataView): ImageSize | undefined {
  switch (ascii(bytes, 12, 16)) {
    case "VP8 ":
      return { width: view.getUint16(26, true) & 0x3fff, height: view.getUint16(28, true) & 0x3fff };
    case "VP8L": {
      const bits = view.getUint32(21, true);
      return { width: (bits & 0x3fff) + 1, height: ((bits >>> 14) & 0x3fff) + 1 };
    }
    case "VP8X":
      return {
        width: (bytes[24]! | (bytes[25]! << 8) | (bytes[26]! << 16)) + 1,
        height: (bytes[27]! | (bytes[28]! << 8) | (bytes[29]! << 16)) + 1,
      };
    default:
      return undefined;
  }
}

export function pdfPageCount(bytes: Uint8Array): number {
  try {
    return new PdfFile(bytes).pageCount();
  } catch {
    return 0;
  }
}

type PdfEntry =
  | { readonly kind: "offset"; readonly offset: number }
  | { readonly kind: "packed"; readonly stream: number; readonly index: number };

const Unreadable = new Error("the PDF's page tree is not readable");
const MaxCrossReferenceSections = 64;

class PdfFile {
  private readonly text: string;
  private readonly entries = new Map<number, PdfEntry>();
  private readonly packs = new Map<number, { readonly objects: Map<number, string> }>();
  private root: number | undefined;

  constructor(private readonly bytes: Uint8Array) {
    this.text = new TextDecoder("latin1").decode(bytes);
    const marker = this.text.lastIndexOf("startxref");
    if (marker < 0) {
      throw Unreadable;
    }
    const pending = [integerAt(this.text, marker + "startxref".length)];
    const seen = new Set<number>();
    while (pending.length > 0) {
      const offset = pending.shift()!;
      if (seen.has(offset) || seen.size >= MaxCrossReferenceSections) {
        continue;
      }
      seen.add(offset);
      const trailer = this.text.startsWith("xref", skipSpace(this.text, offset))
        ? this.readTable(skipSpace(this.text, offset))
        : this.readStream(offset);
      this.root ??= reference(trailer, "Root");
      for (const key of ["XRefStm", "Prev"]) {
        const earlier = number(trailer, key);
        if (earlier !== undefined) {
          pending.push(earlier);
        }
      }
    }
  }

  pageCount(): number {
    if (this.root === undefined) {
      throw Unreadable;
    }
    const pages = reference(this.object(this.root), "Pages");
    const count = pages === undefined ? undefined : number(this.object(pages), "Count");
    if (count === undefined) {
      throw Unreadable;
    }
    return count;
  }

  private readTable(start: number): string {
    const trailerAt = this.text.indexOf("trailer", start);
    if (trailerAt < 0) {
      throw Unreadable;
    }
    const lines = this.text.slice(start + "xref".length, trailerAt).split(/[\r\n]+/);
    let next = 0;
    for (const line of lines) {
      const section = /^\s*(\d+)\s+(\d+)\s*$/.exec(line);
      if (section !== null) {
        next = Number(section[1]);
        continue;
      }
      const entry = /^\s*(\d{10})\s+(\d{5})\s+([nf])\s*$/.exec(line);
      if (entry === null) {
        continue;
      }
      if (entry[3] === "n" && !this.entries.has(next)) {
        this.entries.set(next, { kind: "offset", offset: Number(entry[1]) });
      }
      next += 1;
    }
    return dictionaryAt(this.text, trailerAt);
  }

  private readStream(offset: number): string {
    const dictionary = dictionaryAt(this.text, offset);
    const widths = numbers(dictionary, "W");
    const size = number(dictionary, "Size");
    if (widths?.length !== 3 || size === undefined) {
      throw Unreadable;
    }
    const data = this.streamData(offset, dictionary);
    const ranges = numbers(dictionary, "Index") ?? [0, size];
    const row = widths[0]! + widths[1]! + widths[2]!;
    let at = 0;
    for (let range = 0; range + 1 < ranges.length; range += 2) {
      for (let index = 0; index < ranges[range + 1]!; index += 1, at += row) {
        if (at + row > data.length) {
          throw Unreadable;
        }
        const kind = widths[0] === 0 ? 1 : field(data, at, widths[0]!);
        const second = field(data, at + widths[0]!, widths[1]!);
        const third = field(data, at + widths[0]! + widths[1]!, widths[2]!);
        const object = ranges[range]! + index;
        if (this.entries.has(object)) {
          continue;
        }
        if (kind === 1) {
          this.entries.set(object, { kind: "offset", offset: second });
        } else if (kind === 2) {
          this.entries.set(object, { kind: "packed", stream: second, index: third });
        }
      }
    }
    return dictionary;
  }

  private streamData(offset: number, dictionary: string): Uint8Array {
    const keyword = this.text.indexOf("stream", this.text.indexOf("<<", offset) + dictionary.length);
    if (keyword < 0) {
      throw Unreadable;
    }
    let start = keyword + "stream".length;
    if (this.text[start] === "\r") {
      start += 1;
    }
    if (this.text[start] === "\n") {
      start += 1;
    }
    const length = number(dictionary, "Length");
    const end = length !== undefined && !/\/Length\s+\d+\s+\d+\s+R/.test(dictionary)
      ? start + length
      : this.text.indexOf("endstream", start);
    if (end < start || end > this.bytes.length) {
      throw Unreadable;
    }
    const raw = this.bytes.subarray(start, end);
    if (!/\/Filter/.test(dictionary)) {
      return raw;
    }
    if (!/\/Filter\s*(\[\s*)?\/FlateDecode\s*\]?/.test(dictionary)) {
      throw Unreadable;
    }
    const inflated = new Uint8Array(inflateSync(raw));
    const predictor = number(dictionary, "Predictor") ?? 1;
    return predictor >= 10 ? unfiltered(inflated, number(dictionary, "Columns") ?? 1) : inflated;
  }

  private object(id: number): string {
    const entry = this.entries.get(id);
    if (entry === undefined) {
      throw Unreadable;
    }
    if (entry.kind === "offset") {
      return dictionaryAt(this.text, entry.offset);
    }
    const packed = this.pack(entry.stream).objects.get(id);
    if (packed === undefined) {
      throw Unreadable;
    }
    return packed;
  }

  private pack(id: number): { readonly objects: Map<number, string> } {
    const held = this.packs.get(id);
    if (held !== undefined) {
      return held;
    }
    const entry = this.entries.get(id);
    if (entry?.kind !== "offset") {
      throw Unreadable;
    }
    const dictionary = dictionaryAt(this.text, entry.offset);
    const count = number(dictionary, "N");
    const first = number(dictionary, "First");
    if (count === undefined || first === undefined) {
      throw Unreadable;
    }
    const body = new TextDecoder("latin1").decode(this.streamData(entry.offset, dictionary));
    const header = body.slice(0, first).trim().split(/\s+/).map(Number);
    const objects = new Map<number, string>();
    for (let index = 0; index < count; index += 1) {
      const object = header[index * 2];
      const start = header[index * 2 + 1];
      if (object === undefined || start === undefined) {
        throw Unreadable;
      }
      const end = header[index * 2 + 3];
      objects.set(object, body.slice(first + start, end === undefined ? undefined : first + end));
    }
    const pack = { objects };
    this.packs.set(id, pack);
    return pack;
  }
}

function skipSpace(text: string, offset: number): number {
  let at = offset;
  while (at < text.length && /\s/.test(text[at]!)) {
    at += 1;
  }
  return at;
}

function integerAt(text: string, offset: number): number {
  const match = /^\s*(\d+)/.exec(text.slice(offset, offset + 32));
  if (match === null) {
    throw Unreadable;
  }
  return Number(match[1]);
}

function dictionaryAt(text: string, offset: number): string {
  const start = text.indexOf("<<", offset);
  if (start < 0) {
    throw Unreadable;
  }
  let depth = 0;
  let at = start;
  while (at < text.length) {
    const two = text.slice(at, at + 2);
    if (two === "<<") {
      depth += 1;
      at += 2;
    } else if (two === ">>") {
      depth -= 1;
      at += 2;
      if (depth === 0) {
        return text.slice(start, at);
      }
    } else if (text[at] === "(") {
      at = stringEnd(text, at);
    } else {
      at += 1;
    }
  }
  throw Unreadable;
}

function stringEnd(text: string, start: number): number {
  let depth = 0;
  for (let at = start; at < text.length; at += 1) {
    const character = text[at];
    if (character === "\\") {
      at += 1;
    } else if (character === "(") {
      depth += 1;
    } else if (character === ")") {
      depth -= 1;
      if (depth === 0) {
        return at + 1;
      }
    }
  }
  throw Unreadable;
}

function number(dictionary: string, key: string): number | undefined {
  const match = new RegExp(`/${key}\\s+(\\d+)`).exec(dictionary);
  return match === null ? undefined : Number(match[1]);
}

function numbers(dictionary: string, key: string): number[] | undefined {
  const match = new RegExp(`/${key}\\s*\\[([\\d\\s]*)\\]`).exec(dictionary);
  return match === null ? undefined : match[1]!.trim().split(/\s+/).filter((item) => item.length > 0).map(Number);
}

function reference(dictionary: string, key: string): number | undefined {
  const match = new RegExp(`/${key}\\s+(\\d+)\\s+\\d+\\s+R`).exec(dictionary);
  return match === null ? undefined : Number(match[1]);
}

function field(data: Uint8Array, offset: number, width: number): number {
  let value = 0;
  for (let index = 0; index < width; index += 1) {
    value = value * 256 + data[offset + index]!;
  }
  return value;
}

function unfiltered(data: Uint8Array, columns: number): Uint8Array {
  const row = columns + 1;
  const rows = Math.floor(data.length / row);
  const out = new Uint8Array(rows * columns);
  for (let line = 0; line < rows; line += 1) {
    const filter = data[line * row]!;
    for (let column = 0; column < columns; column += 1) {
      const raw = data[line * row + 1 + column]!;
      const left = column === 0 ? 0 : out[line * columns + column - 1]!;
      const up = line === 0 ? 0 : out[(line - 1) * columns + column]!;
      const corner = line === 0 || column === 0 ? 0 : out[(line - 1) * columns + column - 1]!;
      out[line * columns + column] = (raw + predicted(filter, left, up, corner)) & 0xff;
    }
  }
  return out;
}

function predicted(filter: number, left: number, up: number, corner: number): number {
  switch (filter) {
    case 0:
      return 0;
    case 1:
      return left;
    case 2:
      return up;
    case 3:
      return (left + up) >> 1;
    case 4: {
      const estimate = left + up - corner;
      const toLeft = Math.abs(estimate - left);
      const toUp = Math.abs(estimate - up);
      const toCorner = Math.abs(estimate - corner);
      return toLeft <= toUp && toLeft <= toCorner ? left : toUp <= toCorner ? up : corner;
    }
    default:
      throw Unreadable;
  }
}
