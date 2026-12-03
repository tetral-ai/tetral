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

type PdfDictionary = ReadonlyMap<string, PdfValue>;

type PdfValue =
  | { readonly kind: "number"; readonly value: number }
  | { readonly kind: "name"; readonly value: string }
  | { readonly kind: "reference"; readonly object: number }
  | { readonly kind: "array"; readonly items: readonly PdfValue[] }
  | { readonly kind: "dictionary"; readonly entries: PdfDictionary }
  | { readonly kind: "other" };

const Unreadable = new Error("the PDF's page tree is not readable");
const MaxCrossReferenceSections = 64;
const MaxNesting = 64;
const MaxReferenceHops = 8;
const Whitespace = "\0\t\n\f\r ";
const Delimiters = "()<>[]{}/%";
const Other: PdfValue = { kind: "other" };

class PdfSyntax {
  constructor(private readonly text: string, public at: number) {}

  skip(): void {
    while (this.at < this.text.length) {
      const character = this.text[this.at]!;
      if (Whitespace.includes(character)) {
        this.at += 1;
      } else if (character === "%") {
        while (this.at < this.text.length && this.text[this.at] !== "\n" && this.text[this.at] !== "\r") {
          this.at += 1;
        }
      } else {
        return;
      }
    }
  }

  word(): string {
    const start = this.at;
    while (this.at < this.text.length && !Whitespace.includes(this.text[this.at]!) && !Delimiters.includes(this.text[this.at]!)) {
      this.at += 1;
    }
    return this.text.slice(start, this.at);
  }

  object(): PdfValue {
    for (const expected of [/^\d+$/, /^\d+$/, /^obj$/]) {
      this.skip();
      if (!expected.test(this.word())) {
        throw Unreadable;
      }
    }
    return this.value();
  }

  value(depth = 0): PdfValue {
    if (depth > MaxNesting) {
      throw Unreadable;
    }
    this.skip();
    const character = this.text[this.at];
    if (this.text.startsWith("<<", this.at)) {
      this.at += 2;
      const entries = new Map<string, PdfValue>();
      for (;;) {
        this.skip();
        if (this.text.startsWith(">>", this.at)) {
          this.at += 2;
          return { kind: "dictionary", entries };
        }
        if (this.text[this.at] !== "/") {
          throw Unreadable;
        }
        const key = this.name();
        entries.set(key, this.value(depth + 1));
      }
    }
    if (character === "<") {
      const end = this.text.indexOf(">", this.at);
      if (end < 0) {
        throw Unreadable;
      }
      this.at = end + 1;
      return Other;
    }
    if (character === "(") {
      this.at = stringEnd(this.text, this.at);
      return Other;
    }
    if (character === "[") {
      this.at += 1;
      const items: PdfValue[] = [];
      for (;;) {
        this.skip();
        if (this.text[this.at] === "]") {
          this.at += 1;
          return { kind: "array", items };
        }
        items.push(this.value(depth + 1));
      }
    }
    if (character === "/") {
      return { kind: "name", value: this.name() };
    }
    const word = this.word();
    if (word.length === 0) {
      throw Unreadable;
    }
    if (/^\d+$/.test(word)) {
      const after = this.at;
      this.skip();
      if (/^\d+$/.test(this.word())) {
        this.skip();
        if (this.word() === "R") {
          return { kind: "reference", object: Number(word) };
        }
      }
      this.at = after;
    }
    return /^[+-]?(\d+\.?\d*|\.\d+)$/.test(word) ? { kind: "number", value: Number(word) } : Other;
  }

  private name(): string {
    this.at += 1;
    return this.word().replace(/#([0-9a-fA-F]{2})/g, (_, code: string) => String.fromCharCode(Number.parseInt(code, 16)));
  }
}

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
      const start = new PdfSyntax(this.text, offset);
      start.skip();
      const trailer = this.text.startsWith("xref", start.at) ? this.readTable(start.at) : this.readStream(offset);
      this.root ??= referenceOf(trailer.get("Root"));
      for (const key of ["XRefStm", "Prev"]) {
        const earlier = integerOf(trailer.get(key));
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
    const pages = referenceOf(this.dictionary(this.root).get("Pages"));
    if (pages === undefined) {
      throw Unreadable;
    }
    const count = integerOf(this.resolved(this.dictionary(pages).get("Count")));
    if (count === undefined || count < 0) {
      throw Unreadable;
    }
    return count;
  }

  private readTable(start: number): PdfDictionary {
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
    return dictionaryOf(new PdfSyntax(this.text, trailerAt + "trailer".length).value());
  }

  private readStream(offset: number): PdfDictionary {
    const { dictionary, data } = this.stream(offset);
    const widths = integersOf(dictionary.get("W"));
    const size = integerOf(dictionary.get("Size"));
    if (widths?.length !== 3 || size === undefined) {
      throw Unreadable;
    }
    const ranges = integersOf(dictionary.get("Index")) ?? [0, size];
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

  private stream(offset: number): { readonly dictionary: PdfDictionary; readonly data: Uint8Array } {
    const syntax = new PdfSyntax(this.text, offset);
    const dictionary = dictionaryOf(syntax.object());
    syntax.skip();
    if (!this.text.startsWith("stream", syntax.at)) {
      throw Unreadable;
    }
    let start = syntax.at + "stream".length;
    if (this.text[start] === "\r") {
      start += 1;
    }
    if (this.text[start] === "\n") {
      start += 1;
    }
    const length = integerOf(dictionary.get("Length"));
    const end = length !== undefined ? start + length : this.text.indexOf("endstream", start);
    if (end < start || end > this.bytes.length) {
      throw Unreadable;
    }
    const raw = this.bytes.subarray(start, end);
    const filter = dictionary.get("Filter");
    const filters = filter === undefined ? [] : filter.kind === "array" ? filter.items : [filter];
    if (filters.length === 0) {
      return { dictionary, data: raw };
    }
    if (filters.length !== 1 || filters[0]!.kind !== "name" || filters[0]!.value !== "FlateDecode") {
      throw Unreadable;
    }
    const inflated = new Uint8Array(inflateSync(raw));
    const stated = dictionary.get("DecodeParms");
    const first = stated?.kind === "array" ? stated.items[0] : stated;
    const settings: PdfDictionary = first?.kind === "dictionary" ? first.entries : new Map();
    const predictor = integerOf(settings.get("Predictor")) ?? 1;
    const data = predictor >= 10 ? unfiltered(inflated, integerOf(settings.get("Columns")) ?? 1) : inflated;
    return { dictionary, data };
  }

  private value(id: number): PdfValue {
    const entry = this.entries.get(id);
    if (entry === undefined) {
      throw Unreadable;
    }
    if (entry.kind === "offset") {
      return new PdfSyntax(this.text, entry.offset).object();
    }
    const packed = this.pack(entry.stream).objects.get(id);
    if (packed === undefined) {
      throw Unreadable;
    }
    return new PdfSyntax(packed, 0).value();
  }

  private dictionary(id: number): PdfDictionary {
    return dictionaryOf(this.value(id));
  }

  private resolved(value: PdfValue | undefined): PdfValue | undefined {
    let held = value;
    for (let hop = 0; held?.kind === "reference"; hop += 1) {
      if (hop >= MaxReferenceHops) {
        throw Unreadable;
      }
      held = this.value(held.object);
    }
    return held;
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
    const { dictionary, data } = this.stream(entry.offset);
    const count = integerOf(dictionary.get("N"));
    const first = integerOf(dictionary.get("First"));
    if (count === undefined || first === undefined) {
      throw Unreadable;
    }
    const body = new TextDecoder("latin1").decode(data);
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

function integerAt(text: string, offset: number): number {
  const match = /^\s*(\d+)/.exec(text.slice(offset, offset + 32));
  if (match === null) {
    throw Unreadable;
  }
  return Number(match[1]);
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

function dictionaryOf(value: PdfValue): PdfDictionary {
  if (value.kind !== "dictionary") {
    throw Unreadable;
  }
  return value.entries;
}

function integerOf(value: PdfValue | undefined): number | undefined {
  return value?.kind === "number" && Number.isInteger(value.value) ? value.value : undefined;
}

function integersOf(value: PdfValue | undefined): number[] | undefined {
  if (value?.kind !== "array") {
    return undefined;
  }
  return value.items.map((item) => {
    const integer = integerOf(item);
    if (integer === undefined) {
      throw Unreadable;
    }
    return integer;
  });
}

function referenceOf(value: PdfValue | undefined): number | undefined {
  return value?.kind === "reference" ? value.object : undefined;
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
