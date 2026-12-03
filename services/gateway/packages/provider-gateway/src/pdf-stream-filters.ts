import { inflateSync } from "node:zlib";

export interface StreamFilter {
  readonly name: string;
  readonly setting: (name: string) => number | undefined;
}

const Undecodable = new Error("the PDF stream's filters cannot be undone");
const LzwClear = 256;
const LzwEnd = 257;
const LzwWidest = 12;

export function streamDecoded(stored: Uint8Array, filters: readonly StreamFilter[]): Uint8Array {
  let data = stored;
  for (const filter of filters) {
    data = decoded(data, filter);
  }
  return data;
}

function decoded(data: Uint8Array, filter: StreamFilter): Uint8Array {
  switch (filter.name) {
    case "FlateDecode":
    case "Fl":
      return unpredicted(new Uint8Array(inflateSync(data)), filter);
    case "LZWDecode":
    case "LZW":
      return unpredicted(lzwDecoded(data, filter.setting("EarlyChange") ?? 1), filter);
    case "ASCIIHexDecode":
    case "AHx":
      return hexDecoded(data);
    case "ASCII85Decode":
    case "A85":
      return ascii85Decoded(data);
    case "RunLengthDecode":
    case "RL":
      return runLengthDecoded(data);
    default:
      throw Undecodable;
  }
}

function isWhitespace(byte: number): boolean {
  return byte === 0x00 || byte === 0x09 || byte === 0x0a || byte === 0x0c || byte === 0x0d || byte === 0x20;
}

function hexDigit(byte: number): number {
  if (byte >= 0x30 && byte <= 0x39) {
    return byte - 0x30;
  }
  const letter = byte | 0x20;
  if (letter >= 0x61 && letter <= 0x66) {
    return letter - 0x61 + 10;
  }
  throw Undecodable;
}

function hexDecoded(data: Uint8Array): Uint8Array {
  const out: number[] = [];
  let high: number | undefined;
  for (const byte of data) {
    if (byte === 0x3e) {
      break;
    }
    if (isWhitespace(byte)) {
      continue;
    }
    const digit = hexDigit(byte);
    if (high === undefined) {
      high = digit;
    } else {
      out.push(high * 16 + digit);
      high = undefined;
    }
  }
  if (high !== undefined) {
    out.push(high * 16);
  }
  return Uint8Array.from(out);
}

function ascii85Decoded(data: Uint8Array): Uint8Array {
  const out: number[] = [];
  const group: number[] = [];
  const flush = (digits: number) => {
    let value = 0;
    for (let index = 0; index < 5; index += 1) {
      value = value * 85 + (group[index] ?? 84);
    }
    if (value > 0xffffffff) {
      throw Undecodable;
    }
    for (let index = 0; index < digits - 1; index += 1) {
      out.push(Math.floor(value / 2 ** (24 - 8 * index)) & 0xff);
    }
    group.length = 0;
  };
  for (let at = 0; at < data.length; at += 1) {
    const byte = data[at]!;
    if (isWhitespace(byte)) {
      continue;
    }
    if (byte === 0x7e) {
      break;
    }
    if (byte === 0x3c && data[at + 1] === 0x7e && out.length === 0 && group.length === 0) {
      at += 1;
      continue;
    }
    if (byte === 0x7a && group.length === 0) {
      out.push(0, 0, 0, 0);
      continue;
    }
    if (byte < 0x21 || byte > 0x75) {
      throw Undecodable;
    }
    group.push(byte - 0x21);
    if (group.length === 5) {
      flush(5);
    }
  }
  if (group.length === 1) {
    throw Undecodable;
  }
  if (group.length > 1) {
    flush(group.length);
  }
  return Uint8Array.from(out);
}

function runLengthDecoded(data: Uint8Array): Uint8Array {
  const out: number[] = [];
  for (let at = 0; at < data.length; ) {
    const length = data[at]!;
    at += 1;
    if (length === 128) {
      break;
    }
    if (length < 128) {
      if (at + length + 1 > data.length) {
        throw Undecodable;
      }
      for (let index = 0; index <= length; index += 1) {
        out.push(data[at + index]!);
      }
      at += length + 1;
      continue;
    }
    const repeated = data[at];
    if (repeated === undefined) {
      throw Undecodable;
    }
    at += 1;
    for (let index = 0; index < 257 - length; index += 1) {
      out.push(repeated);
    }
  }
  return Uint8Array.from(out);
}

function lzwDecoded(data: Uint8Array, earlyChange: number): Uint8Array {
  if (earlyChange !== 0 && earlyChange !== 1) {
    throw Undecodable;
  }
  const out: number[] = [];
  const entries: number[][] = [];
  let width = 9;
  let previous: number[] | undefined;
  const reset = () => {
    entries.length = 0;
    for (let literal = 0; literal < 256; literal += 1) {
      entries.push([literal]);
    }
    entries.push([], []);
    width = 9;
    previous = undefined;
  };
  reset();
  let buffer = 0;
  let held = 0;
  for (const byte of data) {
    buffer = (buffer << 8) | byte;
    held += 8;
    while (held >= width) {
      const code = (buffer >>> (held - width)) & ((1 << width) - 1);
      held -= width;
      buffer &= (1 << held) - 1;
      if (code === LzwClear) {
        reset();
        continue;
      }
      if (code === LzwEnd) {
        return Uint8Array.from(out);
      }
      let entry: number[];
      if (code < entries.length) {
        entry = entries[code]!;
      } else if (code === entries.length && previous !== undefined) {
        entry = [...previous, previous[0]!];
      } else {
        throw Undecodable;
      }
      for (const value of entry) {
        out.push(value);
      }
      if (previous !== undefined && entries.length < 1 << LzwWidest) {
        entries.push([...previous, entry[0]!]);
      }
      previous = entry;
      if (entries.length + earlyChange >= 1 << width && width < LzwWidest) {
        width += 1;
      }
    }
  }
  return Uint8Array.from(out);
}

function unpredicted(data: Uint8Array, filter: StreamFilter): Uint8Array {
  const predictor = filter.setting("Predictor") ?? 1;
  if (predictor === 1) {
    return data;
  }
  const colors = filter.setting("Colors") ?? 1;
  const bits = filter.setting("BitsPerComponent") ?? 8;
  const columns = filter.setting("Columns") ?? 1;
  if (colors < 1 || columns < 1 || ![1, 2, 4, 8, 16].includes(bits)) {
    throw Undecodable;
  }
  const pixel = Math.ceil((colors * bits) / 8);
  const row = Math.ceil((columns * colors * bits) / 8);
  if (predictor === 2) {
    if (bits !== 8) {
      throw Undecodable;
    }
    const out = Uint8Array.from(data);
    for (let at = 0; at < out.length; at += 1) {
      if (at % row >= pixel) {
        out[at] = (out[at]! + out[at - pixel]!) & 0xff;
      }
    }
    return out;
  }
  if (predictor < 10 || predictor > 15) {
    throw Undecodable;
  }
  const rows = Math.floor(data.length / (row + 1));
  const out = new Uint8Array(rows * row);
  for (let line = 0; line < rows; line += 1) {
    const kind = data[line * (row + 1)]!;
    for (let column = 0; column < row; column += 1) {
      const stored = data[line * (row + 1) + 1 + column]!;
      const left = column < pixel ? 0 : out[line * row + column - pixel]!;
      const up = line === 0 ? 0 : out[(line - 1) * row + column]!;
      const corner = line === 0 || column < pixel ? 0 : out[(line - 1) * row + column - pixel]!;
      out[line * row + column] = (stored + predicted(kind, left, up, corner)) & 0xff;
    }
  }
  return out;
}

function predicted(kind: number, left: number, up: number, corner: number): number {
  switch (kind) {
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
      throw Undecodable;
  }
}
