export type ImageMime = "image/png" | "image/jpeg" | "image/gif" | "image/webp";

export interface ImageHeader {
  readonly mime: ImageMime;
  readonly size?: { readonly width: number; readonly height: number } | undefined;
}

export function readImageHeader(bytes: Uint8Array): ImageHeader | undefined {
  if (startsWith(bytes, [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a])) return { mime: "image/png", size: pngSize(bytes) };
  if (startsWith(bytes, [0xff, 0xd8, 0xff])) return { mime: "image/jpeg", size: jpegSize(bytes) };
  if (ascii(bytes, 0, 6) === "GIF87a" || ascii(bytes, 0, 6) === "GIF89a") return { mime: "image/gif", size: gifSize(bytes) };
  if (ascii(bytes, 0, 4) === "RIFF" && ascii(bytes, 8, 4) === "WEBP") return { mime: "image/webp", size: webpSize(bytes) };
  return undefined;
}

function pngSize(bytes: Uint8Array): ImageHeader["size"] {
  if (bytes.length < 24 || ascii(bytes, 12, 4) !== "IHDR") return undefined;
  return positive(uint32be(bytes, 16), uint32be(bytes, 20));
}

function gifSize(bytes: Uint8Array): ImageHeader["size"] {
  if (bytes.length < 10) return undefined;
  return positive(bytes[6]! | (bytes[7]! << 8), bytes[8]! | (bytes[9]! << 8));
}

function jpegSize(bytes: Uint8Array): ImageHeader["size"] {
  let at = 2;
  while (at + 1 < bytes.length) {
    if (bytes[at] !== 0xff) return undefined;
    let marker = bytes[at + 1]!;
    while (marker === 0xff && at + 2 < bytes.length) {
      at += 1;
      marker = bytes[at + 1]!;
    }
    at += 2;
    if (marker === 0xd8 || marker === 0x01 || (marker >= 0xd0 && marker <= 0xd7)) continue;
    if (marker === 0xd9 || marker === 0xda || at + 2 > bytes.length) return undefined;
    const length = (bytes[at]! << 8) | bytes[at + 1]!;
    if (length < 2) return undefined;
    if (marker >= 0xc0 && marker <= 0xcf && marker !== 0xc4 && marker !== 0xc8 && marker !== 0xcc) {
      if (at + 7 > bytes.length) return undefined;
      return positive((bytes[at + 5]! << 8) | bytes[at + 6]!, (bytes[at + 3]! << 8) | bytes[at + 4]!);
    }
    at += length;
  }
  return undefined;
}

function webpSize(bytes: Uint8Array): ImageHeader["size"] {
  const chunk = ascii(bytes, 12, 4);
  if (chunk === "VP8 ") {
    if (bytes.length < 30 || bytes[23] !== 0x9d || bytes[24] !== 0x01 || bytes[25] !== 0x2a) return undefined;
    return positive((bytes[26]! | (bytes[27]! << 8)) & 0x3fff, (bytes[28]! | (bytes[29]! << 8)) & 0x3fff);
  }
  if (chunk === "VP8L") {
    if (bytes.length < 25 || bytes[20] !== 0x2f) return undefined;
    const bits = bytes[21]! | (bytes[22]! << 8) | (bytes[23]! << 16) | (bytes[24]! << 24);
    return positive((bits & 0x3fff) + 1, ((bits >>> 14) & 0x3fff) + 1);
  }
  if (chunk === "VP8X") {
    if (bytes.length < 30) return undefined;
    return positive((bytes[24]! | (bytes[25]! << 8) | (bytes[26]! << 16)) + 1, (bytes[27]! | (bytes[28]! << 8) | (bytes[29]! << 16)) + 1);
  }
  return undefined;
}

function positive(width: number, height: number): ImageHeader["size"] {
  return width > 0 && height > 0 ? { width, height } : undefined;
}

function uint32be(bytes: Uint8Array, at: number): number {
  return ((bytes[at]! << 24) >>> 0) + (bytes[at + 1]! << 16) + (bytes[at + 2]! << 8) + bytes[at + 3]!;
}

function startsWith(bytes: Uint8Array, prefix: readonly number[]): boolean {
  return bytes.length >= prefix.length && prefix.every((value, index) => bytes[index] === value);
}

function ascii(bytes: Uint8Array, at: number, length: number): string {
  if (bytes.length < at + length) return "";
  return String.fromCharCode(...bytes.subarray(at, at + length));
}
