export async function decryptAES256GCM(ciphertext: Uint8Array, hexKey: string): Promise<Uint8Array> {
  const key = await importAESKey(hexKey);
  if (ciphertext.byteLength < 28) {
    throw new Error("ciphertext is too short");
  }
  const nonce = ciphertext.slice(0, 12);
  const sealed = ciphertext.slice(12);
  const plaintext = await crypto.subtle.decrypt({ name: "AES-GCM", iv: arrayBuffer(nonce), tagLength: 128 }, key, arrayBuffer(sealed));
  return new Uint8Array(plaintext);
}

export async function encryptAES256GCM(
  plaintext: Uint8Array,
  hexKey: string,
  randomBytes: (length: number) => Uint8Array = secureRandomBytes,
): Promise<Uint8Array> {
  const key = await importAESKey(hexKey);
  const nonce = randomBytes(12);
  if (nonce.byteLength !== 12) {
    throw new Error("AES-GCM nonce must be 12 bytes");
  }
  const sealed = await crypto.subtle.encrypt({ name: "AES-GCM", iv: arrayBuffer(nonce), tagLength: 128 }, key, arrayBuffer(plaintext));
  const output = new Uint8Array(nonce.byteLength + sealed.byteLength);
  output.set(nonce, 0);
  output.set(new Uint8Array(sealed), nonce.byteLength);
  return output;
}

export function bytesFromHex(value: string): Uint8Array {
  if (!/^(?:[0-9a-fA-F]{2})*$/.test(value)) {
    throw new Error("hex value is malformed");
  }
  const output = new Uint8Array(value.length / 2);
  for (let index = 0; index < output.length; index += 1) {
    output[index] = Number.parseInt(value.slice(index * 2, index * 2 + 2), 16);
  }
  return output;
}

export function hexFromBytes(value: Uint8Array): string {
  return Array.from(value, (byte) => byte.toString(16).padStart(2, "0")).join("");
}

async function importAESKey(hexKey: string): Promise<CryptoKey> {
  const keyBytes = bytesFromHex(hexKey);
  if (keyBytes.byteLength !== 32) {
    throw new Error("AES-256-GCM key must be 32 bytes");
  }
  return crypto.subtle.importKey("raw", arrayBuffer(keyBytes), "AES-GCM", false, ["encrypt", "decrypt"]);
}

function secureRandomBytes(length: number): Uint8Array {
  const bytes = new Uint8Array(length);
  crypto.getRandomValues(bytes);
  return bytes;
}

function arrayBuffer(bytes: Uint8Array): ArrayBuffer {
  return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) as ArrayBuffer;
}
