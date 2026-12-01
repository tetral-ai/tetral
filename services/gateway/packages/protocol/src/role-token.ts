import { createPublicKey, verify, type KeyObject } from "node:crypto";
import { Metadata } from "@grpc/grpc-js";

export const RoleTokenEnv = "TETRAL_ROLE_TOKEN";
export const RolePublicKeyEnv = "TETRAL_ROLE_PUBLIC_KEY";
const RuntimeIdMetadataKey = "tetral-runtime-id";
const Prefix = "tetral-role";
const TokenLimit = 512;
const RuntimeIdLimit = 128;

export interface RuntimeCaller {
  readonly runtimeId: string;
}

export type RuntimeCallerResult =
  | ({ readonly ok: true } & RuntimeCaller)
  | { readonly ok: false; readonly code: "Unauthenticated" | "PermissionDenied"; readonly message: string };

export class RoleTokenVerifier {
  readonly #key: KeyObject;

  constructor(publicKey: string) {
    const x = publicKey.trim();
    if (!/^[A-Za-z0-9_-]{43}$/.test(x)) {
      throw new Error("the role public key is not an Ed25519 public key");
    }
    this.#key = createPublicKey({ key: { kty: "OKP", crv: "Ed25519", x }, format: "jwk" });
  }

  roleOf(token: string): string | undefined {
    if (token.length > TokenLimit) {
      return undefined;
    }
    const parts = token.split(".");
    if (parts.length !== 3 || parts[0] !== Prefix) {
      return undefined;
    }
    const [, role, signature] = parts as [string, string, string];
    if (!/^[A-Za-z0-9_-]+$/.test(role) || !/^[A-Za-z0-9_-]{86}$/.test(signature)) {
      return undefined;
    }
    const signed = Buffer.from(`${Prefix}.${role}`);
    if (!verify(null, signed, this.#key, Buffer.from(signature, "base64url"))) {
      return undefined;
    }
    return Buffer.from(role, "base64url").toString("utf8");
  }

  runtimeCaller(metadata: Metadata, method: string, methods: ReadonlySet<string>): RuntimeCallerResult {
    const token = bearerToken(metadata);
    const role = token === undefined ? undefined : this.roleOf(token);
    if (role === undefined) {
      return { ok: false, code: "Unauthenticated", message: "unauthenticated" };
    }
    if (role !== "runtime" || !methods.has(method)) {
      return { ok: false, code: "PermissionDenied", message: "permission denied" };
    }
    const values = metadata.get(RuntimeIdMetadataKey);
    const runtimeId = values.length === 1 && typeof values[0] === "string" ? values[0] : "";
    if (runtimeId === "" || runtimeId.length > RuntimeIdLimit || /\s/.test(runtimeId)) {
      return { ok: false, code: "Unauthenticated", message: "unauthenticated" };
    }
    return { ok: true, runtimeId };
  }
}

export function roleMetadata(token: string): Metadata {
  const metadata = new Metadata();
  metadata.set("authorization", `bearer ${token}`);
  return metadata;
}

function bearerToken(metadata: Metadata): string | undefined {
  const values = metadata.get("authorization");
  if (values.length !== 1 || typeof values[0] !== "string") {
    return undefined;
  }
  const parts = values[0].trim().split(" ");
  if (parts.length !== 2 || parts[0]?.toLowerCase() !== "bearer" || parts[1] === "") {
    return undefined;
  }
  return parts[1];
}
