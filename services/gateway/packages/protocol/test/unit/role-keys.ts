import { createPrivateKey, randomBytes, sign, type KeyObject } from "node:crypto";

const Pkcs8Ed25519Prefix = Buffer.from("302e020100300506032b657004220420", "hex");

export interface RoleKeys {
  readonly publicKey: string;
  token(role: string): string;
}

export function roleKeysFromSeed(seed: Uint8Array): RoleKeys {
  const key: KeyObject = createPrivateKey({
    key: Buffer.concat([Pkcs8Ed25519Prefix, Buffer.from(seed)]),
    format: "der",
    type: "pkcs8",
  });
  const publicKey = key.export({ format: "jwk" }).x as string;
  return {
    publicKey,
    token(role: string): string {
      const signed = `tetral-role.${Buffer.from(role).toString("base64url")}`;
      return `${signed}.${sign(null, Buffer.from(signed), key).toString("base64url")}`;
    },
  };
}

export function generatedRoleKeys(): RoleKeys {
  return roleKeysFromSeed(randomBytes(32));
}

export const testRoleKeys: RoleKeys = generatedRoleKeys();
