import { describe, expect, test } from "bun:test";
import type { SessionProviderAuthRow, GatewayCredentialStore } from "../../src/providers/credentials.js";
import { encryptAES256GCM } from "../../src/providers/crypto.js";
import type { EncryptedPlatformProviderKeyRow, PlatformHostedProviderId } from "../../src/providers/pool.js";
import type { ProviderRequest } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { answer, gateway, MasterKeyHex, modelRequest, scriptedFetch } from "./credential-selection-harness.js";
import type { OutgoingRequest, Provider } from "./credential-selection-harness.js";

interface StoredBinding {
  readonly sessionId: string;
  readonly providerId: Provider;
  readonly token: string;
  readonly archived?: boolean;
}

type StoredSessionProviderAuthRow = SessionProviderAuthRow & { readonly sessionId: string };

class MemoryGatewayCredentialStore implements GatewayCredentialStore {
  constructor(
    private readonly bindings: readonly StoredSessionProviderAuthRow[],
    private readonly platformKeys: readonly EncryptedPlatformProviderKeyRow[],
  ) {}

  async loadActiveSessionProviderAuth(input: { readonly sessionId: string; readonly providerId: string }): Promise<SessionProviderAuthRow | undefined> {
    return this.bindings.find((binding) => binding.sessionId === input.sessionId && binding.providerId === input.providerId);
  }

  async loadPlatformProviderKeyRows(): Promise<readonly EncryptedPlatformProviderKeyRow[]> {
    return this.platformKeys;
  }
}

async function binding(stored: StoredBinding): Promise<StoredSessionProviderAuthRow> {
  const auth = { type: "provider_api_key", provider_id: stored.providerId, access_mode: "user_api_key", token: stored.token };
  return {
    sessionId: stored.sessionId,
    providerId: stored.providerId,
    vaultId: "vlt_1",
    credentialId: `cred_${stored.sessionId}_${stored.providerId}`,
    accessMode: "user_api_key",
    credentialAuthType: "provider_api_key",
    credentialProviderId: stored.providerId,
    credentialAccessMode: "user_api_key",
    encryptedAuth: await encryptAES256GCM(new TextEncoder().encode(JSON.stringify(auth)), MasterKeyHex),
    archived: stored.archived ?? false,
    revoked: false,
  };
}

async function platformKey(providerId: PlatformHostedProviderId, key: string): Promise<EncryptedPlatformProviderKeyRow> {
  return {
    keyId: `pfk_${providerId}`,
    providerId,
    encryptedKey: await encryptAES256GCM(new TextEncoder().encode(key), MasterKeyHex),
    weight: 1,
    priority: 0,
    cacheScope: providerId,
    status: "active",
    updatedAt: "2026-11-01T00:00:00Z",
  };
}

describe("the Gateway selects the key of each request by its model's provider", () => {
  test("each provider of a Session uses its own credential, a hosted provider without one the platform key, and no other key stands in", async () => {
    const store = new MemoryGatewayCredentialStore(
      [
        await binding({ sessionId: "sesn_first", providerId: "anthropic", token: "session-anthropic" }),
        await binding({ sessionId: "sesn_first", providerId: "moonshotai", token: "session-moonshotai" }),
        await binding({ sessionId: "sesn_second", providerId: "openai", token: "session-openai" }),
        await binding({ sessionId: "sesn_third", providerId: "anthropic", token: "session-archived", archived: true }),
      ],
      [await platformKey("openai", "platform-openai"), await platformKey("anthropic", "platform-anthropic")],
    );
    const outgoing: OutgoingRequest[] = [];
    const service = gateway(store, scriptedFetch(outgoing, () => "stream"));

    const cases: readonly { readonly request: ProviderRequest; readonly key: string | undefined; readonly error?: string }[] = [
      { request: modelRequest("sesn_first", "moonshotai"), key: "session-moonshotai" },
      { request: modelRequest("sesn_first", "anthropic"), key: "session-anthropic" },
      { request: modelRequest("sesn_first", "openai"), key: "platform-openai" },
      { request: modelRequest("sesn_first", "zai"), key: undefined, error: "credential_required" },
      { request: modelRequest("sesn_second", "openai", true), key: "platform-openai" },
      { request: modelRequest("sesn_third", "anthropic"), key: undefined, error: "credential_unavailable" },
      { request: modelRequest("sesn_first", "deepseek"), key: undefined, error: "provider_unavailable" },
    ];
    for (const scenario of cases) {
      const before = outgoing.length;
      const result = await answer(service, scenario.request);
      const label = `${scenario.request.sessionId} ${scenario.request.model?.providerId} ${scenario.request.requestKind}`;
      if (scenario.key === undefined) {
        expect(outgoing.length, label).toBe(before);
        expect(result.error?.error?.code, label).toBe(scenario.error!);
      } else {
        expect(outgoing.slice(before).map((request) => request.key), label).toEqual([scenario.key]);
        expect(result.error, label).toBeUndefined();
        expect(result.finished, label).toBe(true);
      }
    }
  });

  test("a hosted provider whose one platform key is rejected answers provider_unavailable after one request with that key", async () => {
    const store = new MemoryGatewayCredentialStore([], [await platformKey("deepseek", "platform-deepseek")]);
    const outgoing: OutgoingRequest[] = [];
    const result = await answer(gateway(store, scriptedFetch(outgoing, () => "invalid-key")), modelRequest("sesn_first", "deepseek"));

    expect(outgoing.map((request) => request.key)).toEqual(["platform-deepseek"]);
    expect(result.error?.error).toMatchObject({ code: "provider_unavailable" });
  });

  test("a hosted provider whose one platform key is rate limited answers a retryable provider_rate_limited after one request", async () => {
    const store = new MemoryGatewayCredentialStore([], [await platformKey("deepseek", "platform-deepseek")]);
    const outgoing: OutgoingRequest[] = [];
    const result = await answer(gateway(store, scriptedFetch(outgoing, () => "rate-limit")), modelRequest("sesn_first", "deepseek"));

    expect(outgoing.map((request) => request.key)).toEqual(["platform-deepseek"]);
    expect(result.error?.error).toMatchObject({ code: "provider_rate_limited", retryable: true, fatal: false });
  });

  test("a Session key that the provider rejects fails the request with credential_required after one attempt and no platform key", async () => {
    const store = new MemoryGatewayCredentialStore(
      [await binding({ sessionId: "sesn_first", providerId: "anthropic", token: "session-anthropic" })],
      [await platformKey("anthropic", "platform-anthropic")],
    );
    const outgoing: OutgoingRequest[] = [];
    const result = await answer(gateway(store, scriptedFetch(outgoing, () => "invalid-key")), modelRequest("sesn_first", "anthropic"));

    expect(outgoing.map((request) => request.key)).toEqual(["session-anthropic"]);
    expect(result.error?.error).toMatchObject({ code: "credential_required", retryable: false, fatal: true });
    expect(result.error?.error?.code).not.toBe("provider_key_unavailable");
  });
});
