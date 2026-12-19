import { describe, expect, test } from "bun:test";
import { Metadata } from "@grpc/grpc-js";
import { NormalizedProviderEventType } from "@tetral/gateway-lowering/src/normalized-stream.js";
import { ProviderFinishReason, ProviderStreamEventType } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { ProviderStreamEvent } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { NormalizedProviderEvent } from "@tetral/gateway-lowering/src/normalized-stream.js";
import { ProviderCredentialResolver } from "../../src/providers/credentials.js";
import { classifyProviderFailure, PlatformKeyPool, ProviderKeyFailureError } from "../../src/providers/pool.js";
import type { GatewayCatalogProviderId, PlatformHostedProviderId } from "../../src/providers/pool.js";
import { ProviderGatewayServiceShell } from "../../src/service.js";
import { validProviderRequest, writtenLogs } from "./fixtures.js";

const Models: Readonly<Record<GatewayCatalogProviderId, string>> = {
  anthropic: "claude-opus-5-5",
  openai: "gpt-6.2-astra",
  deepseek: "deepseek-flash",
  moonshotai: "kimi-k3.1-pro",
  zai: "glm-5.4",
  stepfun: "step-5",
  minimax: "minimax-m4",
};

const VendorWords = "vendor-body-canary";
const error = (fields: Record<string, unknown>) => ({ error: { message: VendorWords, ...fields } });
const creditTooLow = `Your credit balance is too low to access the Anthropic API. ${VendorWords}`;

type Told = "auth_rejected" | "quota_exhausted" | "plan_required" | "rate_limited";
const ofTheAccount: ReadonlyArray<readonly [GatewayCatalogProviderId, number, unknown, Told]> = [
  ["stepfun", 401, { code: 401, msg: `Invalid API Key! ${VendorWords}`, data: null }, "auth_rejected"],
  ["stepfun", 402, { code: 402, msg: `Quota exhausted ${VendorWords}`, data: null }, "quota_exhausted"],
  ["stepfun", 429, { code: 429, msg: `Too many requests ${VendorWords}`, data: null }, "rate_limited"],
  ["minimax", 401, error({ type: "authentication_error" }), "auth_rejected"],
  ["minimax", 403, error({ type: "permission_error" }), "auth_rejected"],
  ["minimax", 402, error({ type: "billing_error" }), "quota_exhausted"],
  ["minimax", 429, error({ type: "rate_limit_error" }), "rate_limited"],
  ["zai", 401, error({ code: "1001" }), "auth_rejected"],
  ["zai", 429, error({ code: "1113" }), "quota_exhausted"],
  ["zai", 429, error({ code: "1316" }), "quota_exhausted"],
  ["zai", 429, error({ code: "1302" }), "rate_limited"],
  ["moonshotai", 401, error({ type: "invalid_authentication_error" }), "auth_rejected"],
  ["moonshotai", 403, error({ type: "permission_denied_error" }), "auth_rejected"],
  ["moonshotai", 429, error({ type: "exceeded_current_quota_error" }), "quota_exhausted"],
  ["moonshotai", 403, error({ message: `balance is not enough ${VendorWords}` }), "quota_exhausted"],
  ["moonshotai", 429, error({ type: "rate_limit_reached_error" }), "rate_limited"],
  ["anthropic", 401, error({ type: "authentication_error" }), "auth_rejected"],
  ["anthropic", 403, error({ type: "permission_error" }), "auth_rejected"],
  ["anthropic", 400, error({ type: "invalid_request_error", message: creditTooLow }), "quota_exhausted"],
  ["anthropic", 402, error({ type: "billing_error" }), "quota_exhausted"],
  ["anthropic", 429, error({ type: "rate_limit_error" }), "rate_limited"],
  ["deepseek", 401, error({ type: "authentication_error" }), "auth_rejected"],
  ["deepseek", 402, error({ message: "Insufficient Balance" }), "quota_exhausted"],
  ["deepseek", 402, error({}), "quota_exhausted"],
  ["deepseek", 429, error({}), "rate_limited"],
  ["openai", 401, error({ code: "invalid_api_key" }), "auth_rejected"],
  ["openai", 401, error({ code: "a_code_not_known" }), "auth_rejected"],
  ["openai", 403, error({ code: "a_code_not_known" }), "auth_rejected"],
  ["openai", 402, error({ code: "a_code_not_known" }), "quota_exhausted"],
  ["openai", 429, error({ code: "insufficient_quota", type: "insufficient_quota" }), "quota_exhausted"],
  ["openai", 429, error({ type: "usage_limit_reached" }), "quota_exhausted"],
  ["openai", 403, error({ code: "usage_not_included" }), "plan_required"],
  ["openai", 429, error({ code: "rate_limit_exceeded" }), "rate_limited"],
];

const onPlatformKeys = ofTheAccount.flatMap(([provider, statusCode, body, told]) =>
  provider === "anthropic" || provider === "deepseek" || provider === "stepfun" || (provider === "openai" && statusCode === 429) ? [[provider, statusCode, body, told] as const] : []);

const toldToTheSession = {
  auth_rejected: { code: "credential_required", message: "The provider rejected the Session's credential.", retryable: false, fatal: true },
  quota_exhausted: { code: "credential_required", message: "The provider account of the Session's credential has no quota or credit left.", retryable: false, fatal: true },
  plan_required: { code: "credential_required", message: "The plan of the Session's provider account does not include this model or feature.", retryable: false, fatal: true },
  rate_limited: { code: "provider_rate_limited", message: "Provider rate limit reached.", retryable: true, fatal: false },
} as const;

describe("a provider's refusal for the account", () => {
  test.each(ofTheAccount)("%s %d %j on the Session's own key is told and counted as %s after one attempt", async (providerId, statusCode, body, told) => {
    const gateway = refusing(providerId, () => true, { statusCode, body }, sessionKey(providerId));
    const events = await gateway.turn();

    expect(gateway.attempts).toEqual(["session"]);
    expect(events.map((event) => event.providerError?.error)).toEqual([expect.objectContaining(toldToTheSession[told])]);
    expect(JSON.stringify(events)).not.toContain(VendorWords);
    expect(gateway.failedBecause()).toEqual([told]);
    expect(gateway.counted()).toEqual({ [`${providerId} ${told}`]: 1 });
  });

  test.each(onPlatformKeys)("%s %d %j on a platform key moves the turn to the next key and is counted as %s", async (providerId, statusCode, body, told) => {
    const gateway = refusing(providerId, (key) => key === "pfk_1", { statusCode, body }, platformKeys(providerId));
    const events = await gateway.turn();

    expect(gateway.attempts).toEqual(["pfk_1", "pfk_2"]);
    expect(events.map((event) => event.type)).toEqual([ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH]);
    expect(gateway.counted()).toEqual({ [`${providerId} ${told}`]: 1 });
  });

  test("DeepSeek's balance refusal that carries no HTTP status is told and counted as the others", async () => {
    const gateway = refusing("deepseek", () => true, { body: { message: "Insufficient Balance" }, networkError: true }, sessionKey("deepseek"));
    const events = await gateway.turn();

    expect(gateway.attempts).toEqual(["session"]);
    expect(events.map((event) => event.providerError?.error)).toEqual([expect.objectContaining(toldToTheSession.quota_exhausted)]);
    expect(gateway.counted()).toEqual({ "deepseek quota_exhausted": 1 });
  });

  test("a refusal of the request itself keeps its own code and counts no cause", async () => {
    const gateway = refusing("anthropic", () => true, { statusCode: 400, body: error({ type: "invalid_request_error" }) }, sessionKey("anthropic"));
    const events = await gateway.turn();

    expect(events.map((event) => event.providerError?.error?.code)).toEqual(["provider_request_invalid"]);
    expect(gateway.failedBecause()).toEqual([undefined]);
    expect(gateway.counted()).toEqual({});
  });
});

function sessionKey(providerId: GatewayCatalogProviderId): ProviderCredentialResolver {
  return {
    resolve: async () => ({
      ok: true,
      credential: {
        source: "session", authType: "provider_api_key", providerId, supplyMode: `${providerId}-api-key`,
        vaultId: "vlt_own", credentialId: "cred_own", accessMode: "api_key", apiKey: "own-key",
      },
    }),
    recordPlatformFailure: () => { throw new Error("the Session's own key reached the platform's pool"); },
  } as unknown as ProviderCredentialResolver;
}

function platformKeys(providerId: PlatformHostedProviderId): ProviderCredentialResolver {
  const keys = ["pfk_1", "pfk_2"].map((keyId, index) => ({ keyId, providerId, key: `key-${keyId}`, weight: 1, priority: index, cacheScope: "test" }));
  const pool = new PlatformKeyPool(keys, { random: () => 0 });
  return new ProviderCredentialResolver({
    store: { loadActiveSessionProviderAuth: async () => undefined, loadPlatformProviderKeyRows: async () => [] },
    platformPool: {
      select: async (provider, options) => pool.select(provider, options),
      recordFailure: (keyId, classification) => pool.recordFailure(keyId, classification),
    },
    masterKeyHex: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
  });
}

function refusing(
  providerId: GatewayCatalogProviderId,
  refuses: (key: string) => boolean,
  refusal: { readonly statusCode?: number; readonly body: unknown; readonly networkError?: boolean },
  credentialResolver: ProviderCredentialResolver,
) {
  const attempts: string[] = [];
  const records: Array<{ readonly event?: string; readonly reason?: string }> = [];
  const request = validProviderRequest({ model: { providerId, modelId: Models[providerId], variant: "" } });
  const service = new ProviderGatewayServiceShell({
    authenticator: { authenticate: () => ({ ok: true, runtimeId: "runtime_accounts" }) },
    runtimeBindingTokenVerifier: { verify: () => true },
    ready: () => true,
    logger: writtenLogs(records),
    credentialResolver,
    providerStreamer: {
      stream: async function* ({ credential }): AsyncGenerator<NormalizedProviderEvent> {
        const key = credential?.source === "platform" ? credential.platformKey.keyId : "session";
        attempts.push(key);
        if (refuses(key)) {
          throw new ProviderKeyFailureError(classifyProviderFailure(providerId, refusal), refusal.networkError === true ? "transport_failure" : "http_rejection");
        }
        yield { type: NormalizedProviderEventType.Finish, finish: { reason: ProviderFinishReason.PROVIDER_FINISH_REASON_STOP, metadataJson: "{}" } };
      },
    },
  });
  return {
    attempts,
    failedBecause: () => records.filter(({ event }) => event === "provider_request_streamed_failed").map(({ reason }) => reason),
    turn: async () => {
      const events: ProviderStreamEvent[] = [];
      for await (const event of service.streamProviderRequest(request, new Metadata())) events.push(event);
      return events;
    },
    counted: () => Object.fromEntries([...service.metricsText().matchAll(/^providergateway_provider_rejected_total\{provider="(\w+)",cause="(\w+)"\} (\d+)$/gm)]
      .map(([, provider, cause, count]) => [`${provider} ${cause}`, Number(count)])),
  };
}
