import { describe, expect, test } from "bun:test";
import { credentials, Metadata, status as grpcStatus } from "@grpc/grpc-js";
import type { ServiceError } from "@grpc/grpc-js";
import {
  ProviderGatewayServiceClient,
  ProviderRequestKind,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type {
  DescribeModelLimitsRequest,
  DescribeModelLimitsResponse,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { DefaultTurnAdmissionLimits } from "../../src/admission.js";
import { createProviderGatewayApp } from "../../src/app.js";
import { ProviderCredentialResolver } from "../../src/providers/credentials.js";
import type { GatewayCredentialStore, PlatformCredentialPool, SessionProviderAuthRow } from "../../src/providers/credentials.js";
import { testRoleKeys } from "../../../protocol/test/unit/role-keys.js";
import { signedRuntimeBindingToken } from "./fixtures.js";

const RuntimeId = "runtime-of-the-limits";
const BindingKey = "gateway-model-limits-binding-test-key-32";
const MasterKeyHex = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const Binding = { workspaceId: "wksp_1", sessionId: "sesn_1", sessionThreadId: "thrd_1", bindingId: "bind_1", bindingGeneration: 42 };

type Answer = DescribeModelLimitsResponse | { readonly code: grpcStatus; readonly message: string };

function question(overrides: Partial<DescribeModelLimitsRequest> = {}): DescribeModelLimitsRequest {
  return {
    ...Binding,
    runtimeBindingToken: signedRuntimeBindingToken(Binding, RuntimeId, BindingKey, "2099-01-01T00:00:00Z"),
    runtimeProcessId: "process-test",
    requestKind: ProviderRequestKind.PROVIDER_REQUEST_KIND_AGENT_PROVIDER_REQUEST,
    model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" },
    ...overrides,
  };
}

function caller(role = "runtime", runtimeIds: readonly string[] = [RuntimeId]): Metadata {
  const metadata = new Metadata();
  metadata.set("authorization", `bearer ${testRoleKeys.token(role)}`);
  for (const runtimeId of runtimeIds) metadata.add("tetral-runtime-id", runtimeId);
  return metadata;
}

function poolOf(keyIds: readonly string[], failure = "platform_keys_exhausted"): PlatformCredentialPool {
  return {
    select: async (providerId) => keyIds[0] === undefined
      ? { ok: false as const, error: { code: failure, message: "Platform provider keys are temporarily exhausted.", retryable: true, fatal: false, statusCode: 503, retryAfterMs: 5_000 } }
      : { ok: true as const, key: { keyId: keyIds[0], providerId, key: `sk-${keyIds[0]}`, weight: 1, priority: 0, cacheScope: `${providerId}-scope` } },
  };
}

function storeOf(row: SessionProviderAuthRow | undefined): GatewayCredentialStore {
  return {
    loadActiveSessionProviderAuth: async () => row,
    loadPlatformProviderKeyRows: async () => [],
  };
}

async function asked(
  rows: ReadonlyArray<readonly [string, DescribeModelLimitsRequest, Metadata]>,
  options: { readonly keys?: readonly string[]; readonly failure?: string; readonly stored?: SessionProviderAuthRow; readonly ready?: boolean } = {},
): Promise<Array<readonly [string, Answer]>> {
  const app = createProviderGatewayApp({
    ready: () => options.ready ?? true,
    logger: { info: () => undefined, error: () => undefined },
    config: {
      grpcBindAddress: "127.0.0.1:0",
      roleToken: testRoleKeys.token("gateway"),
      rolePublicKey: testRoleKeys.publicKey,
      runtimeBindingTokenHMACKey: BindingKey,
      drainTimeoutMs: 1_000,
      cancelJoinTimeoutMs: 1_000,
      vaultKeyHex: MasterKeyHex,
      agentControllerGrpcAddress: "127.0.0.1:1",
      turnAdmission: DefaultTurnAdmissionLimits,
      requestMediaTriggerBytes: 26_214_400,
      requestMediaTargetBytes: 20_971_520,
    },
    credentialResolver: new ProviderCredentialResolver({
      store: storeOf(options.stored),
      platformPool: poolOf(options.keys ?? ["pfk_limits"], options.failure),
      masterKeyHex: MasterKeyHex,
    }),
  });
  const { grpcPort } = await app.start();
  const client = new ProviderGatewayServiceClient(`127.0.0.1:${grpcPort}`, credentials.createInsecure());
  try {
    const answers: Array<readonly [string, Answer]> = [];
    for (const [name, request, metadata] of rows) {
      answers.push([name, await new Promise<Answer>((resolve) => {
        client.describeModelLimits(request, metadata, (error: ServiceError | null, response: DescribeModelLimitsResponse) => {
          resolve(error === null ? response : { code: error.code, message: error.details });
        });
      })]);
    }
    return answers;
  } finally {
    client.close();
    await app.shutdown();
  }
}

describe("Gateway model limits", () => {
  test("a Runtime that holds the thread's binding learns the limits of the model's supply and the model's own window", async () => {
    const reviewer = ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER;
    const model = (providerId: string, modelId: string) => ({ providerId, modelId, variant: "" });
    expect(await asked([
      ["an Anthropic model of an agent", question(), caller()],
      ["an OpenAI model of the approval review", question({ requestKind: reviewer, model: model("openai", "gpt-6-luna") }), caller()],
      ["a model with a larger output limit", question({ model: model("deepseek", "deepseek-flash") }), caller()],
      ["a StepFun model of an agent", question({ model: model("stepfun", "step-5") }), caller()],
      ["a MiniMax model of an agent", question({ model: model("minimax", "minimax-m4") }), caller()],
    ])).toEqual([
      ["an Anthropic model of an agent", { contextWindowTokens: 1_000_000, outputTokenLimit: 128_000, nativeContextWindowTokens: 1_000_000 }],
      ["an OpenAI model of the approval review", { contextWindowTokens: 1_050_000, outputTokenLimit: 128_000, nativeContextWindowTokens: 1_050_000 }],
      ["a model with a larger output limit", { contextWindowTokens: 1_000_000, outputTokenLimit: 384_000, nativeContextWindowTokens: 1_000_000 }],
      ["a StepFun model of an agent", { contextWindowTokens: 1_000_000, outputTokenLimit: 65_536, nativeContextWindowTokens: 1_000_000 }],
      ["a MiniMax model of an agent", { contextWindowTokens: 1_000_000, outputTokenLimit: 262_144, nativeContextWindowTokens: 1_000_000 }],
    ]);
    expect(await asked([
      ["a session-key-only Kimi model", question({ model: model("moonshotai", "kimi-k3.1-pro") }), caller()],
    ])).toEqual([
      ["a session-key-only Kimi model", { code: grpcStatus.FAILED_PRECONDITION, message: "credential_required" }],
    ]);
  });

  test("a caller that is not the binding's Runtime, an unsupported question and a model with no usable credential are refused in the Gateway's own words", async () => {
    const summary = ProviderRequestKind.PROVIDER_REQUEST_KIND_COMPACTION_SUMMARY;
    const reviewerSummary = ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER_COMPACTION;
    const unspecified = ProviderRequestKind.PROVIDER_REQUEST_KIND_UNSPECIFIED;
    const kind = { code: grpcStatus.INVALID_ARGUMENT, message: "model limits are described for an agent request or an approval review" };
    const named = { code: grpcStatus.INVALID_ARGUMENT, message: "model limits are described for a named model" };
    const binding = { code: grpcStatus.PERMISSION_DENIED, message: "runtime binding token rejected" };
    const otherThread = signedRuntimeBindingToken({ ...Binding, sessionThreadId: "thrd_2" }, RuntimeId, BindingKey, "2099-01-01T00:00:00Z");
    const otherKey = signedRuntimeBindingToken(Binding, RuntimeId, "another-binding-token-test-key-of-32b", "2099-01-01T00:00:00Z");
    const expired = signedRuntimeBindingToken(Binding, RuntimeId, BindingKey, "2020-01-01T00:00:00Z");
    expect(await asked([
      ["no role token", question(), new Metadata()],
      ["another role", question(), caller("agent-controller")],
      ["a summary request", question({ requestKind: summary }), caller()],
      ["a reviewer's summary request", question({ requestKind: reviewerSummary }), caller()],
      ["no request kind", question({ requestKind: unspecified }), caller()],
      ["no model", question({ model: undefined }), caller()],
      ["a model with no provider", question({ model: { providerId: "", modelId: "claude-opus-5-5", variant: "" } }), caller()],
      ["another Runtime", question(), caller("runtime", ["runtime-of-another"])],
      ["a token of another thread", question({ runtimeBindingToken: otherThread }), caller()],
      ["a token of another generation", question({ bindingGeneration: 43 }), caller()],
      ["a token of another binding", question({ bindingId: "bind_2" }), caller()],
      ["a token of another process", question({ runtimeProcessId: "process-of-another" }), caller()],
      ["a token signed with another key", question({ runtimeBindingToken: otherKey }), caller()],
      ["a token past its time", question({ runtimeBindingToken: expired }), caller()],
      ["a model the Gateway does not list", question({ model: { providerId: "anthropic", modelId: "claude-opus-4-9", variant: "" } }), caller()],
      ["a model with no platform key left", question(), caller()],
      ["a model the platform does not host, in a Session with no credential", question({ model: { providerId: "moonshotai", modelId: "kimi-k3.1-pro", variant: "" } }), caller()],
    ], { keys: [] })).toEqual([
      ["no role token", { code: grpcStatus.UNAUTHENTICATED, message: "unauthenticated" }],
      ["another role", { code: grpcStatus.PERMISSION_DENIED, message: "permission denied" }],
      ["a summary request", kind],
      ["a reviewer's summary request", kind],
      ["no request kind", kind],
      ["no model", named],
      ["a model with no provider", named],
      ["another Runtime", binding],
      ["a token of another thread", binding],
      ["a token of another generation", binding],
      ["a token of another binding", binding],
      ["a token of another process", binding],
      ["a token signed with another key", binding],
      ["a token past its time", binding],
      ["a model the Gateway does not list", { code: grpcStatus.FAILED_PRECONDITION, message: "provider_unavailable" }],
      ["a model with no platform key left", { code: grpcStatus.FAILED_PRECONDITION, message: "provider_unavailable" }],
      ["a model the platform does not host, in a Session with no credential", { code: grpcStatus.FAILED_PRECONDITION, message: "credential_required" }],
    ]);
    const revoked: SessionProviderAuthRow = {
      providerId: "anthropic", vaultId: "vlt_1", credentialId: "cred_1", accessMode: "api_key",
      credentialAuthType: "provider_api_key", credentialProviderId: "anthropic", credentialAccessMode: "api_key",
      encryptedAuth: new Uint8Array([1]), archived: false, revoked: true,
    };
    expect(await asked([
      ["a Session whose credential is revoked", question(), caller()],
      ["the approval review of that Session, which uses the platform's key", question({ requestKind: ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER }), caller()],
    ], { stored: revoked })).toEqual([
      ["a Session whose credential is revoked", { code: grpcStatus.FAILED_PRECONDITION, message: "credential_unavailable" }],
      ["the approval review of that Session, which uses the platform's key", { contextWindowTokens: 1_000_000, outputTokenLimit: 128_000, nativeContextWindowTokens: 1_000_000 }],
    ]);
    expect(await asked([["a key pool that fails in a word of its own", question(), caller()]], { keys: [], failure: "platform_pool_offline" })).toEqual([
      ["a key pool that fails in a word of its own", { code: grpcStatus.FAILED_PRECONDITION, message: "provider_unavailable" }],
    ]);
    expect(await asked([["a Gateway that is not ready", question(), caller()]], { ready: false })).toEqual([
      ["a Gateway that is not ready", { code: grpcStatus.UNAVAILABLE, message: "gateway service not ready" }],
    ]);
  });
});
