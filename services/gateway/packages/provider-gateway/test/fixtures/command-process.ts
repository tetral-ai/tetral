import { runProviderGatewayCommand } from "../../src/command.js";
import type { ProviderGatewayCommandOptions, ProviderGatewayCommandDependencies } from "../../src/command.js";
import { runProcessEntry } from "@tetral/ts-observability";
import { Metadata } from "@grpc/grpc-js";
import type { ProviderRequest } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { ProviderRequestStreamer } from "../../src/service.js";
import { testRoleKeys } from "../../../protocol/test/unit/role-keys.js";
import { signedRuntimeBindingToken, validProviderRequest } from "../unit/fixtures.js";

export const failureSentinel = "PRIVATE_COMMAND_FAILURE_NON_TOKEN_SENTINEL";
export const failureText = "the fixture failed this phase";
export const laterFailureText = "the fixture failed a later close";
export function commandEnv(): Record<string, string> {
  return {
    TETRAL_PROVIDER_GATEWAY_GRPC_ADDR: "127.0.0.1:0",
    TETRAL_PROVIDER_GATEWAY_HTTP_ADDR: "127.0.0.1:0",
    TETRAL_DEPLOYMENT_ENVIRONMENT: "test",
    TETRAL_SERVICE_VERSION: "test",
    TETRAL_ROLE_TOKEN: testRoleKeys.token("provider-gateway"),
    TETRAL_ROLE_PUBLIC_KEY: testRoleKeys.publicKey,
    TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY: "gateway-runtime-binding-token-test-key-32",
    TETRAL_DATABASE_URL: "postgres://gateway-readonly.example/tetral",
    ENGINE_VAULT_KEY: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    TETRAL_AGENT_CONTROLLER_GRPC_ADDR: "agent-controller.internal.example:9090",
  };
}
export function commandFixture(mode: string, event: (name: string) => void = () => undefined) {
  const failure = new Error(failureText);
  const laterFailure = new Error(laterFailureText);
  const close = async (phase: string) => {
    event(phase + ".close");
    if (mode === phase || mode.endsWith("both_cleanup") || (phase === "app" && mode.endsWith("_failure"))) throw phase === "app" ? failure : laterFailure;
  };
  const dependencies: ProviderGatewayCommandDependencies = {
    credentialResolver: undefined as never, providerStreamer: undefined as never, close: async () => close("database"),
    app: {
      service: undefined as never, health: () => ({ ok: true }), ready: () => ({ ready: true }),
      start: async () => { event("listener.start"); if (mode === "listener") throw failure; return { grpcPort: 1, httpUrl: new URL("http://127.0.0.1:1") }; },
      shutdown: async () => close("app"),
    },
  };
  const options: ProviderGatewayCommandOptions = {
    dependencyBuilder: async () => { event("dependency.build"); if (mode === "dependency") throw failure; return dependencies; },
    waitForever: async () => {
      event("wait");
      if (mode.startsWith("wait")) throw failure;
      if (mode.startsWith("SIG")) {
        setTimeout(() => process.kill(process.pid, mode.startsWith("SIGINT") ? "SIGINT" : "SIGTERM"), 0);
        return await new Promise<never>(() => undefined);
      }
      return undefined as never;
    },
  };
  return { options, failure, laterFailure };
}
const FixtureRuntimeId = "runtime-fixture";

export function admittedProviderCall(): { readonly request: ProviderRequest; readonly metadata: Metadata } {
  const request = validProviderRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" }, attachments: [] });
  const metadata = new Metadata();
  metadata.set("authorization", `bearer ${testRoleKeys.token("runtime")}`);
  metadata.set("tetral-runtime-id", FixtureRuntimeId);
  return {
    request: { ...request, runtimeBindingToken: signedRuntimeBindingToken(request, FixtureRuntimeId, commandEnv().TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY!) },
    metadata,
  };
}

export function heldProviderStreamer(entered: () => void, held: Promise<void>, joined: () => void): ProviderRequestStreamer {
  return {
    joinIteratorReturn: true,
    stream: async function* () {
      entered();
      await held;
      joined();
    },
  };
}

if (import.meta.main) {
  Object.assign(process.env, commandEnv());
  const fixture = commandFixture(process.argv[2] ?? "none", (event) => process.stdout.write(event + "\n"));
  await runProcessEntry((processBoundary) => runProviderGatewayCommand({ ...fixture.options, processBoundary }));
}
