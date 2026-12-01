import type { SQLSource } from "@tetral/ts-dbconnect";
import { causeOf, semanticErrorFields } from "@tetral/ts-observability";

import { createProviderGatewayApp } from "./app.js";
import { AgentControllerAttachmentResolver } from "./attachments.js";
import { providerGatewayDeclarations } from "./logger.js";
import {
  CachedPlatformCredentialPool,
  ProviderCredentialResolver,
  SQLGatewayCredentialStore,
} from "./providers/credentials.js";
import { createProviderTransport } from "./providers/transport.js";
import { createNatsPreviewPublisher } from "./providers/preview-nats.js";
import { createProviderClientRegistry } from "./providers/clients.js";
import type { ProviderClientRegistry } from "./providers/clients.js";
import type { FetchFunction } from "@ai-sdk/provider-utils";
import { MaxIdBytes } from "@tetral/gateway-protocol/src/bounds.js";
import { SQLOpenAIOAuthCredentialRefreshWriter } from "./providers/openai-oauth-refresh.js";
import type { SQLOpenAIOAuthCredentialRefreshWriterOptions } from "./providers/openai-oauth-refresh.js";
import type { ProviderGatewayApp } from "./app.js";
import type { ProviderGatewayConfig } from "./config.js";
import type { GatewayLogRecord, GatewayLogger } from "./logger.js";
import type { GatewayCredentialSQL } from "./providers/credentials.js";
import type { GatewayModelWarning } from "./providers/clients.js";

export interface ProviderGatewayDependencies {
  readonly app: ProviderGatewayApp;
  readonly credentialResolver: ProviderCredentialResolver;
  readonly providerStreamer: ProviderClientRegistry;
  readonly close: (deadline?: Date) => Promise<void>;
}

export type ProviderGatewaySQL = SQLSource<GatewayCredentialSQL & SQLOpenAIOAuthCredentialRefreshWriterOptions["sql"]>;

const quarantineCodes: ReadonlySet<string> = new Set(Object.keys(providerGatewayDeclarations.events.platform_provider_key_quarantined?.errors ?? {}));

export async function buildProviderGatewayDependencies(input: {
  readonly config: ProviderGatewayConfig;
  readonly logger: GatewayLogger;
  readonly sql: ProviderGatewaySQL;
  readonly ready: () => boolean;
}): Promise<ProviderGatewayDependencies> {
  const sql = input.sql;
  const credentialStore = new SQLGatewayCredentialStore(sql);
  const platformPool = new CachedPlatformCredentialPool({
    store: credentialStore,
    masterKeyHex: input.config.vaultKeyHex,
    poolOptions: {
      onQuarantine: (event) => {
        input.logger.error({
          event: "platform_provider_key_quarantined",
          "event.kind": "platform_provider_key_quarantined",
          operation: "platform_key_pool",
          component: "gateway",
          "provider.id": event.providerId,
          "credential.origin": "platform",
          ...(event.providerError.statusCode === undefined ? {} : { "provider.status_code": event.providerError.statusCode }),
          ...semanticErrorFields({
            errorCode: quarantineCodes.has(event.providerError.code ?? "") ? event.providerError.code as string : "provider_error",
            cause: causeOf(`the model backend rejected a platform key${event.providerError.statusCode === undefined ? "" : ` with HTTP ${event.providerError.statusCode}`}`),
          }),
        });
      },
    },
  });
  const credentialResolver = new ProviderCredentialResolver({
    store: credentialStore,
    platformPool,
    masterKeyHex: input.config.vaultKeyHex,
  });
  const providerTransport = createProviderTransport();
  const providerStreamer = createCommandProviderStreamer({
    sql,
    masterKeyHex: input.config.vaultKeyHex,
    fetch: providerTransport.fetch,
    logger: input.logger,
  });
  const attachmentResolver = new AgentControllerAttachmentResolver({
    address: input.config.agentControllerGrpcAddress,
    roleToken: input.config.roleToken,
  });
  let previewPublisher;
  try {
    previewPublisher = input.config.previewNats === undefined ? undefined : await createNatsPreviewPublisher(input.config.previewNats, input.logger);
  } catch (error) {
    await Promise.allSettled([attachmentResolver.close(), providerTransport.close()]);
    throw new Error("gateway preview credential startup failed", { cause: error });
  }
  const app = createProviderGatewayApp({
    config: input.config,
    logger: input.logger,
    ready: input.ready,
    credentialResolver,
    attachmentResolver,
    providerStreamer,
    ...(previewPublisher === undefined ? {} : { previewPublisher }),
    bootstrap: async () => {
      await platformPool.warm();
    },
  });
  return {
    app,
    credentialResolver,
    providerStreamer,
    close: async (deadline) => {
      let failure: unknown;
      let failed = false;
      for (const close of [
        () => providerTransport.close(deadline),
        () => attachmentResolver.close(),
      ]) {
        try {await close();} catch (error) {if (!failed) failure=error;failed=true;}
      }
      if (failed) throw failure;
    },
  };
}

function createCommandProviderStreamer(input: {
  readonly sql: SQLOpenAIOAuthCredentialRefreshWriterOptions["sql"];
  readonly masterKeyHex: string;
  readonly fetch: FetchFunction;
  readonly logger: GatewayLogger;
}): ProviderClientRegistry {
  return createProviderClientRegistry({
    fetch: input.fetch,
    onModelWarnings: (event) => logProviderModelWarnings(input.logger, event),
    openAIOAuthCredentialRefreshWriter: new SQLOpenAIOAuthCredentialRefreshWriter({
      sql: input.sql,
      masterKeyHex: input.masterKeyHex,
      fetch: input.fetch,
    }),
  });
}

function logProviderModelWarnings(
  logger: GatewayLogger,
  event: { readonly providerId: string; readonly modelId: string; readonly warnings: readonly GatewayModelWarning[] },
): void {
  const encoder = new TextEncoder();
  const bounded = (value: string | undefined): value is string =>
    value !== undefined && value.length > 0 && encoder.encode(value).byteLength <= MaxIdBytes;
  const types = [...new Set(event.warnings.map((warning) => warning.type).filter(bounded))].sort();
  const features = [...new Set(event.warnings.map((warning) => warning.feature).filter(bounded))].slice(0, 8);
  const record: GatewayLogRecord = {
    event: "provider.model_warnings",
    "event.kind": "model_warnings",
    component: "gateway",
    operation: "provider.stream",
    "provider.id": event.providerId,
    "model.id": event.modelId,
    reason: types.join(","),
    "warning.count": event.warnings.length,
    ...(features.length === 0 ? {} : { "warning.features": features.join(",") }),
  };
  const diagnostic = logger as GatewayLogger & { readonly warn?: GatewayLogger["info"] };
  try {
    (diagnostic.warn ?? diagnostic.info).call(diagnostic, record);
  } catch {

  }
}
