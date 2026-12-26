import { asSQLSource } from "@tetral/ts-dbconnect";
import type { SQLSource } from "@tetral/ts-dbconnect";
import {
  ProviderRequestKind,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { reviewerThreadRequest } from "@tetral/gateway-protocol/src/bounds.js";
import { normalizeProviderError } from "@tetral/gateway-lowering/src/errors.js";
import { GatewayStandardRoutes, lookupGatewayModel } from "./catalog.js";
import { decryptAES256GCM } from "./crypto.js";
import { endpointRoute } from "./endpoints.js";
import type { EndpointBinding, EndpointRoute, ProviderEndpoints } from "./endpoints.js";
import { parseCanonicalOpenAIOAuthExpiry } from "./openai-oauth-expiry.js";
import {
  decryptPlatformProviderKeyRows,
  PlatformKeyPool,
  PlatformKeyPoolConstants,
} from "./pool.js";
import type {
  ProviderRequest,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { ProviderErrorInput } from "@tetral/gateway-lowering/src/errors.js";
import type { GatewayModelCatalogEntry, GatewaySupplyMode, GatewaySupplyProviderId } from "./catalog.js";
import type {
  EncryptedPlatformProviderKeyRow,
  PlatformKeySelectionOptions,
  PlatformHostedProviderId,
  PlatformKeyPoolOptions,
  PlatformKeySelection,
  PlatformProviderKey,
  ProviderFailureClassification,
} from "./pool.js";

export interface GatewayCredentialSQL {
  <T = unknown>(strings: TemplateStringsArray, ...values: unknown[]): PromiseLike<T>;
  begin?<T>(fn: (sql: GatewayCredentialSQL) => Promise<T>): Promise<T>;
}

export interface GatewayCredentialStore {
  readonly loadActiveSessionProviderAuth: (input: {
    readonly workspaceId: string;
    readonly sessionId: string;
    readonly providerId: string;
  }) => Promise<SessionProviderAuthRow | undefined>;
  readonly loadPlatformProviderKeyRows: () => Promise<readonly EncryptedPlatformProviderKeyRow[]>;
}

export interface SessionProviderAuthRow {
  readonly providerId: GatewaySupplyProviderId;
  readonly vaultId: string;
  readonly credentialId: string;
  readonly accessMode: string;
  readonly credentialAuthType?: "provider_api_key" | "provider_oauth" | undefined;
  readonly credentialProviderId?: string | undefined;
  readonly credentialAccessMode?: string | undefined;
  readonly encryptedAuth?: Uint8Array | undefined;
  readonly archived: boolean;
  readonly revoked: boolean;
  readonly sessionMetadata?: Readonly<Record<string, string>> | undefined;
  readonly effortRoutes?: readonly EffortRoute[] | undefined;
}

export interface EffortRoute extends EndpointRoute {
  readonly model: string;
}

export type ProviderCredentialResolverResult =
  | { readonly ok: true; readonly credential: ResolvedProviderCredential }
  | { readonly ok: false; readonly error: ProviderErrorInput; readonly cause?: unknown };

export type ResolvedProviderCredential =
  | ResolvedSessionAPIKeyCredential
  | ResolvedSessionOAuthCredential
  | ResolvedPlatformCredential;

export interface ResolvedSessionAPIKeyCredential {
  readonly source: "session";
  readonly authType: "provider_api_key";
  readonly providerId: GatewaySupplyProviderId;
  readonly supplyMode: Exclude<GatewaySupplyMode, "openai-chatgpt-oauth">;
  readonly vaultId: string;
  readonly credentialId: string;
  readonly accessMode: string;
  readonly apiKey: string;
  readonly endpoint?: EndpointRoute | undefined;
}

export interface ResolvedSessionOAuthCredential {
  readonly source: "session";
  readonly authType: "provider_oauth";
  readonly providerId: "openai";
  readonly supplyMode: "openai-chatgpt-oauth";
  readonly vaultId: string;
  readonly credentialId: string;
  readonly accessMode: "oauth";
  readonly accessToken: string;
  readonly refreshToken: string;
  readonly expiresAt: string;
  readonly accountId: string;
}

export interface ResolvedPlatformCredential {
  readonly source: "platform";
  readonly authType: "provider_api_key";
  readonly providerId: PlatformHostedProviderId;
  readonly supplyMode: Extract<GatewaySupplyMode, "anthropic-api-key" | "openai-api-key" | "deepseek-api-key" | "stepfun-api-key" | "minimax-api-key">;
  readonly platformKey: PlatformProviderKey;
}

export interface ProviderCredentialResolverOptions {
  readonly store: GatewayCredentialStore;
  readonly platformPool: PlatformCredentialPool;
  readonly masterKeyHex: string;
  readonly endpoints?: { readonly current: ProviderEndpoints } | undefined;
}

export interface PlatformCredentialPool {
  readonly select: (providerId: PlatformHostedProviderId, options?: PlatformKeySelectionOptions) => Promise<PlatformKeySelection>;
  readonly recordFailure?: (keyId: string, classification: ProviderFailureClassification) => void;
}

interface SessionCredentialAuth {
  readonly type?: string | undefined;
  readonly provider_id?: string | undefined;
  readonly access_mode?: string | undefined;
  readonly token?: string | undefined;
  readonly endpoint_token?: string | undefined;
  readonly endpoint_binding?: EndpointBinding | undefined;
  readonly access_token?: string | undefined;
  readonly refresh_token?: string | undefined;
  readonly expires_at?: string | undefined;
  readonly account_id?: string | undefined;
}

interface SessionProviderAuthSQLRow {
  readonly provider_id: string;
  readonly vault_id: string;
  readonly credential_id: string;
  readonly access_mode: string;
  readonly auth_type?: string | null | undefined;
  readonly credential_provider_id?: string | null | undefined;
  readonly credential_access_mode?: string | null | undefined;
  readonly encrypted_auth?: unknown;
  readonly archived_at?: string | null | undefined;
  readonly revoked_at?: string | null | undefined;
  readonly session_metadata?: string | null | undefined;
  readonly session_efforts?: string | null | undefined;
}

interface RecordedEffort {
  readonly level?: string;
  readonly route?: { readonly model?: string; readonly base_url?: string; readonly upstream_model?: string } | null;
}

interface PlatformProviderKeySQLRow {
  readonly key_id: string;
  readonly provider_id: string;
  readonly encrypted_key: unknown;
  readonly weight: number;
  readonly priority: number;
  readonly cache_scope: string;
  readonly status: string;
  readonly disabled_reason?: string | null | undefined;
  readonly updated_at: string;
}

export class SQLGatewayCredentialStore implements GatewayCredentialStore {
  private readonly sqlSource: SQLSource<GatewayCredentialSQL>;
  constructor(sql: GatewayCredentialSQL | SQLSource<GatewayCredentialSQL>) { this.sqlSource = asSQLSource(sql); }

  async loadActiveSessionProviderAuth(input: {
    readonly workspaceId: string;
    readonly sessionId: string;
    readonly providerId: string;
  }): Promise<SessionProviderAuthRow | undefined> {
    return await this.sqlSource.withSQL(async (sql) => {
      if (sql.begin === undefined) {
        return undefined;
      }
      const rows = await sql.begin(async (tx) => {
        await setWorkspaceRLS(tx, input.workspaceId);
        return await tx<readonly SessionProviderAuthSQLRow[]>`
          SELECT
            spa.provider_id,
            spa.vault_id,
            spa.credential_id,
            spa.access_mode,
            c.auth_type,
            c.provider_id AS credential_provider_id,
            c.access_mode AS credential_access_mode,
            c.encrypted_auth,
            c.archived_at,
            c.revoked_at,
            s.metadata_json AS session_metadata,
            s.model_efforts_json AS session_efforts
          FROM session_provider_auth spa
          LEFT JOIN credentials c
            ON c.workspace_id = spa.workspace_id
           AND c.vault_id = spa.vault_id
           AND c.id = spa.credential_id
          LEFT JOIN sessions s
            ON s.workspace_id = spa.workspace_id
           AND s.id = spa.session_id
          WHERE spa.workspace_id = ${input.workspaceId}
            AND spa.session_id = ${input.sessionId}
            AND spa.provider_id = ${input.providerId}
        `;
      });
      const row = rows[0];
      return row === undefined ? undefined : sessionProviderAuthRowFromSQL(row);
    });
  }

  async loadPlatformProviderKeyRows(): Promise<readonly EncryptedPlatformProviderKeyRow[]> {
    return await this.sqlSource.withSQL(async (sql) => {
      const rows = await sql<readonly PlatformProviderKeySQLRow[]>`
        SELECT
          key_id,
          provider_id,
          encrypted_key,
          weight,
          priority,
          cache_scope,
          status,
          disabled_reason,
          updated_at
        FROM platform_provider_keys
        ORDER BY provider_id, status, priority, key_id
      `;
      return rows.flatMap((row) => platformHostedProviderId(row.provider_id) === undefined ? [] : [platformProviderKeyRowFromSQL(row)]);
    });
  }
}

export async function setWorkspaceRLS(sql: GatewayCredentialSQL, workspaceId: string): Promise<void> {
  await sql`SELECT set_config('tetral.workspace_id', ${workspaceId}, true)`;
}

export class CachedPlatformCredentialPool implements PlatformCredentialPool {
  private readonly pool: PlatformKeyPool;
  private readonly now: () => number;
  private cachedUntilMs = 0;
  private refreshPromise: Promise<void> | undefined;

  constructor(
    private readonly options: {
      readonly store: Pick<GatewayCredentialStore, "loadPlatformProviderKeyRows">;
      readonly masterKeyHex: string;
      readonly poolOptions?: PlatformKeyPoolOptions | undefined;
      readonly cacheTtlMs?: number | undefined;
      readonly now?: () => number;
    },
  ) {
    this.now = options.now ?? Date.now;
    this.pool = new PlatformKeyPool([], options.poolOptions);
  }

  async select(providerId: PlatformHostedProviderId, options: PlatformKeySelectionOptions = {}): Promise<PlatformKeySelection> {
    await this.refreshIfStale();
    return this.pool.select(providerId, options);
  }

  async warm(): Promise<void> {
    await this.refreshIfStale();
  }

  recordFailure(keyId: string, classification: Parameters<PlatformKeyPool["recordFailure"]>[1]): void {
    this.pool.recordFailure(keyId, classification);
  }

  private async refreshIfStale(): Promise<void> {
    if (this.now() < this.cachedUntilMs) {
      return;
    }
    this.refreshPromise ??= this.refresh();
    try {
      await this.refreshPromise;
    } finally {
      this.refreshPromise = undefined;
    }
  }

  private async refresh(): Promise<void> {
    const rows = await this.options.store.loadPlatformProviderKeyRows();
    const keys = await decryptPlatformProviderKeyRows(rows, this.options.masterKeyHex);
    this.pool.replaceKeys(keys);
    this.cachedUntilMs = this.now() + (this.options.cacheTtlMs ?? PlatformKeyPoolConstants.poolReadCacheTtlMs);
  }
}

export class ProviderCredentialResolver {
  constructor(private readonly options: ProviderCredentialResolverOptions) {}

  async resolve(
    request: Pick<ProviderRequest, "workspaceId" | "sessionId" | "requestKind" | "model">,
    options: { readonly excludedPlatformKeyIds?: ReadonlySet<string> | undefined; readonly onlyForLimits?: boolean | undefined } = {},
  ): Promise<ProviderCredentialResolverResult> {
    const model = request.model;
    const entry = model === undefined ? undefined : lookupGatewayModel(model.providerId, model.modelId);
    if (entry === undefined) {
      return failClosed("provider_unavailable", "Provider model is not approved by the Gateway catalog.");
    }
    if (reviewerThreadRequest(request.requestKind)) {
      return await this.resolvePlatform(entry, options);
    }
    if (
      request.requestKind !== ProviderRequestKind.PROVIDER_REQUEST_KIND_AGENT_PROVIDER_REQUEST &&
      request.requestKind !== ProviderRequestKind.PROVIDER_REQUEST_KIND_COMPACTION_SUMMARY
    ) {
      return failClosed("provider_unavailable", "Provider request kind is not supported for credential resolution.");
    }

    const row = await this.options.store.loadActiveSessionProviderAuth({
      workspaceId: request.workspaceId,
      sessionId: request.sessionId,
      providerId: entry.providerId,
    });
    if (row === undefined) {
      return await this.resolvePlatform(entry, options);
    }
    const effortLeftToEndpoint = options.onlyForLimits !== true && model?.variant === "";
    return await this.resolveSession(row, entry, request.workspaceId, effortLeftToEndpoint);
  }

  recordPlatformFailure(keyId: string, classification: ProviderFailureClassification): void {
    this.options.platformPool.recordFailure?.(keyId, classification);
  }

  private async resolvePlatform(
    entry: GatewayModelCatalogEntry,
    options: { readonly excludedPlatformKeyIds?: ReadonlySet<string> | undefined },
  ): Promise<ProviderCredentialResolverResult> {
    if (!entry.platformHosted || !isPlatformHostedProviderId(entry.supplyProviderId)) {
      return failClosed("credential_required", "This provider requires an explicit session credential.");
    }
    const selection = await this.options.platformPool.select(entry.supplyProviderId, {
      excludeKeyIds: options.excludedPlatformKeyIds,
    });
    if (!selection.ok) {
      return { ok: false, error: selection.error };
    }
    const supplyMode = platformSupplyMode(entry.supplyProviderId);
    if (supplyMode === undefined) {
      return credentialUnavailable();
    }
    return {
      ok: true,
      credential: {
        source: "platform",
        authType: "provider_api_key",
        providerId: entry.supplyProviderId,
        supplyMode,
        platformKey: selection.key,
      },
    };
  }

  private async resolveSession(row: SessionProviderAuthRow, entry: GatewayModelCatalogEntry, workspaceId: string, effortLeftToEndpoint: boolean): Promise<ProviderCredentialResolverResult> {
    if (
      row.providerId !== entry.providerId ||
      row.credentialAuthType === undefined ||
      row.encryptedAuth === undefined ||
      row.archived ||
      row.revoked ||
      row.credentialProviderId !== entry.providerId ||
      row.credentialAccessMode !== row.accessMode
    ) {
      return credentialUnavailable();
    }
    let plaintext: Uint8Array;
    try {
      plaintext = await decryptAES256GCM(row.encryptedAuth, this.options.masterKeyHex);
    } catch (error) {
      return credentialUnavailable(error);
    }
    let auth: SessionCredentialAuth;
    try {
      auth = JSON.parse(new TextDecoder().decode(plaintext)) as SessionCredentialAuth;
    } catch {
      return credentialUnavailable("the decrypted credential is not JSON");
    }
    if (auth.type !== row.credentialAuthType || auth.provider_id !== entry.providerId || auth.access_mode !== row.accessMode) {
      return credentialUnavailable();
    }
    if (row.credentialAuthType === "provider_api_key") {
      return this.resolveSessionAPIKey(row, entry, auth, workspaceId, effortLeftToEndpoint);
    }
    return this.resolveSessionOAuth(row, entry, auth);
  }

  private resolveSessionAPIKey(row: SessionProviderAuthRow, entry: GatewayModelCatalogEntry, auth: SessionCredentialAuth, workspaceId: string, effortLeftToEndpoint: boolean): ProviderCredentialResolverResult {
    const binding = auth.endpoint_binding;
    const apiKey = binding === undefined ? auth.token : auth.endpoint_token;
    if (typeof apiKey !== "string" || apiKey.length === 0) {
      return credentialUnavailable();
    }
    const endpoint = binding === undefined ? undefined : endpointRoute(this.options.endpoints?.current ?? new Map(), binding, {
      providerId: entry.providerId,
      modelId: entry.modelId,
      workspaceId,
      sessionMetadata: row.sessionMetadata ?? {},
    });
    if (binding !== undefined && endpoint === undefined) {
      return credentialUnavailable("the endpoint the key is bound to does not admit this request");
    }
    if (effortLeftToEndpoint && !keepsEffort(row.effortRoutes ?? [], `${entry.providerId}/${entry.modelId}`, endpoint)) {
      return credentialUnavailable("the key now asks the model at another address or under another name than those that decide the Session's effort");
    }
    const standard = GatewayStandardRoutes[entry.providerId];
    const supplyMode = standard !== undefined && standard.baseURL === endpoint?.baseURL
      ? standard.supplyMode
      : apiKeySupplyMode(entry.supplyProviderId);
    if (supplyMode === undefined) {
      return credentialUnavailable();
    }
    return {
      ok: true,
      credential: {
        source: "session",
        authType: "provider_api_key",
        providerId: entry.supplyProviderId,
        supplyMode,
        vaultId: row.vaultId,
        credentialId: row.credentialId,
        accessMode: row.accessMode,
        apiKey,
        ...(endpoint === undefined ? {} : { endpoint }),
      },
    };
  }

  private resolveSessionOAuth(row: SessionProviderAuthRow, entry: GatewayModelCatalogEntry, auth: SessionCredentialAuth): ProviderCredentialResolverResult {
    if (
      entry.supplyProviderId !== "openai" ||
      row.accessMode !== "oauth" ||
      !nonEmptyString(auth.access_token) ||
      !nonEmptyString(auth.refresh_token) ||
      !nonEmptyString(auth.expires_at) ||
      !nonEmptyString(auth.account_id) ||
      parseCanonicalOpenAIOAuthExpiry(auth.expires_at) === undefined
    ) {
      return credentialUnavailable();
    }
    return {
      ok: true,
      credential: {
        source: "session",
        authType: "provider_oauth",
        providerId: "openai",
        supplyMode: "openai-chatgpt-oauth",
        vaultId: row.vaultId,
        credentialId: row.credentialId,
        accessMode: "oauth",
        accessToken: auth.access_token,
        refreshToken: auth.refresh_token,
        expiresAt: auth.expires_at,
        accountId: auth.account_id,
      },
    };
  }
}

function sessionProviderAuthRowFromSQL(row: SessionProviderAuthSQLRow): SessionProviderAuthRow {
  const providerId = gatewaySupplyProviderId(row.provider_id);
  if (providerId === undefined) {
    throw new Error("session provider auth row has unsupported provider_id");
  }
  const authType = row.auth_type === "provider_api_key" || row.auth_type === "provider_oauth" ? row.auth_type : undefined;
  return {
    providerId,
    vaultId: row.vault_id,
    credentialId: row.credential_id,
    accessMode: row.access_mode,
    credentialAuthType: authType,
    credentialProviderId: row.credential_provider_id ?? undefined,
    credentialAccessMode: row.credential_access_mode ?? undefined,
    encryptedAuth: row.encrypted_auth === undefined || row.encrypted_auth === null ? undefined : databaseBytes(row.encrypted_auth),
    archived: row.archived_at !== undefined && row.archived_at !== null && row.archived_at !== "",
    revoked: row.revoked_at !== undefined && row.revoked_at !== null && row.revoked_at !== "",
    sessionMetadata: sessionMetadata(row.session_metadata),
    effortRoutes: effortRoutes(row.session_efforts),
  };
}

function sessionMetadata(json: string | null | undefined): Readonly<Record<string, string>> | undefined {
  if (json === undefined || json === null) {
    return undefined;
  }
  const parsed: unknown = JSON.parse(json);
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed) || Object.values(parsed).some((value) => typeof value !== "string")) {
    throw new Error("session metadata is not an object of strings");
  }
  return parsed as Readonly<Record<string, string>>;
}

function effortRoutes(json: string | null | undefined): readonly EffortRoute[] {
  if (json === undefined || json === null) {
    return [];
  }
  const { main, listed = [] } = JSON.parse(json) as { readonly main: RecordedEffort; readonly listed?: readonly RecordedEffort[] };
  return [main, ...listed].flatMap(({ level, route }) => {
    if (route === undefined && nonEmptyString(level)) {
      return [];
    }
    if (!nonEmptyString(route?.model) || !nonEmptyString(route.base_url) || typeof route.upstream_model !== "string") {
      throw new Error("a recorded effort of the session holds neither a level nor an address");
    }
    return [{ model: route.model, baseURL: route.base_url, apiModelId: route.upstream_model }];
  });
}

function keepsEffort(routes: readonly EffortRoute[], model: string, endpoint: EndpointRoute | undefined): boolean {
  return routes.every((route) => route.model !== model || (route.baseURL === endpoint?.baseURL && route.apiModelId === endpoint.apiModelId));
}

function platformProviderKeyRowFromSQL(row: PlatformProviderKeySQLRow): EncryptedPlatformProviderKeyRow {
  const providerId = platformHostedProviderId(row.provider_id);
  if (providerId === undefined) {
    throw new Error("platform provider key row has unsupported provider_id");
  }
  if (row.status !== "active" && row.status !== "disabled") {
    throw new Error("platform provider key row has unsupported status");
  }
  return {
    keyId: row.key_id,
    providerId,
    encryptedKey: databaseBytes(row.encrypted_key),
    weight: row.weight,
    priority: row.priority,
    cacheScope: row.cache_scope,
    status: row.status,
    disabledReason: row.disabled_reason ?? undefined,
    updatedAt: row.updated_at,
  };
}

function databaseBytes(value: unknown): Uint8Array {
  if (value instanceof Uint8Array) {
    return value;
  }
  if (value instanceof ArrayBuffer) {
    return new Uint8Array(value);
  }
  if (ArrayBuffer.isView(value)) {
    return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  }
  throw new Error("database bytea value is not bytes");
}

function credentialUnavailable(cause?: unknown): ProviderCredentialResolverResult {
  const failed = failClosed("credential_unavailable", "The selected provider credential is not usable.");
  return cause === undefined ? failed : { ...failed, cause };
}

function failClosed(code: string, message: string): Extract<ProviderCredentialResolverResult, { readonly ok: false }> {
  return {
    ok: false,
    error: normalizeProviderError({
      code,
      message,
      retryable: false,
      fatal: true,
      statusCode: 403,
    }),
  };
}

function gatewaySupplyProviderId(value: string): GatewaySupplyProviderId | undefined {
  return value === "anthropic" || value === "openai" || value === "deepseek" || value === "moonshotai" || value === "zai" || value === "stepfun" || value === "minimax" ? value : undefined;
}

function platformHostedProviderId(value: string): PlatformHostedProviderId | undefined {
  return isPlatformHostedProviderId(value) ? value : undefined;
}

function isPlatformHostedProviderId(value: string): value is PlatformHostedProviderId {
  return value === "anthropic" || value === "openai" || value === "deepseek" || value === "stepfun" || value === "minimax";
}

function apiKeySupplyMode(providerId: GatewaySupplyProviderId): ResolvedSessionAPIKeyCredential["supplyMode"] | undefined {
  switch (providerId) {
    case "anthropic":
      return "anthropic-api-key";
    case "openai":
      return "openai-api-key";
    case "deepseek":
      return "deepseek-api-key";
    case "moonshotai":
      return "moonshotai-code-api-key";
    case "zai":
      return "zai-coding-api-key";
    case "stepfun":
      return "stepfun-api-key";
    case "minimax":
      return "minimax-api-key";
  }
}

function platformSupplyMode(providerId: PlatformHostedProviderId): ResolvedPlatformCredential["supplyMode"] | undefined {
  switch (providerId) {
    case "anthropic":
      return "anthropic-api-key";
    case "openai":
      return "openai-api-key";
    case "deepseek":
      return "deepseek-api-key";
    case "stepfun":
      return "stepfun-api-key";
    case "minimax":
      return "minimax-api-key";
  }
}

function nonEmptyString(value: string | undefined): value is string {
  return typeof value === "string" && value.length > 0;
}
