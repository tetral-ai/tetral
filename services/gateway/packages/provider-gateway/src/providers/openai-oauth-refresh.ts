import { asSQLSource } from "@tetral/ts-dbconnect";
import type { SQLSource } from "@tetral/ts-dbconnect";
import type { FetchFunction } from "@ai-sdk/provider-utils";
import { readBoundedJSON } from "@tetral/gateway-protocol/src/bounded-body.js";
import { decryptAES256GCM, encryptAES256GCM } from "./crypto.js";
import { OpenAICodexOAuthClientId, OpenAICodexOAuthTokenEndpoint } from "./openai-oauth.js";
import type { ResolvedSessionOAuthCredential } from "./credentials.js";
import { setWorkspaceRLS } from "./credentials.js";
import type { GatewayCredentialSQL } from "./credentials.js";
import { normalizeOpenAIOAuthExpiry, parseCanonicalOpenAIOAuthExpiry } from "./openai-oauth-expiry.js";

export const OpenAIOAuthRefreshSkewMs = 60_000;
export const MAX_FOLLOWED_REDIRECTS = 0;
export const OPENAI_OAUTH_RESPONSE_MAX_BYTES = 64 * 1024;

export type OpenAIOAuthCredentialRefreshResult =
  | { readonly ok: true; readonly credential: ResolvedSessionOAuthCredential }
  | { readonly ok: false; readonly error: "credential_required"; readonly cause?: unknown };

export interface OpenAIOAuthCredentialRefreshWriter {
  readonly refreshOpenAIOAuthCredential: (input: {
    readonly workspaceId: string;
    readonly credential: ResolvedSessionOAuthCredential;
    readonly abortSignal: AbortSignal;
  }) => Promise<OpenAIOAuthCredentialRefreshResult>;
}

interface ProviderOAuthCredentialSQLRow {
  readonly id: string;
  readonly auth_type: string;
  readonly provider_id: string | null;
  readonly access_mode: string | null;
  readonly encrypted_auth: unknown;
  readonly archived_at: string | null;
  readonly revoked_at: string | null;
}

interface ProviderOAuthCredentialUpdatedRow {
  readonly id: string;
}

interface StoredProviderOAuthAuth {
  readonly type?: string | undefined;
  readonly provider_id?: string | undefined;
  readonly access_mode?: string | undefined;
  readonly access_token?: string | undefined;
  readonly refresh_token?: string | undefined;
  readonly expires_at?: string | undefined;
  readonly account_id?: string | undefined;
}

interface TokenEndpointResponse {
  readonly access_token?: unknown;
  readonly refresh_token?: unknown;
  readonly expires_in?: unknown;
  readonly expires_at?: unknown;
}

export interface SQLOpenAIOAuthCredentialRefreshWriterOptions {
  readonly sql: GatewayCredentialSQL | SQLSource<GatewayCredentialSQL>;
  readonly masterKeyHex: string;
  readonly fetch?: FetchFunction | undefined;
  readonly now?: () => number;
}

export class SQLOpenAIOAuthCredentialRefreshWriter implements OpenAIOAuthCredentialRefreshWriter {
  private readonly sqlSource: SQLSource<GatewayCredentialSQL>;
  private readonly fetchImpl: FetchFunction;
  private readonly now: () => number;

  constructor(private readonly options: SQLOpenAIOAuthCredentialRefreshWriterOptions) {
    this.sqlSource = asSQLSource(options.sql);
    this.fetchImpl = options.fetch ?? globalThis.fetch.bind(globalThis);
    this.now = options.now ?? Date.now;
  }

  async refreshOpenAIOAuthCredential(input: {
    readonly workspaceId: string;
    readonly credential: ResolvedSessionOAuthCredential;
    readonly abortSignal: AbortSignal;
  }): Promise<OpenAIOAuthCredentialRefreshResult> {
    return await this.sqlSource.withSQL(async (sql) => {
      if (input.credential.refreshToken === undefined || input.credential.refreshToken.length === 0 || sql.begin === undefined) {
        return { ok: false, error: "credential_required" };
      }
      try {
        const result: OpenAIOAuthCredentialRefreshResult | { readonly ok: false; readonly error: "cas_miss" } = await sql.begin(async (tx) => {
          await setWorkspaceRLS(tx, input.workspaceId);
          const row = await this.loadCredentialForUpdate(tx, input.workspaceId, input.credential);
          if (row === undefined || !providerOAuthRowUsable(row, input.credential)) {
            return { ok: false, error: "credential_required" };
          }
          const encryptedAuth = databaseBytes(row.encrypted_auth);
          const auth = await this.decryptAuth(encryptedAuth);
          if (!storedAuthMatchesCredential(auth, input.credential)) {
            return { ok: false, error: "credential_required" };
          }
          const current = credentialFromAuth(input.credential, auth);
          if (!openAIOAuthCredentialRefreshDue(current.expiresAt, this.now())) {
            return { ok: true, credential: current };
          }
          if (auth.refresh_token !== input.credential.refreshToken) {
            return { ok: false, error: "credential_required" };
          }
          const rotated = await this.refreshWithIssuer(current, input.abortSignal);
          if (rotated === undefined) {
            return { ok: false, error: "credential_required" };
          }
          const updated = await this.writeCredential(tx, input.workspaceId, current, rotated, encryptedAuth);
          if (!updated) {
            return { ok: false as const, error: "cas_miss" as const };
          }
          return { ok: true as const, credential: rotated };
        });
        if (!result.ok && result.error === "cas_miss") {
          return await this.readFreshCommittedCredential(sql, input.workspaceId, input.credential);
        }
        return result;
      } catch (error) {
        return { ok: false, error: "credential_required", cause: error };
      }
    });
  }

  private async readFreshCommittedCredential(
    sql: GatewayCredentialSQL,
    workspaceId: string,
    credential: ResolvedSessionOAuthCredential,
  ): Promise<OpenAIOAuthCredentialRefreshResult> {
    const read = async (sql: GatewayCredentialSQL): Promise<OpenAIOAuthCredentialRefreshResult> => {
      await setWorkspaceRLS(sql, workspaceId);
      const rows = await sql<readonly ProviderOAuthCredentialSQLRow[]>`
        SELECT id, auth_type, provider_id, access_mode, encrypted_auth, archived_at, revoked_at
          FROM credentials
         WHERE workspace_id = ${workspaceId}
           AND vault_id = ${credential.vaultId}
           AND id = ${credential.credentialId}
      `;
      const row = rows[0];
      if (row === undefined || !providerOAuthRowUsable(row, credential)) {
        return { ok: false, error: "credential_required" };
      }
      const auth = await this.decryptAuth(databaseBytes(row.encrypted_auth));
      if (!storedAuthMatchesCredential(auth, credential)) {
        return { ok: false, error: "credential_required" };
      }
      const fresh = credentialFromAuth(credential, auth);
      return openAIOAuthCredentialRefreshDue(fresh.expiresAt, this.now())
        ? { ok: false, error: "credential_required" }
        : { ok: true, credential: fresh };
    };
    if (sql.begin !== undefined) {
      return await sql.begin(read);
    }
    return await read(sql);
  }

  private async loadCredentialForUpdate(
    tx: GatewayCredentialSQL,
    workspaceId: string,
    credential: ResolvedSessionOAuthCredential,
  ): Promise<ProviderOAuthCredentialSQLRow | undefined> {
    const rows = await tx<readonly ProviderOAuthCredentialSQLRow[]>`
      SELECT id, auth_type, provider_id, access_mode, encrypted_auth, archived_at, revoked_at
        FROM credentials
       WHERE workspace_id = ${workspaceId}
         AND vault_id = ${credential.vaultId}
         AND id = ${credential.credentialId}
       FOR UPDATE
    `;
    return rows[0];
  }

  private async decryptAuth(encryptedAuth: Uint8Array): Promise<StoredProviderOAuthAuth> {
    const plaintext = await decryptAES256GCM(encryptedAuth, this.options.masterKeyHex);
    try {
      return JSON.parse(new TextDecoder().decode(plaintext)) as StoredProviderOAuthAuth;
    } catch {
      throw new Error("the decrypted credential is not JSON");
    }
  }

  private async refreshWithIssuer(
    credential: ResolvedSessionOAuthCredential,
    abortSignal: AbortSignal,
  ): Promise<ResolvedSessionOAuthCredential | undefined> {
    const refreshToken = credential.refreshToken;
    if (refreshToken === undefined || refreshToken.length === 0) {
      return undefined;
    }
    const body = new URLSearchParams({
      client_id: OpenAICodexOAuthClientId,
      grant_type: "refresh_token",
      refresh_token: refreshToken,
    });
    const response = await this.fetchImpl(OpenAICodexOAuthTokenEndpoint, {
      method: "POST",
      headers: { "content-type": "application/x-www-form-urlencoded" },
      body,
      signal: abortSignal,
      redirect: "manual",
    });
    if (response.status >= 300 && response.status <= 399) {
      try {
        await response.body?.cancel();
      } catch {
      }
      return undefined;
    }
    if (!response.ok) {
      try {await response.body?.cancel();} catch {  }
      return undefined;
    }
    let payload: TokenEndpointResponse;
    try {
      payload = await readBoundedJSON(response, OPENAI_OAUTH_RESPONSE_MAX_BYTES) as TokenEndpointResponse;
    } catch {
      return undefined;
    }
    if (typeof payload !== "object" || payload === null || typeof payload.access_token !== "string" || payload.access_token.length === 0 || typeof payload.refresh_token !== "string" || payload.refresh_token.length === 0) {
      return undefined;
    }
    const expiresAt = tokenExpiresAt(payload, this.now());
    if (expiresAt === undefined) {
      return undefined;
    }
    return {
      ...credential,
      accessToken: payload.access_token,
      refreshToken: payload.refresh_token,
      expiresAt,
    };
  }

  private async writeCredential(
    tx: GatewayCredentialSQL,
    workspaceId: string,
    previous: ResolvedSessionOAuthCredential,
    rotated: ResolvedSessionOAuthCredential,
    previousEncryptedAuth: Uint8Array,
  ): Promise<boolean> {
    const auth = storedAuthFromCredential(rotated);
    const encryptedAuth = await encryptAES256GCM(new TextEncoder().encode(JSON.stringify(auth)), this.options.masterKeyHex);
    const publicAuth = publicAuthFromStoredAuth(auth);
    const rows = await tx<readonly ProviderOAuthCredentialUpdatedRow[]>`
      UPDATE credentials
         SET encrypted_auth = ${encryptedAuth},
             auth_public_json = ${JSON.stringify(publicAuth)},
             provider_id = ${rotated.providerId},
             access_mode = ${rotated.accessMode},
             expires_at = ${rotated.expiresAt},
             updated_at = ${new Date(this.now()).toISOString()}
       WHERE workspace_id = ${workspaceId}
         AND vault_id = ${rotated.vaultId}
         AND id = ${rotated.credentialId}
         AND auth_type = 'provider_oauth'
         AND provider_id = ${previous.providerId}
         AND access_mode = ${previous.accessMode}
         AND encrypted_auth = ${previousEncryptedAuth}
       RETURNING id
    `;
    return rows.length === 1;
  }
}

export function openAIOAuthCredentialRefreshDue(expiresAt: string | undefined, nowMs: number = Date.now()): boolean {
  if (expiresAt === undefined || expiresAt.length === 0) {
    return false;
  }
  const expiresMs = parseCanonicalOpenAIOAuthExpiry(expiresAt);
  return expiresMs !== undefined && expiresMs <= nowMs + OpenAIOAuthRefreshSkewMs;
}

function providerOAuthRowUsable(row: ProviderOAuthCredentialSQLRow, credential: ResolvedSessionOAuthCredential): boolean {
  return row.auth_type === "provider_oauth" &&
    row.provider_id === credential.providerId &&
    row.access_mode === credential.accessMode &&
    !nonEmptyString(row.archived_at) &&
    !nonEmptyString(row.revoked_at);
}

function storedAuthMatchesCredential(auth: StoredProviderOAuthAuth, credential: ResolvedSessionOAuthCredential): boolean {
  return auth.type === "provider_oauth" &&
    auth.provider_id === credential.providerId &&
    auth.access_mode === credential.accessMode &&
    nonEmptyString(auth.access_token) &&
    nonEmptyString(auth.refresh_token) &&
    nonEmptyString(auth.expires_at) &&
    nonEmptyString(auth.account_id) &&
    parseCanonicalOpenAIOAuthExpiry(auth.expires_at) !== undefined;
}

function credentialFromAuth(base: ResolvedSessionOAuthCredential, auth: StoredProviderOAuthAuth): ResolvedSessionOAuthCredential {
  return {
    ...base,
    accessToken: auth.access_token ?? base.accessToken,
    refreshToken: auth.refresh_token ?? base.refreshToken,
    expiresAt: auth.expires_at ?? base.expiresAt,
    accountId: auth.account_id ?? base.accountId,
  };
}

function storedAuthFromCredential(credential: ResolvedSessionOAuthCredential): StoredProviderOAuthAuth {
  return {
    type: "provider_oauth",
    provider_id: credential.providerId,
    access_mode: credential.accessMode,
    access_token: credential.accessToken,
    refresh_token: credential.refreshToken,
    expires_at: credential.expiresAt,
    account_id: credential.accountId,
  };
}

function publicAuthFromStoredAuth(auth: StoredProviderOAuthAuth): StoredProviderOAuthAuth {
  return {
    type: auth.type,
    provider_id: auth.provider_id,
    access_mode: auth.access_mode,
    expires_at: auth.expires_at,
    account_id: auth.account_id,
  };
}

function tokenExpiresAt(payload: TokenEndpointResponse, nowMs: number): string | undefined {
  if (typeof payload.expires_at === "string") {
    return normalizeOpenAIOAuthExpiry(payload.expires_at);
  }
  if (typeof payload.expires_in !== "number" || !Number.isFinite(payload.expires_in) || payload.expires_in <= 0) {
    return undefined;
  }
  return new Date(nowMs + Math.floor(payload.expires_in * 1000)).toISOString();
}

function databaseBytes(value: unknown): Uint8Array {
  if (value instanceof Uint8Array) {
    return value;
  }
  if (value instanceof ArrayBuffer) {
    return new Uint8Array(value);
  }
  if (ArrayBuffer.isView(value)) {
    return new Uint8Array(value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength));
  }
  throw new Error("database bytea value is not bytes");
}

function nonEmptyString(value: string | null | undefined): value is string {
  return typeof value === "string" && value.length > 0;
}
