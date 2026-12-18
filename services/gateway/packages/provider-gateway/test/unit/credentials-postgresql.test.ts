import { expect, test } from "bun:test";
import { randomBytes } from "node:crypto";
import { setWorkspaceRLS, SQLGatewayCredentialStore } from "../../src/providers/credentials.js";
import type { GatewayCredentialSQL } from "../../src/providers/credentials.js";

const databaseURL = process.env.TETRAL_TEST_DATABASE_URL;

test.skipIf(databaseURL === undefined)("one connection reads a workspace's credential only for that workspace, and none with no workspace, after a commit and after a rollback", async () => {
  const suffix = randomBytes(6).toString("hex");
  const role = `gateway_rls_${suffix}`;
  const schema = `gateway_rls_${suffix}`;
  const password = `pw_${suffix}`;
  const admin = new Bun.SQL({ url: databaseURL!, max: 1 });
  let app: Bun.SQL | undefined;
  try {
    await admin.unsafe(`CREATE ROLE ${role} LOGIN PASSWORD '${password}'`);
    await admin.unsafe(`CREATE SCHEMA ${schema} AUTHORIZATION ${role}`);
    await admin.unsafe(`SET search_path TO ${schema}`);
    await admin.unsafe(`CREATE TABLE session_provider_auth (
      workspace_id text NOT NULL, session_id text NOT NULL, provider_id text NOT NULL,
      vault_id text NOT NULL, credential_id text NOT NULL, access_mode text NOT NULL,
      updated_at text NOT NULL
    )`);
    await admin.unsafe(`CREATE TABLE credentials (
      workspace_id text NOT NULL, vault_id text NOT NULL, id text NOT NULL,
      auth_type text, provider_id text, access_mode text, encrypted_auth bytea,
      archived_at text, revoked_at text
    )`);
    for (const table of ["session_provider_auth", "credentials"]) {
      await admin.unsafe(`ALTER TABLE ${table} OWNER TO ${role}`);
    }
    await admin`INSERT INTO session_provider_auth VALUES (
      'wksp_rls', 'sesn_rls', 'anthropic', 'vlt_rls', 'cred_rls', 'user_api_key', '2026-07-11T00:00:00Z'
    )`;
    await admin`INSERT INTO credentials VALUES (
      'wksp_rls', 'vlt_rls', 'cred_rls', 'provider_api_key', 'anthropic', 'user_api_key', ${new Uint8Array([1, 2, 3])}, NULL, NULL
    )`;
    for (const table of ["session_provider_auth", "credentials"]) {
      await admin.unsafe(`ALTER TABLE ${table} ENABLE ROW LEVEL SECURITY`);
      await admin.unsafe(`ALTER TABLE ${table} FORCE ROW LEVEL SECURITY`);
      await admin.unsafe(`CREATE POLICY workspace_scope ON ${table}
        USING (workspace_id = current_setting('tetral.workspace_id', true))`);
    }

    const appURL = new URL(databaseURL!);
    appURL.username = role;
    appURL.password = password;
    app = new Bun.SQL({ url: appURL.toString(), max: 1 });
    await app.unsafe(`SET search_path TO ${schema}`);
    const store = new SQLGatewayCredentialStore(app as unknown as GatewayCredentialSQL);

    await expect(store.loadActiveSessionProviderAuth({ workspaceId: "wksp_rls", sessionId: "sesn_rls", providerId: "anthropic" })).resolves.toMatchObject(
      { providerId: "anthropic", credentialId: "cred_rls", archived: false, revoked: false },
    );
    await expect(store.loadActiveSessionProviderAuth({ workspaceId: "wksp_other", sessionId: "sesn_rls", providerId: "anthropic" })).resolves.toBeUndefined();
    const seen = async (sql: Bun.SQL) => ({ ...(await sql`SELECT count(*)::int AS rows, COALESCE(current_setting('tetral.workspace_id', true), '') AS setting, pg_backend_pid() AS backend FROM credentials`)[0] }) as { rows: number; setting: string; backend: number };
    const afterCommit = await seen(app);
    expect([afterCommit.rows, afterCommit.setting]).toEqual([0, ""]);
    await expect(app.begin(async (tx) => {
      await setWorkspaceRLS(tx as unknown as GatewayCredentialSQL, "wksp_rls");
      const inside = await seen(tx as unknown as Bun.SQL);
      expect([inside.rows, inside.setting, inside.backend]).toEqual([1, "wksp_rls", afterCommit.backend]);
      throw new Error("rolled back");
    })).rejects.toThrow("rolled back");
    const afterRollback = await seen(app);
    expect([afterRollback.rows, afterRollback.setting, afterRollback.backend]).toEqual([0, "", afterCommit.backend]);
    await expect(app`INSERT INTO credentials (workspace_id, vault_id, id) VALUES ('wksp_rls', 'vlt_rls', 'cred_unscoped')`).rejects.toMatchObject({ errno: "42501" });
    await expect(store.loadActiveSessionProviderAuth({ workspaceId: "wksp_other", sessionId: "sesn_rls", providerId: "anthropic" })).resolves.toBeUndefined();
    await expect(store.loadActiveSessionProviderAuth({ workspaceId: "wksp_rls", sessionId: "sesn_rls", providerId: "anthropic" })).resolves.toMatchObject({ credentialId: "cred_rls" });
  } finally {
    if (app !== undefined) {
      await app.close();
    }
    await admin.unsafe("SET search_path TO public");
    await admin.unsafe(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    await admin.unsafe(`DROP ROLE IF EXISTS ${role}`);
    await admin.close();
  }
});

test.skipIf(databaseURL === undefined)("platform keys are read from both key tables, a later version's unknown provider is left aside, and an unknown provider of version one's table is refused", async () => {
  const schema = `gateway_keys_${randomBytes(6).toString("hex")}`;
  const sql = new Bun.SQL({ url: databaseURL!, max: 1 });
  try {
    await sql.unsafe(`CREATE SCHEMA ${schema}`);
    await sql.unsafe(`SET search_path TO ${schema}`);
    for (const table of ["platform_provider_keys", "platform_provider_keys_v2"]) {
      await sql.unsafe(`CREATE TABLE ${table} (
        key_id text PRIMARY KEY, provider_id text NOT NULL, encrypted_key bytea NOT NULL, weight int NOT NULL DEFAULT 1,
        priority int NOT NULL DEFAULT 0, cache_scope text NOT NULL, status text NOT NULL DEFAULT 'active',
        disabled_reason text, updated_at timestamptz NOT NULL DEFAULT now()
      )`);
    }
    const key = new Uint8Array([1, 2, 3]);
    await sql`INSERT INTO platform_provider_keys (key_id, provider_id, encrypted_key, cache_scope) VALUES ('pfk_anthropic', 'anthropic', ${key}, 'anthropic')`;
    await sql`INSERT INTO platform_provider_keys_v2 (key_id, provider_id, encrypted_key, cache_scope) VALUES ('pfk_stepfun', 'stepfun', ${key}, 'stepfun'), ('pfk_later', 'a-provider-of-a-later-version', ${key}, 'later')`;
    const store = new SQLGatewayCredentialStore(sql as unknown as GatewayCredentialSQL);

    const rows = await store.loadPlatformProviderKeyRows();
    expect(rows.map((row) => [row.keyId, row.providerId])).toEqual([["pfk_anthropic", "anthropic"], ["pfk_stepfun", "stepfun"]]);

    await sql`INSERT INTO platform_provider_keys (key_id, provider_id, encrypted_key, cache_scope) VALUES ('pfk_unknown', 'not-a-provider', ${key}, 'unknown')`;
    await expect(store.loadPlatformProviderKeyRows()).rejects.toThrow("platform provider key row has unsupported provider_id");
  } finally {
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    await sql.close();
  }
});
