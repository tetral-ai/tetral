import { expect, test } from "bun:test";
import { randomBytes } from "node:crypto";
import { runPlatformKeyCLI } from "../../../../scripts/platform-key.js";

const databaseURL = process.env.TETRAL_TEST_DATABASE_URL;
const MasterKeyHex = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

test.skipIf(databaseURL === undefined)("the operator's key of a provider that version one does not name is stored in the later table, a key ID is never in both, and a status change finds a key in either", async () => {
  const schema = `platform_key_cli_${randomBytes(6).toString("hex")}`;
  const admin = new Bun.SQL({ url: databaseURL!, max: 1 });
  const opened: Bun.SQL[] = [];
  const run = async (argv: readonly string[], secret = "") => {
    const stderr: string[] = [];
    const code = await runPlatformKeyCLI({
      argv,
      env: { TETRAL_DATABASE_URL: databaseURL, ENGINE_VAULT_KEY: MasterKeyHex },
      stdin: (async function* () { yield new TextEncoder().encode(secret); })(),
      stdout: { write: () => undefined },
      stderr: { write: (chunk: Uint8Array) => stderr.push(new TextDecoder().decode(chunk)) },
      sqlFactory: () => {
        const sql = new Bun.SQL({ url: databaseURL!, max: 1, connection: { search_path: schema } });
        opened.push(sql);
        return sql;
      },
    });
    return { code, stderr: stderr.join("") };
  };
  const stored = async () => await admin.unsafe(`
    SELECT 'v1' AS table_name, key_id, provider_id, status FROM ${schema}.platform_provider_keys
    UNION ALL SELECT 'v2', key_id, provider_id, status FROM ${schema}.platform_provider_keys_v2
    ORDER BY key_id`) as { table_name: string; key_id: string; provider_id: string; status: string }[];
  try {
    await admin.unsafe(`CREATE SCHEMA ${schema}`);
    for (const table of ["platform_provider_keys", "platform_provider_keys_v2"]) {
      await admin.unsafe(`CREATE TABLE ${schema}.${table} (
        key_id text PRIMARY KEY, provider_id text NOT NULL, encrypted_key bytea NOT NULL, weight int NOT NULL DEFAULT 1,
        priority int NOT NULL DEFAULT 0, cache_scope text NOT NULL, status text NOT NULL DEFAULT 'active',
        disabled_reason text, updated_at timestamptz NOT NULL
      )`);
    }

    expect(await run(["insert", "--provider", "anthropic", "--key-id", "pfk_first", "--cache-scope", "anthropic"], "sk-first")).toEqual({ code: 0, stderr: "" });
    expect(await run(["insert", "--provider", "stepfun", "--key-id", "pfk_step", "--cache-scope", "stepfun"], "sk-step")).toEqual({ code: 0, stderr: "" });
    expect((await stored()).map((row) => [row.table_name, row.key_id, row.provider_id])).toEqual([["v1", "pfk_first", "anthropic"], ["v2", "pfk_step", "stepfun"]]);

    const crossed = await run(["insert", "--provider", "stepfun", "--key-id", "pfk_first", "--cache-scope", "stepfun"], "sk-crossed");
    expect(crossed.code).toBe(1);
    expect(crossed.stderr).toContain("platform key pfk_first is stored for a provider of the other key table");
    expect((await run(["insert", "--provider", "openai", "--key-id", "pfk_step", "--cache-scope", "openai"], "sk-crossed")).code).toBe(1);
    expect((await stored()).map((row) => [row.table_name, row.key_id, row.provider_id])).toEqual([["v1", "pfk_first", "anthropic"], ["v2", "pfk_step", "stepfun"]]);

    expect((await run(["disable", "--key-id", "pfk_step"])).code).toBe(0);
    expect((await run(["disable", "--key-id", "pfk_first"])).code).toBe(0);
    expect((await stored()).map((row) => row.status)).toEqual(["disabled", "disabled"]);
    expect((await run(["enable", "--key-id", "pfk_step"])).code).toBe(0);
    expect((await stored()).map((row) => [row.key_id, row.status])).toEqual([["pfk_first", "disabled"], ["pfk_step", "active"]]);
    expect((await run(["enable", "--key-id", "pfk_missing"])).stderr).toContain("platform key row not found: pfk_missing");
  } finally {
    for (const sql of opened) await sql.close().catch(() => undefined);
    await admin.unsafe(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    await admin.close();
  }
});
