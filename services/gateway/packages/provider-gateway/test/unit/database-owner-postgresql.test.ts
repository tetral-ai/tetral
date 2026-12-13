import { expect, test } from "bun:test";
import { randomBytes } from "node:crypto";
import { openPostgresSQLOwner } from "@tetral/ts-dbconnect";

const databaseURL = process.env.TETRAL_TEST_DATABASE_URL;

test.skipIf(databaseURL === undefined)("a pool answered as read-only is replaced once and its connections ended, and one answered with an unsupported or unknown statement is kept", async () => {
  const role = `gateway_owner_${randomBytes(6).toString("hex")}`;
  const password = `pw_${randomBytes(6).toString("hex")}`;
  const admin = new Bun.SQL({ url: databaseURL!, max: 1 });
  const url = new URL(databaseURL!);
  url.username = role;
  url.password = password;
  const opened: string[] = [];
  let closed: (() => void) | undefined;
  await admin.unsafe(`CREATE ROLE ${role} LOGIN PASSWORD '${password}'`);
  const owner = await openPostgresSQLOwner({
    url: url.toString(),
    pool: { max: 1, idleTimeout: 30, maxLifetime: 1800, connectionTimeout: 30, statementTimeoutMs: 30_000 },
    verify: async (sql) => { await sql`SELECT 1`; },
    observe: (event) => {
      opened.push(event.kind);
      if (event.kind === "closed") closed?.();
    },
  });
  try {
    const backend = async () => await owner.withSQL(async (sql) => Number((await sql`SELECT pg_backend_pid() AS pid`)[0].pid));
    const first = await backend();
    const during = await owner.withSQL(async () => owner.stats());
    expect([during, owner.stats()]).toEqual([
      { generations: 1, operations: 1, maxConnections: 1 },
      { generations: 1, operations: 0, maxConnections: 1 },
    ]);

    await expect(owner.withSQL(async (sql) => await sql`SELECT 1 FROM another_database.public.nothing`)).rejects.toMatchObject({ errno: "0A000" });
    await expect(owner.withSQL(async (sql) => await sql`SELECT 1 FROM no_such_table`)).rejects.toMatchObject({ errno: "42P01" });
    expect([await backend(), opened]).toEqual([first, ["opened"]]);

    const replaced = new Promise<void>((resolve) => { closed = resolve; });
    await owner.withSQL(async (sql) => await sql`SET default_transaction_read_only = on`);
    await expect(owner.withSQL(async (sql) => await sql`CREATE TEMP TABLE refused (i int)`)).rejects.toMatchObject({ errno: "25006" });
    await replaced;
    expect(opened).toEqual(["opened", "opened", "activated", "closed"]);
    expect(owner.stats()).toEqual({ generations: 1, operations: 0, maxConnections: 1 });
    await owner.withSQL(async (sql) => await sql`CREATE TEMP TABLE written (i int) ON COMMIT DROP`);
    const second = await backend();
    expect(second).not.toBe(first);
    expect(Number((await admin`SELECT count(*) AS open FROM pg_stat_activity WHERE pid = ${first}`)[0].open)).toBe(0);

    await owner.withSQL(async (sql) => await sql`SET default_transaction_read_only = on`);
    await expect(owner.withSQL(async (sql) => await sql`CREATE TEMP TABLE refused (i int)`)).rejects.toMatchObject({ errno: "25006" });
    expect(opened.filter((kind) => kind === "opened")).toHaveLength(2);
  } finally {
    await owner.close();
    await admin.unsafe(`DROP ROLE ${role}`);
    await admin.close();
  }
});
