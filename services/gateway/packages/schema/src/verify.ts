import postgresqlContractJSON from "../../../../../database/postgresql.json";

export const PostgreSQLSchemaVersionOneChecksum =
	"adaef29ce3eb6260895dde33ee164084db0c4be76cf9f0046e169c313bfa7792";

export const PostgreSQLSchemaVersionTwoChecksum =
	"10c81a7fe4109962620b9d8a350035afa47e9c075b63ae3d54b6afa10c28899a";

export const PostgreSQLSchemaVersionThreeChecksum =
	"ae7154c6cdb6ccf1375f102150fa589ba77fed5f2a7c561be187cfc69d6e6070";

const PostgreSQLSchemaRegistry = [
	PostgreSQLSchemaVersionOneChecksum,
	PostgreSQLSchemaVersionTwoChecksum,
	PostgreSQLSchemaVersionThreeChecksum,
] as const;

const LaterVersionsAccepted = 1;

export type SchemaVerificationErrorKind =
	| "schema_missing"
	| "schema_behind"
	| "schema_ahead"
	| "schema_history_malformed"
	| "schema_history_gap"
	| "schema_history_duplicate"
	| "schema_checksum_drift"
	| "schema_rls_drift"
	| "schema_constraint_drift"
	| "schema_column_drift"
	| "runtime_role_invalid";

export type SchemaSQL = <T = unknown>(
	strings: TemplateStringsArray,
	...values: unknown[]
) => PromiseLike<T>;

export class SchemaVerificationError extends Error {
	readonly kind: SchemaVerificationErrorKind;

	constructor(kind: SchemaVerificationErrorKind) {
		super(publicMessage(kind));
		this.name = "SchemaVerificationError";
		this.kind = kind;
	}
}

interface RegistryPresenceRow {
	readonly exists: boolean;
}

interface AppliedMigrationRow {
	readonly version: number | bigint | string;
	readonly checksum: string;
}

interface RuntimeRoleRow {
	readonly is_superuser: boolean;
	readonly bypasses_rls: boolean;
}

interface CatalogTableRow {
	readonly table_name: string;
	readonly has_workspace_id: boolean;
	readonly rls_enabled: boolean;
	readonly rls_forced: boolean;
}

interface CatalogPolicyRow {
	readonly table_name: string;
	readonly policy_name: string;
	readonly permissive: boolean;
	readonly public_only: boolean;
	readonly command: string;
	readonly using_expression: string;
	readonly check_expression: string;
}

interface CatalogConstraintRow {
	readonly table_name: string;
	readonly constraint_name: string;
	readonly validated: boolean;
	readonly definition: string;
}

interface CatalogColumnRow {
	readonly table_name: string;
	readonly column_name: string;
	readonly column_type: string;
	readonly not_null: boolean;
	readonly default_expression: string;
	readonly identity_kind: string;
	readonly generated_kind: string;
}

interface ContractColumn {
	readonly table: string;
	readonly name: string;
	readonly type: string;
	readonly not_null: boolean;
	readonly default?: string;
	readonly identity?: string;
	readonly generated?: string;
}

interface PostgreSQLContract {
	readonly version: number;
	readonly workspace_tables: readonly string[];
	readonly append_only_workspace_tables: readonly string[];
	readonly global_tables: readonly string[];
	readonly special_policies: readonly {
		readonly table: string;
		readonly name: string;
		readonly command: string;
		readonly using: string;
		readonly check: string;
	}[];
	readonly columns: readonly ContractColumn[];
	readonly constraints: readonly {
		readonly table: string;
		readonly name: string;
		readonly definition: string;
	}[];
}

const postgresqlContract = postgresqlContractJSON as PostgreSQLContract;

export async function verifyPostgreSQLReadiness(sql: SchemaSQL): Promise<void> {
	await verifyRuntimeRole(sql);
	const later = await verifyPostgreSQLSchema(sql);
	await verifyPostgreSQLRLS(sql, later);
	await verifyPostgreSQLColumns(sql, later);
	await verifyPostgreSQLConstraints(sql, later);
}

function verificationFailure(error: unknown, kind: SchemaVerificationErrorKind): Error {
	const failure = typeof error === "object" && error !== null ? (error as { code?: unknown; errno?: unknown }) : {};
	const sqlstate = typeof failure.errno === "string" && /^[0-9A-Z]{5}$/.test(failure.errno) ? failure.errno : "";
	if (failure.code === "ERR_POSTGRES_SERVER_ERROR" && sqlstate.startsWith("42")) return new SchemaVerificationError(kind);
	const code = sqlstate !== "" ? `SQLSTATE ${sqlstate}` : typeof failure.code === "string" && /^[A-Z][A-Z0-9_]{0,63}$/.test(failure.code) ? failure.code : "";
	return new Error(`postgresql database could not be reached${code === "" ? "" : ` (${code})`}`);
}

async function verifyRuntimeRole(sql: SchemaSQL): Promise<void> {
	let rows: readonly RuntimeRoleRow[];
	try {
		rows = await sql<readonly RuntimeRoleRow[]>`
      SELECT rolsuper AS is_superuser, rolbypassrls AS bypasses_rls
        FROM pg_roles WHERE rolname = current_user
    `;
	} catch (error) {
		throw verificationFailure(error, "runtime_role_invalid");
	}
	const row = rows[0];
	if (rows.length !== 1 || row === undefined || row.is_superuser || row.bypasses_rls) {
		throw new SchemaVerificationError("runtime_role_invalid");
	}
}

function knownTables(): ReadonlySet<string> {
	return new Set([
		...postgresqlContract.workspace_tables,
		...postgresqlContract.append_only_workspace_tables,
		...postgresqlContract.global_tables,
	]);
}

function columnShape(column: ContractColumn): string {
	return JSON.stringify([column.type, column.not_null, column.default ?? "", column.identity ?? "", column.generated ?? ""]);
}

async function verifyPostgreSQLColumns(sql: SchemaSQL, later: boolean): Promise<void> {
	let rows: readonly CatalogColumnRow[];
	try {
		rows = await sql<readonly CatalogColumnRow[]>`
      SELECT c.relname AS table_name,
             a.attname AS column_name,
             format_type(a.atttypid, a.atttypmod) AS column_type,
             a.attnotnull AS not_null,
             COALESCE(pg_get_expr(d.adbin, d.adrelid), '') AS default_expression,
             a.attidentity::text AS identity_kind,
             a.attgenerated::text AS generated_kind
        FROM pg_attribute a
        JOIN pg_class c ON c.oid = a.attrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
       WHERE n.nspname = current_schema() AND c.relkind = 'r' AND a.attnum > 0 AND NOT a.attisdropped
       ORDER BY c.relname, a.attname
    `;
	} catch (error) {
		throw verificationFailure(error, "schema_column_drift");
	}
	const required = new Map<string, string>();
	for (const column of postgresqlContract.columns) {
		required.set(`${column.table}\0${column.name}`, columnShape(column));
	}
	const known = knownTables();
	let found = 0;
	for (const row of rows) {
		if (!known.has(row.table_name)) continue;
		const actual: ContractColumn = {
			table: row.table_name,
			name: row.column_name,
			type: row.column_type,
			not_null: row.not_null,
			default: row.default_expression,
			identity: row.identity_kind,
			generated: row.generated_kind,
		};
		const want = required.get(`${row.table_name}\0${row.column_name}`);
		if (want !== undefined && want === columnShape(actual)) {
			found++;
		} else if (want !== undefined || !later || !filledByTheDatabase(actual)) {
			throw new SchemaVerificationError("schema_column_drift");
		}
	}
	if (found !== required.size) {
		throw new SchemaVerificationError("schema_column_drift");
	}
}

function filledByTheDatabase(column: ContractColumn): boolean {
	return !column.not_null || (column.default ?? "") !== "" || (column.identity ?? "") !== "" || (column.generated ?? "") !== "";
}

async function verifyPostgreSQLConstraints(sql: SchemaSQL, later: boolean): Promise<void> {
	let rows: readonly CatalogConstraintRow[];
	try {
		rows = await sql<readonly CatalogConstraintRow[]>`
      SELECT c.relname AS table_name,
             k.conname AS constraint_name,
             k.convalidated AS validated,
             pg_get_constraintdef(k.oid) AS definition
        FROM pg_constraint k
        JOIN pg_class c ON c.oid = k.conrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
       WHERE n.nspname = current_schema() AND c.relkind = 'r' AND k.contype IN ('p', 'u', 'f', 'c', 'x')
       ORDER BY c.relname, k.conname
    `;
	} catch (error) {
		throw verificationFailure(error, "schema_constraint_drift");
	}
	const required = new Map<string, string>();
	for (const constraint of postgresqlContract.constraints) {
		required.set(`${constraint.table}\0${constraint.name}`, normalizeExpression(constraint.definition));
	}
	const known = knownTables();
	let found = 0;
	for (const row of rows) {
		const want = required.get(`${row.table_name}\0${row.constraint_name}`);
		if (want !== undefined && row.validated && normalizeExpression(row.definition) === want) {
			found++;
		} else if (want !== undefined || (!later && known.has(row.table_name))) {
			throw new SchemaVerificationError("schema_constraint_drift");
		}
	}
	if (found !== required.size) {
		throw new SchemaVerificationError("schema_constraint_drift");
	}
}

async function verifyPostgreSQLRLS(sql: SchemaSQL, later: boolean): Promise<void> {
	let tables: readonly CatalogTableRow[];
	let policies: readonly CatalogPolicyRow[];
	try {
		tables = await sql<readonly CatalogTableRow[]>`
      SELECT c.relname AS table_name,
             EXISTS (
               SELECT 1 FROM pg_attribute a
                WHERE a.attrelid = c.oid AND a.attname = 'workspace_id' AND NOT a.attisdropped
             ) AS has_workspace_id,
             c.relrowsecurity AS rls_enabled,
             c.relforcerowsecurity AS rls_forced
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
       WHERE n.nspname = current_schema() AND c.relkind = 'r'
       ORDER BY c.relname
    `;
		policies = await sql<readonly CatalogPolicyRow[]>`
      SELECT c.relname AS table_name,
             p.polname AS policy_name,
             p.polpermissive AS permissive,
             p.polroles = ARRAY[0::oid] AS public_only,
             CASE p.polcmd WHEN '*' THEN 'ALL' WHEN 'r' THEN 'SELECT' WHEN 'a' THEN 'INSERT' WHEN 'w' THEN 'UPDATE' WHEN 'd' THEN 'DELETE' ELSE '?' END AS command,
             COALESCE(pg_get_expr(p.polqual, p.polrelid), '') AS using_expression,
             COALESCE(pg_get_expr(p.polwithcheck, p.polrelid), '') AS check_expression
        FROM pg_policy p
        JOIN pg_class c ON c.oid = p.polrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
       WHERE n.nspname = current_schema()
       ORDER BY c.relname, p.polname
    `;
	} catch (error) {
		throw verificationFailure(error, "schema_rls_drift");
	}
	if (!catalogTablesMatch(tables, later) || !catalogPoliciesMatch(policies, later)) {
		throw new SchemaVerificationError("schema_rls_drift");
	}
}

function catalogTablesMatch(rows: readonly CatalogTableRow[], later: boolean): boolean {
	const known = knownTables();
	const expectedWorkspace = new Set([
		...postgresqlContract.workspace_tables,
		...postgresqlContract.append_only_workspace_tables,
	]);
	const expectedGlobal = new Set(postgresqlContract.global_tables);
	const actualWorkspace = new Set<string>();
	const actualGlobal = new Set<string>();
	for (const row of rows) {
		if (row.has_workspace_id && (!row.rls_enabled || !row.rls_forced)) return false;
		if (later && !known.has(row.table_name)) continue;
		if (row.has_workspace_id) actualWorkspace.add(row.table_name);
		else actualGlobal.add(row.table_name);
	}
	return equalSets(actualWorkspace, expectedWorkspace) && equalSets(actualGlobal, expectedGlobal);
}

function catalogPoliciesMatch(all: readonly CatalogPolicyRow[], later: boolean): boolean {
	const expected = expectedPolicies();
	const known = knownTables();
	const rows = all.filter((row) => !later || known.has(row.table_name));
	if (rows.length !== expected.size) return false;
	for (const row of rows) {
		const policy = expected.get(`${row.table_name}\0${row.policy_name}`);
		if (
			policy === undefined ||
			!row.permissive ||
			!row.public_only ||
			row.command !== policy.command ||
			normalizeExpression(row.using_expression) !== normalizeExpression(policy.using) ||
			normalizeExpression(row.check_expression) !== normalizeExpression(policy.check)
		) return false;
	}
	return true;
}

function expectedPolicies(): Map<string, { command: string; using: string; check: string }> {
	const result = new Map<string, { command: string; using: string; check: string }>();
	const workspace = "(workspace_id = current_setting('tetral.workspace_id'::text, true))";
	for (const table of postgresqlContract.workspace_tables) {
		result.set(`${table}\0workspace_isolation`, { command: "ALL", using: workspace, check: workspace });
	}
	for (const appendOnly of postgresqlContract.append_only_workspace_tables) {
		result.set(`${appendOnly}\0workspace_select`, { command: "SELECT", using: workspace, check: "" });
		result.set(`${appendOnly}\0workspace_insert`, { command: "INSERT", using: "", check: workspace });
	}
	for (const policy of postgresqlContract.special_policies) {
		result.set(`${policy.table}\0${policy.name}`, policy);
	}
	return result;
}

function equalSets(left: ReadonlySet<string>, right: ReadonlySet<string>): boolean {
	if (left.size !== right.size) return false;
	for (const value of left) if (!right.has(value)) return false;
	return true;
}

function normalizeExpression(value: string): string {
	return value.replaceAll(/\s+/g, "");
}

export async function verifyPostgreSQLSchema(sql: SchemaSQL): Promise<boolean> {
	let presence: readonly RegistryPresenceRow[];
	let history: readonly AppliedMigrationRow[];
	try {
		presence = await sql<readonly RegistryPresenceRow[]>`
      SELECT to_regclass('tetral_schema_migrations') IS NOT NULL AS exists
    `;
		if (presence.length !== 1 || typeof presence[0]?.exists !== "boolean") {
			throw new SchemaVerificationError("schema_history_malformed");
		}
		if (!presence[0].exists) {
			throw new SchemaVerificationError("schema_missing");
		}
		history = await sql<readonly AppliedMigrationRow[]>`
      SELECT version, checksum FROM tetral_schema_migrations ORDER BY version
    `;
		if (!Array.isArray(history)) {
			throw new SchemaVerificationError("schema_history_malformed");
		}
	} catch (error) {
		if (error instanceof SchemaVerificationError) throw error;
		throw verificationFailure(error, "schema_history_malformed");
	}

	const seen = new Set<number>();
	for (const [index, row] of history.entries()) {
		if (row === null || typeof row !== "object") {
			throw new SchemaVerificationError("schema_history_malformed");
		}
		const version = Number(row.version);
		if (
			!Number.isSafeInteger(version) ||
			version <= 0 ||
			typeof row.checksum !== "string"
		) {
			throw new SchemaVerificationError("schema_history_malformed");
		}
		if (seen.has(version)) {
			throw new SchemaVerificationError("schema_history_duplicate");
		}
		seen.add(version);
		if (version !== index + 1) {
			throw new SchemaVerificationError("schema_history_gap");
		}
		if (index >= PostgreSQLSchemaRegistry.length + LaterVersionsAccepted) {
			throw new SchemaVerificationError("schema_ahead");
		}
		if (index < PostgreSQLSchemaRegistry.length && row.checksum !== PostgreSQLSchemaRegistry[index]) {
			throw new SchemaVerificationError("schema_checksum_drift");
		}
	}
	if (history.length < PostgreSQLSchemaRegistry.length) {
		throw new SchemaVerificationError("schema_behind");
	}
	return history.length > PostgreSQLSchemaRegistry.length;
}

function publicMessage(kind: SchemaVerificationErrorKind): string {
	switch (kind) {
		case "schema_missing":
			return "postgresql schema registry is missing";
		case "schema_behind":
			return "postgresql schema is behind this binary";
		case "schema_ahead":
			return "postgresql schema is ahead of this binary";
		case "schema_checksum_drift":
			return "postgresql schema checksum does not match this binary";
		case "schema_rls_drift":
			return "postgresql workspace isolation contract does not match this binary";
		case "schema_constraint_drift":
			return "postgresql schema constraints do not match this binary";
		case "schema_column_drift":
			return "postgresql schema columns do not match this binary";
		case "runtime_role_invalid":
			return "postgresql runtime role is not permitted";
		default:
			return "postgresql schema history is malformed";
	}
}
