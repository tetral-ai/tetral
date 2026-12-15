import { SchemaVerificationError, verifyPostgreSQLReadiness } from "../src/verify.js";
import type { SchemaSQL } from "../src/verify.js";

const url = process.env.TETRAL_SCHEMA_VERIFY_URL;
if (url === undefined || url === "") {
	console.log("no database was named");
	process.exit(2);
}
const sql = new Bun.SQL({ url, max: 1 });
try {
	await verifyPostgreSQLReadiness(sql as unknown as SchemaSQL);
	console.log("ready");
} catch (error) {
	console.log(error instanceof SchemaVerificationError ? error.kind : `another failure: ${error instanceof Error ? error.message : "unknown"}`);
} finally {
	await sql.close();
}
