import { SQLGatewayCredentialStore } from "../../src/providers/credentials.js";
import type { GatewayCredentialSQL } from "../../src/providers/credentials.js";
import { answer, gateway, modelRequest, scriptedFetch } from "../unit/credential-selection-harness.js";
import type { OutgoingRequest, Provider } from "../unit/credential-selection-harness.js";

interface SelectionRequest {
  readonly workspaceId: string;
  readonly sessionId: string;
  readonly providerId: Provider;
}

const sql = new Bun.SQL({ url: process.env.TETRAL_TEST_DATABASE_URL!, max: 2 });
try {
  const outgoing: OutgoingRequest[] = [];
  const service = gateway(new SQLGatewayCredentialStore(sql as unknown as GatewayCredentialSQL), scriptedFetch(outgoing, () => "stream"), process.env.TETRAL_TEST_VAULT_KEY!);
  const results: { keys: string[]; finished: boolean; error: string }[] = [];
  for (const request of JSON.parse(process.env.TETRAL_TEST_SELECTION_REQUESTS!) as SelectionRequest[]) {
    const before = outgoing.length;
    const result = await answer(service, modelRequest(request.sessionId, request.providerId, false, request.workspaceId));
    results.push({ keys: outgoing.slice(before).map((sent) => sent.key), finished: result.finished, error: result.error?.error?.code ?? "" });
  }
  console.log(JSON.stringify(results));
} finally {
  await sql.close();
}
