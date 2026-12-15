import { expect, test } from "bun:test";
import { Metadata, status } from "@grpc/grpc-js";
import { fixedSQLSource } from "@tetral/ts-dbconnect";
import { createMcpConnectorApp } from "../../src/app.js";
import { McpAgentControllerPolicyDefaults, McpClientPolicyDefaults } from "../../src/config.js";
import type { McpCredentialSQL } from "../../src/credential.js";
import { createJsonLogger } from "../../src/logger.js";
import type { McpClient } from "../../src/service.js";
import { testRoleKeys } from "../../../protocol/test/unit/role-keys.js";

const listing = { workspaceId: "wksp_admit", sessionId: "sesn_admit", mcpServerName: "github", agentName: "", refresh: false };

function app(client: McpClient) {
  const logger = createJsonLogger({ write: () => undefined });
  return createMcpConnectorApp({
    config: {
      grpcBindAddress: "127.0.0.1:0",
      agentControllerPolicies: McpAgentControllerPolicyDefaults,
      clientPolicies: McpClientPolicyDefaults,
      roleToken: "tetral-role.test",
      rolePublicKey: testRoleKeys.publicKey,
      runtimeBindingTokenHMACKey: "0123456789abcdef0123456789abcdef",
      vaultKeyHex: "00".repeat(32),
      agentControllerGrpcAddress: "127.0.0.1:1",
    },
    logger,
    sql: fixedSQLSource({} as unknown as McpCredentialSQL),
    ready: () => true,
    client,
  });
}

function caller(role: string | undefined, runtimeId: string | undefined): Metadata {
  const metadata = new Metadata();
  if (role !== undefined) metadata.set("authorization", `bearer ${testRoleKeys.token(role)}`);
  if (runtimeId !== undefined) metadata.set("tetral-runtime-id", runtimeId);
  return metadata;
}

test("admits ListMcpTools for the Runtime role with one runtime id and refuses every other caller", async () => {
  const listed: unknown[] = [];
  const client: McpClient = {
    async listTools(input) { listed.push(input); return { serverTitle: "GitHub", tools: [] }; },
    async callTool() { throw new Error("a listing must not call a tool"); },
  };
  const connector = app(client);

  await expect(connector.service.listMcpTools(listing, caller("runtime", "rt_admit"))).resolves.toEqual({ tools: [], omittedTools: [], serverTitle: "GitHub" });
  await expect(connector.service.listMcpTools(listing, caller("agent-controller", "rt_admit"))).rejects.toMatchObject({ code: status.PERMISSION_DENIED });
  await expect(connector.service.listMcpTools(listing, caller("runtime", undefined))).rejects.toMatchObject({ code: status.UNAUTHENTICATED });
  await expect(connector.service.listMcpTools(listing, caller(undefined, "rt_admit"))).rejects.toMatchObject({ code: status.UNAUTHENTICATED });
  expect(listed).toEqual([{ workspaceId: "wksp_admit", sessionId: "sesn_admit", mcpServerName: "github", agentName: "", refresh: false }]);
});
