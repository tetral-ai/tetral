import { describe, expect, test } from "bun:test";
import { Metadata, status } from "@grpc/grpc-js";
import { runMcpConnectorCommand } from "../../src/command.js";
import type { McpConnectorServiceShell } from "../../src/service.js";
import { ListMcpToolsRequest, RunMcpToolRequest } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { generatedRoleKeys, testRoleKeys } from "../../../protocol/test/unit/role-keys.js";
import { commandEnv, commandFixture } from "../fixtures/command-process.js";

function caller(token: string | null, runtimeId: string | null = "runtime-1"): Metadata {
  const metadata = new Metadata();
  if (token !== null) metadata.set("authorization", `bearer ${token}`);
  if (runtimeId !== null) metadata.set("tetral-runtime-id", runtimeId);
  return metadata;
}

async function code(call: () => Promise<unknown>): Promise<number> {
  try {
    await call();
    return status.OK;
  } catch (error) {
    return (error as { code: number }).code;
  }
}

describe("McpConnector command authorization", () => {
  test("the command admits only the runtime's signed role token with its runtime id, and only to RunMcpTool", async () => {
    const fixture = commandFixture("none");
    const run = RunMcpToolRequest.fromPartial({});
    const list = ListMcpToolsRequest.fromPartial({});
    let got: [string, number][] = [];
    const saved = { ...process.env };
    Object.assign(process.env, commandEnv());
    try {
      let service: McpConnectorServiceShell | undefined;
      await runMcpConnectorCommand({
        ...fixture.options,
        registerSignalHandlers: () => undefined,
        serverFactory: (shell) => {
          service = shell;
          return fixture.options.serverFactory!(shell);
        },
        waitForever: async () => {
          const shell = service!;
          got = [
            ["RunMcpTool without a token", await code(() => shell.runMcpTool(run, caller(null)))],
            ["RunMcpTool under a runtime token signed by another key", await code(() => shell.runMcpTool(run, caller(generatedRoleKeys().token("runtime"))))],
            ["RunMcpTool under another role", await code(() => shell.runMcpTool(run, caller(testRoleKeys.token("agent-controller"))))],
            ["RunMcpTool without a runtime id", await code(() => shell.runMcpTool(run, caller(testRoleKeys.token("runtime"), null)))],
            ["ListMcpTools under the runtime", await code(() => shell.listMcpTools(list, caller(testRoleKeys.token("runtime"))))],
            ["RunMcpTool under the runtime reaches request validation", await code(() => shell.runMcpTool(run, caller(testRoleKeys.token("runtime"))))],
          ];
          return undefined as never;
        },
      });
    } finally {
      for (const key of Object.keys(process.env)) delete process.env[key];
      Object.assign(process.env, saved);
    }
    expect(got).toEqual([
      ["RunMcpTool without a token", status.UNAUTHENTICATED],
      ["RunMcpTool under a runtime token signed by another key", status.UNAUTHENTICATED],
      ["RunMcpTool under another role", status.PERMISSION_DENIED],
      ["RunMcpTool without a runtime id", status.UNAUTHENTICATED],
      ["ListMcpTools under the runtime", status.PERMISSION_DENIED],
      ["RunMcpTool under the runtime reaches request validation", status.INVALID_ARGUMENT],
    ]);
  });
});
