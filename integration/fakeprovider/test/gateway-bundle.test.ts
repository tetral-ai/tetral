import { expect, test } from "bun:test";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { McpAddressesFile } from "../gateway/mcp-loopback-fetch.ts";
import { AskedURLHeader } from "../src/asked-url.ts";

test("the Gateway test bundle is the production assembly with its provider transport and its MCP fetch sent through loopback", async () => {
  const directory = await mkdtemp(join(tmpdir(), "gateway-test-bundle-"));
  try {
    const build = Bun.spawn([process.execPath, join(import.meta.dir, "../gateway/build.ts"), join(directory, "gateway.js")], { stdout: "pipe", stderr: "pipe" });
    expect([await build.exited, await new Response(build.stderr).text()]).toEqual([0, ""]);
    const bundle = await readFile(join(directory, "gateway.js"), "utf8");
    expect([
      bundle.includes(AskedURLHeader), bundle.includes("Provider transport is closing"), bundle.includes("provider egress URL is not allowlisted"), bundle.includes("gateway service startup failed"),
      bundle.includes(JSON.stringify(McpAddressesFile)), bundle.includes("the fake MCP holds no server for"), bundle.includes("the MCP destination is refused"), bundle.includes("mcp manifest discovery failed"), bundle.includes("https://api.githubcopilot.com/mcp/"), bundle.includes("https://mcp.slack.com/mcp"),
    ]).toEqual([true, true, true, true, true, true, true, true, true, true]);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}, 60_000);
