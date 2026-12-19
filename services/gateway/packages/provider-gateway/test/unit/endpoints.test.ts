import { expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import cases from "../../../../../../internal/providerendpoint/testdata/files.json";
import { endpointRoute, LiveProviderEndpoints } from "../../src/providers/endpoints.js";

test("the Gateway refuses the same endpoint files as Entry and names no value of them", () => {
  const folder = join(mkdtempSync(join(tmpdir(), "endpoints-")), "sentinel-path");
  mkdirSync(folder);
  const path = join(folder, "endpoints.json");
  const judged = (cases as readonly { case: string; valid: boolean; file?: unknown; raw?: string }[]).map((c) => {
    writeFileSync(path, c.raw ?? JSON.stringify(c.file));
    try {
      new LiveProviderEndpoints(path);
      return `${c.case}: valid`;
    } catch (error) {
      const told = `${String(error)} ${String((error as Error).cause ?? "")}`;
      return `${c.case}: refused${told.includes("sentinel") ? ", naming a value of the file" : ""}`;
    }
  });
  expect(judged).toEqual((cases as readonly { case: string; valid: boolean }[]).map((c) => `${c.case}: ${c.valid ? "valid" : "refused"}`));
});

// Entry refuses a change of a bound Session's labels, so only this check shows
// that the Gateway does not rely on it.
test("the Gateway routes a bound key only for a Session that holds its rule's labels", () => {
  const endpoints = new Map([["one", {
    providerId: "stepfun",
    baseURL: "https://one.example.test/v1",
    models: new Map([["stepfun/step-5", "step-one"]]),
    allow: [{ workspaceId: "w1", metadata: { team: "a" } }],
  }]]);
  const binding = { endpoint_id: "one", workspace_id: "w1", metadata: { team: "a" }, base_url: "https://one.example.test/v1" };
  const route = (sessionMetadata: Record<string, string>) =>
    endpointRoute(endpoints, binding, { providerId: "stepfun", modelId: "step-5", workspaceId: "w1", sessionMetadata });
  expect([route({ team: "a", role: "main" }), route({ role: "main" }), route({ team: "b" })]).toEqual([
    { baseURL: "https://one.example.test/v1", apiModelId: "step-one" },
    undefined,
    undefined,
  ]);
});
