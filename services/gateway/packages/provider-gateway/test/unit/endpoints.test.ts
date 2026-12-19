import { expect, test } from "bun:test";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import cases from "../../../../../../internal/providerendpoint/testdata/files.json";
import { loadProviderEndpoints } from "../../src/providers/endpoints.js";

test("the Gateway refuses the same endpoint files as Entry", () => {
  const folder = mkdtempSync(join(tmpdir(), "endpoints-"));
  const judged = (cases as readonly { case: string; valid: boolean; file?: unknown; raw?: string }[]).map((c) => {
    const path = join(folder, "endpoints.json");
    writeFileSync(path, c.raw ?? JSON.stringify(c.file));
    try {
      loadProviderEndpoints(path);
      return `${c.case}: valid`;
    } catch {
      return `${c.case}: refused`;
    }
  });
  expect(judged).toEqual((cases as readonly { case: string; valid: boolean }[]).map((c) => `${c.case}: ${c.valid ? "valid" : "refused"}`));
});
