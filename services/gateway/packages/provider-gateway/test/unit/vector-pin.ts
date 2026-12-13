import { readFileSync, writeFileSync } from "node:fs";

export const pinnedVectors = new Set<string>();

export function pinVector(path: URL, encoded: string, readers: string): void {
  pinnedVectors.add(path.href);
  if (process.env.TETRAL_UPDATE_VECTORS === "1") {
    if (process.env.CI) throw new Error("TETRAL_UPDATE_VECTORS is set in CI");
    writeFileSync(path, encoded);
    return;
  }
  if (readFileSync(path, "utf8") !== encoded) {
    throw new Error(
      `output differs from vector ${path.pathname}; ${readers} hold the old shape. Rewrite it with TETRAL_UPDATE_VECTORS=1 if the change is intended.\n${encoded}`,
    );
  }
}
