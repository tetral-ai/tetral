import type { ProviderAssemblyBounds } from "./block-assembler.js";
export const DefaultProviderAssemblyBounds: ProviderAssemblyBounds = Object.freeze({
  maxRetainedBytes:32*1024*1024,
  maxOpenBlocks:64,
  maxIdentities:4096,
  maxSegments:8192,
  coalesceCodeUnits:8192,
});
