import { resolve } from "node:path";

const outfile = process.argv[2];
if (outfile === undefined || process.argv.length !== 3) {
  console.error("usage: bun gateway/build.ts <outfile>");
  process.exit(2);
}

const gateway = resolve(import.meta.dir, "../../../services/gateway");
const swaps = [
  {
    name: "provider transport",
    filter: /transport\.(js|ts)$/,
    production: resolve(gateway, "packages/provider-gateway/src/providers/transport.ts"),
    replacement: resolve(import.meta.dir, "loopback-transport.ts"),
    importers: [resolve(gateway, "packages/provider-gateway/src/dependencies.ts")],
    replaced: [] as string[],
  },
  {
    name: "MCP fetch",
    filter: /http-fetch\.(js|ts)$/,
    production: resolve(gateway, "packages/mcp-connector/src/http-fetch.ts"),
    replacement: resolve(import.meta.dir, "mcp-loopback-fetch.ts"),
    importers: [resolve(gateway, "packages/mcp-connector/src/client.ts"), resolve(gateway, "packages/mcp-connector/src/credential-update-path.ts")],
    replaced: [] as string[],
  },
];

const built = await Bun.build({
  entrypoints: [resolve(gateway, "packages/gateway/src/command.ts")],
  target: "bun",
  outdir: resolve(outfile, ".."),
  naming: outfile.slice(outfile.lastIndexOf("/") + 1),
  plugins: swaps.map((swap) => ({
    name: `${swap.name} through loopback`,
    setup(build: Bun.PluginBuilder) {
      build.onResolve({ filter: swap.filter }, (args) => {
        if (args.importer === swap.replacement) return undefined;
        if (resolve(args.importer, "..", args.path).replace(/\.js$/, ".ts") !== swap.production) return undefined;
        swap.replaced.push(args.importer);
        return { path: swap.replacement };
      });
    },
  })),
});
if (!built.success) {
  for (const log of built.logs) console.error(log);
  process.exit(1);
}
for (const swap of swaps) {
  if (JSON.stringify([...swap.replaced].sort()) !== JSON.stringify([...swap.importers].sort())) {
    console.error(`the production ${swap.name} was replaced for ${JSON.stringify(swap.replaced)}; want only ${JSON.stringify(swap.importers)}`);
    process.exit(1);
  }
}
