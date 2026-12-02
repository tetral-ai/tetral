import { resolve } from "node:path";

const outfile = process.argv[2];
if (outfile === undefined || process.argv.length !== 3) {
  console.error("usage: bun gateway/build.ts <outfile>");
  process.exit(2);
}

const gateway = resolve(import.meta.dir, "../../../services/gateway");
const production = resolve(gateway, "packages/provider-gateway/src/providers/transport.ts");
const loopback = resolve(import.meta.dir, "loopback-transport.ts");
const replaced: string[] = [];

const built = await Bun.build({
  entrypoints: [resolve(gateway, "packages/gateway/src/command.ts")],
  target: "bun",
  outdir: resolve(outfile, ".."),
  naming: outfile.slice(outfile.lastIndexOf("/") + 1),
  plugins: [{
    name: "provider transport through loopback",
    setup(build) {
      build.onResolve({ filter: /transport\.(js|ts)$/ }, (args) => {
        if (args.importer === loopback) return undefined;
        if (resolve(args.importer, "..", args.path).replace(/\.js$/, ".ts") !== production) return undefined;
        replaced.push(args.importer);
        return { path: loopback };
      });
    },
  }],
});
if (!built.success) {
  for (const log of built.logs) console.error(log);
  process.exit(1);
}
const assembly = resolve(gateway, "packages/provider-gateway/src/dependencies.ts");
if (replaced.length !== 1 || replaced[0] !== assembly) {
  console.error(`the production transport was replaced for ${JSON.stringify(replaced)}; want only ${assembly}`);
  process.exit(1);
}
