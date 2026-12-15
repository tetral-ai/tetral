import { startFakeProvider } from "./provider.ts";

const [port, replyPort] = process.argv.slice(2).map(Number);
if (process.argv.length !== 4 || !Number.isInteger(port) || !Number.isInteger(replyPort)) {
  console.error("usage: bun src/command.ts <port> <reply-port>");
  process.exit(2);
}
const provider = await startFakeProvider({ port: port as number, replyPort: replyPort as number });
console.log(`ready ${provider.url}`);
const stop = (): void => { void provider.close().then(() => process.exit(0)); };
process.on("SIGTERM", stop);
process.on("SIGINT", stop);
