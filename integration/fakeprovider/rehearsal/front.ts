import { AskedURLHeader } from "../src/asked-url.ts";

const [port, origin, certificate, key] = process.argv.slice(2);
if (process.argv.length !== 6 || !Number.isInteger(Number(port)) || origin === undefined || !/^http:\/\/[^/]+$/.test(origin) || certificate === undefined || key === undefined) {
  console.error("usage: bun rehearsal/front.ts <port> <provider-origin> <certificate> <key>");
  process.exit(2);
}

const dropped = ["host", "connection", "keep-alive", "transfer-encoding", "content-length", "upgrade", AskedURLHeader];

const server = Bun.serve({
  hostname: "0.0.0.0",
  port: Number(port),
  tls: { cert: Bun.file(certificate), key: Bun.file(key) },
  idleTimeout: 0,
  async fetch(request) {
    const asked = new URL(request.url);
    const headers = new Headers(request.headers);
    for (const name of dropped) headers.delete(name);
    headers.set(AskedURLHeader, asked.href);
    const answer = await fetch(origin + asked.pathname + asked.search, {
      method: request.method,
      headers,
      body: request.body,
      redirect: "manual",
      signal: request.signal,
      decompress: false,
    });
    return new Response(answer.body, { status: answer.status, statusText: answer.statusText, headers: answer.headers });
  },
});
console.log(`ready https://${server.hostname}:${server.port}`);
const stop = (): void => { void server.stop(true).then(() => process.exit(0)); };
process.on("SIGTERM", stop);
process.on("SIGINT", stop);
