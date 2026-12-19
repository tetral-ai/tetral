import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";

const usage = "usage: bun rehearsal/admission.ts --engine URL --key-file FILE --provider URL --gateway-metrics URL --archive FILE --release DIR --evidence DIR";
const names = ["engine", "key-file", "provider", "gateway-metrics", "archive", "release", "evidence"] as const;
const given = new Map<string, string>();
const argv = process.argv.slice(2);
for (let index = 0; index < argv.length; index += 2) {
  const name = argv[index]?.replace(/^--/, "") ?? "";
  const value = argv[index + 1];
  if (!(names as readonly string[]).includes(name) || value === undefined) {
    console.error(usage);
    process.exit(2);
  }
  given.set(name, value);
}
const arg = (name: (typeof names)[number]): string => {
  const value = given.get(name);
  if (value === undefined) {
    console.error(usage);
    process.exit(2);
  }
  return value;
};

const providers = [
  { id: "anthropic", model: "anthropic/claude-opus-5-5", route: "anthropic-messages", host: "api.anthropic.com" },
  { id: "openai", model: "openai/gpt-6.2-astra", route: "openai-responses", host: "api.openai.com" },
  { id: "deepseek", model: "deepseek/deepseek-flash", route: "openai-chat", host: "api.deepseek.com" },
  { id: "moonshotai", model: "moonshotai/kimi-k3.1-pro", route: "anthropic-messages", host: "api.kimi.com" },
  { id: "zai", model: "zai/glm-5.4", route: "openai-chat", host: "api.z.ai" },
  { id: "stepfun", model: "stepfun/step-5", route: "openai-chat", host: "api.stepfun.com" },
  { id: "minimax", model: "minimax/minimax-m4", route: "anthropic-messages", host: "api.minimax.cn" },
] as const;

const engine = arg("engine").replace(/\/$/, "");
const provider = arg("provider").replace(/\/$/, "");
const evidence = arg("evidence");
const failures: string[] = [];
const fail = (text: string): void => { failures.push(text); };

const key = (await Bun.file(arg("key-file")).text()).match(/tetral_sk_[A-Za-z0-9_-]+/)?.[0];
if (key === undefined) {
  console.error("the key file holds no workspace API key");
  process.exit(2);
}

type Answer = { status: number; body: Record<string, unknown> };
const call = async (method: string, path: string, body?: unknown): Promise<Answer> => {
  const answer = await fetch(engine + path, {
    method,
    headers: { "x-api-key": key, "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  const text = await answer.text();
  return { status: answer.status, body: text === "" ? {} : JSON.parse(text) as Record<string, unknown> };
};
const made = async (what: string, method: string, path: string, body?: unknown): Promise<Record<string, unknown>> => {
  const answer = await call(method, path, body);
  if (answer.status !== 200 && answer.status !== 201) throw new Error(`${what}: ${answer.status} ${JSON.stringify(answer.body)}`);
  return answer.body;
};
const control = async (method: string, path: string, body?: unknown): Promise<Record<string, unknown>> => {
  const answer = await fetch(provider + path, {
    method,
    headers: { "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  const text = await answer.text();
  if (!answer.ok) throw new Error(`the free endpoint answered ${method} ${path} with ${answer.status} ${text}`);
  return JSON.parse(text) as Record<string, unknown>;
};
const streams = async (): Promise<number> => {
  const text = await (await fetch(arg("gateway-metrics"))).text();
  const line = text.split("\n").find((entry) => entry.startsWith("providergateway_provider_streams_total "));
  if (line === undefined) throw new Error("the Gateway's metrics hold no providergateway_provider_streams_total");
  return Number(line.split(" ")[1]);
};

const release = arg("release");
const archive = arg("archive");
const archiveSha256 = new Bun.CryptoHasher("sha256").update(await Bun.file(archive).arrayBuffer()).digest("hex");
const listed = Bun.spawnSync(["tar", "-tzf", archive]);
const root = new TextDecoder().decode(listed.stdout).split("\n")[0]?.split("/")[0] ?? "";
const packed = Bun.spawnSync(["tar", "-xzOf", archive, `${root}/checksums.txt`]);
const deployed = await Bun.file(join(release, "checksums.txt")).text();
if (listed.exitCode !== 0 || packed.exitCode !== 0 || new TextDecoder().decode(packed.stdout) !== deployed) {
  fail(`the release at ${release} does not hold the checksums of the archive ${archive}`);
}
const whole = Bun.spawnSync([join(release, "bin/tetral-server"), "verify-install"]);
const verified = new TextDecoder().decode(whole.stdout).trim();
if (whole.exitCode !== 0) fail(`verify-install of ${release} failed: ${new TextDecoder().decode(whole.stderr).trim()}`);

const before = await control("GET", "/_control/state?only=count");
if (before.arrived !== 0 || before.violations !== 0) fail(`the free endpoint held ${JSON.stringify(before)} before the check; start it anew`);
const streamsBefore = await streams();

const results: Record<string, unknown>[] = [];
if (failures.length === 0) {
  const vault = String((await made("create the vault", "POST", "/v1/vaults", { display_name: "admission" })).id);
  const turns = providers.map(async (entry) => {
    const marker = `[admission-${entry.id}]`;
    const reply = `admission reply of ${entry.id}`;
    await control("POST", "/_control/expectations", {
      id: `admission-${entry.id}`,
      route: entry.route,
      credential: `admission-${entry.id}-key`,
      contains: marker,
      answer: { kind: "reply", events: [{ type: "text", text: reply }] },
    });
    const credential = String((await made(`store the key of ${entry.id}`, "POST", `/v1/vaults/${vault}/credentials`, {
      auth: { type: "provider_api_key", provider_id: entry.id, access_mode: "user_api_key", token: `admission-${entry.id}-key` },
    })).id);
    const agent = String((await made(`create the agent of ${entry.id}`, "POST", "/v1/agents", { name: `admission-${entry.id}`, model: entry.model })).id);
    const session = String((await made(`create the Session of ${entry.id}`, "POST", "/v1/sessions", {
      agent, vault_ids: [vault], providers: { [entry.id]: { credential_id: credential } }, computers: [],
    })).id);
    await made(`send the message of ${entry.id}`, "POST", `/v1/sessions/${session}/events`, {
      events: [{ type: "user.message", content: [{ type: "text", text: `${marker} answer in one line` }] }],
    });
    const deadline = Date.now() + 120_000;
    for (;;) {
      const events: Record<string, unknown>[] = [];
      let page = "";
      for (;;) {
        const listed = await made(`list the events of ${entry.id}`, "GET", `/v1/sessions/${session}/events?limit=100${page === "" ? "" : `&page=${encodeURIComponent(page)}`}`);
        events.push(...(listed.data as Record<string, unknown>[]));
        page = typeof listed.next_page === "string" ? listed.next_page : "";
        if (page === "") break;
      }
      const texts = events.filter((event) => event.type === "agent.message")
        .flatMap((event) => (event.content as { type: string; text?: string }[]).filter((block) => block.type === "text").map((block) => block.text ?? ""));
      const ended = events.find((event) => event.type === "session.status_idle" && (event.stop_reason as { type?: string } | undefined)?.type === "end_turn");
      const broke = events.find((event) => event.type === "session.error" || event.type === "session.status_terminated");
      if (broke !== undefined) {
        fail(`the Session of ${entry.id} ended with ${JSON.stringify(broke)}`);
        return { provider: entry.id, model: entry.model, session, reply: texts };
      }
      if (ended !== undefined && texts.length > 0) {
        if (texts.join("") !== reply) fail(`the Session of ${entry.id} answered ${JSON.stringify(texts)}; want ${JSON.stringify(reply)}`);
        return { provider: entry.id, model: entry.model, session, reply: texts, end: "end_turn" };
      }
      if (Date.now() > deadline) {
        fail(`the Session of ${entry.id} did not end its turn within 120 s; its events: ${events.map((event) => event.type).join(", ")}`);
        return { provider: entry.id, model: entry.model, session, reply: texts };
      }
      await Bun.sleep(250);
    }
  });
  for (const settled of await Promise.allSettled(turns)) {
    if (settled.status === "fulfilled") results.push(settled.value);
    else fail(String(settled.reason));
  }
}

const state = await control("GET", "/_control/state?without=bodies");
const arrivals = (state.arrivals as Record<string, unknown>[]).map((arrival) => ({
  sequence: arrival.sequence, url: arrival.url, route: arrival.route, credential: arrival.credential, expectation: arrival.expectation, finished: arrival.finished,
}));
for (const entry of providers) {
  const own = arrivals.filter((arrival) => arrival.expectation === `admission-${entry.id}`);
  const host = own.length === 1 ? new URL(String(own[0]?.url)).host : "";
  if (own.length !== 1 || host !== entry.host || own[0]?.route !== entry.route || own[0]?.credential !== `admission-${entry.id}-key`) {
    fail(`the free endpoint received for ${entry.id} ${JSON.stringify(own)}; want one request to ${entry.host} on ${entry.route} with its own key`);
  }
}
if (arrivals.length !== providers.length) fail(`the free endpoint received ${arrivals.length} requests; want ${providers.length}`);
for (const violation of state.violations as string[]) fail(`the free endpoint recorded: ${violation}`);
for (const unmet of state.unmet as string[]) fail(`the free endpoint was never asked for ${unmet}`);
const gatewayStreams = (await streams()) - streamsBefore;
if (gatewayStreams !== arrivals.length) fail(`the Gateway opened ${gatewayStreams} provider streams and the free endpoint received ${arrivals.length}`);

mkdirSync(evidence, { recursive: true });
writeFileSync(join(evidence, "admission.json"), JSON.stringify({
  at: new Date().toISOString(),
  archive: { path: archive, sha256: archiveSha256 },
  release: { path: release, verifyInstall: verified },
  engine,
  turns: results,
  arrivals,
  gatewayStreams,
  violations: state.violations,
  unmet: state.unmet,
  failures,
  passed: failures.length === 0,
}, null, 2) + "\n");
for (const failure of failures) console.error(failure);
console.log(`${failures.length === 0 ? "admitted" : "not admitted"}: archive ${archiveSha256}, ${results.length} turns, ${arrivals.length} requests at the free endpoint, ${gatewayStreams} Gateway streams; ${join(evidence, "admission.json")}`);
process.exit(failures.length === 0 ? 0 : 1);
