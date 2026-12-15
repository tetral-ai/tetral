import { createServer } from "node:net";

import { startFakeProvider } from "../src/provider.ts";
import type { Arrival, Expectation, FakeProvider, Reached, State } from "../src/provider.ts";

export interface Scripted extends FakeProvider {
  readonly expect: (expectation: Expectation) => Promise<void>;
  readonly release: (id: string) => Promise<void>;
  readonly cut: (id: string) => Promise<void>;
  readonly reached: (id: string, reached: Reached, withinMs: number) => Promise<{ readonly status: number; readonly arrival: Arrival | undefined }>;
  readonly state: () => Promise<State>;
}

export async function scriptedProvider(): Promise<Scripted> {
  const fake = await startFakeProvider({ port: await freePort(), replyPort: await freePort() });
  const control = (path: string, init?: RequestInit): Promise<Response> => fetch(`${fake.url}/_control${path}`, init);
  return {
    ...fake,
    expect: async (expectation) => {
      const answer = await control("/expectations", { method: "POST", body: JSON.stringify(expectation) });
      if (answer.status !== 200) throw new Error(`expectation ${expectation.id} was refused: ${await answer.text()}`);
    },
    release: async (id) => {
      const answer = await control(`/expectations/${encodeURIComponent(id)}/release`, { method: "POST" });
      if (answer.status !== 200) throw new Error(`the release of ${id} was refused: ${await answer.text()}`);
    },
    cut: async (id) => {
      const answer = await control(`/expectations/${encodeURIComponent(id)}/cut`, { method: "POST" });
      if (answer.status !== 200) throw new Error(`the cut of ${id} was refused: ${await answer.text()}`);
    },
    reached: async (id, reached, withinMs) => {
      const answer = await control(`/expectations/${encodeURIComponent(id)}/arrival?reached=${reached}&within_ms=${withinMs}`);
      const body = await answer.json() as Arrival;
      return { status: answer.status, arrival: answer.status === 200 ? body : undefined };
    },
    state: async () => await (await control("/state")).json() as State,
  };
}

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      server.close(() => {
        if (address === null || typeof address === "string") reject(new Error("no port was given"));
        else resolve(address.port);
      });
    });
  });
}
