import { describe, expect, test } from "bun:test";
import { noCauseSources, parseDeclarations } from "@tetral/ts-observability";
import type { NoCauseSource } from "@tetral/ts-observability";

const noCauseSourcesOfEveryLibrary: NoCauseSource[] = ["command_output", "tool_output", "mcp_server_response", "model_response", "web_backend_response", "remote_git_output", "cli_report", "panic_message"];

function tableWithNoCause(source: NoCauseSource | "panic"): unknown {
  return {
    service: "declaration-test",
    events: {
      "work.failed": {
        level: "ERROR", log_type: "app", audience: "operators",
        fields: { "error.class": "string", "error.code": "string", "error.message_safe": "string" },
        errors: { failed: { class: "defect", message_safe: "the work failed", no_cause: source } },
      },
    },
    operations: {}, metrics: {}, spans: {},
  };
}

describe("observability table declarations", () => {
  test("every no_cause source parses and another is refused", () => {
    expect([...noCauseSources]).toEqual(noCauseSourcesOfEveryLibrary);
    for (const source of noCauseSourcesOfEveryLibrary) {
      expect(parseDeclarations(tableWithNoCause(source)).events["work.failed"]?.errors?.failed).toEqual({ class: "defect", message_safe: "the work failed", no_cause: source });
    }
    expect(() => parseDeclarations(tableWithNoCause("panic"))).toThrow(new Error("event work.failed error failed names an unknown no_cause source"));
  });
});
