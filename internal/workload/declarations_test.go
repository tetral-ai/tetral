package workload

import (
	"fmt"
	"slices"
	"testing"
)

var noCauseSourcesOfEveryLibrary = []string{"command_output", "tool_output", "mcp_server_response", "model_response", "web_backend_response", "remote_git_output", "cli_report", "panic_message"}

func tableWithNoCause(source string) []byte {
	return fmt.Appendf(nil, `{"service": "declaration-test",
  "events": {"work.failed": {"level": "ERROR", "log_type": "app", "audience": "operators",
    "fields": {"error.class": "string", "error.code": "string", "error.message_safe": "string"},
    "errors": {"failed": {"class": "defect", "message_safe": "the work failed", "no_cause": %q}}}},
  "operations": {}, "metrics": {}, "spans": {}}`, source)
}

func TestParseDeclarationsAcceptsEveryNoCauseSourceAndRefusesAnother(t *testing.T) {
	if !slices.Equal(NoCauseSources, noCauseSourcesOfEveryLibrary) {
		t.Fatalf("NoCauseSources = %q, want %q", NoCauseSources, noCauseSourcesOfEveryLibrary)
	}
	for _, source := range noCauseSourcesOfEveryLibrary {
		table, err := ParseDeclarations(tableWithNoCause(source))
		if err != nil {
			t.Fatalf("no_cause %q: %v", source, err)
		}
		if got := table.Events["work.failed"].Errors["failed"]; got != (ErrorDeclaration{Class: "defect", MessageSafe: "the work failed", NoCause: source}) {
			t.Fatalf("no_cause %q parsed as %+v", source, got)
		}
	}
	_, err := ParseDeclarations(tableWithNoCause("panic"))
	if err == nil || err.Error() != `event "work.failed" error "failed" names no_cause source "panic"` {
		t.Fatalf("no_cause %q: err = %v", "panic", err)
	}
}
