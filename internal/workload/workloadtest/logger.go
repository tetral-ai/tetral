package workloadtest

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"testing"

	"github.com/tetral-ai/tetral/internal/workload"
)

func Logger(t testing.TB, writer io.Writer, service, table string) *slog.Logger {
	t.Helper()
	if table != "" {
		data, err := os.ReadFile(table) //nolint:gosec
		if err != nil {
			t.Fatal(err)
		}
		workload.RegisterDeclarations(service, data)
	}
	cfg := workload.DefaultDiagnosticConfig()
	cfg.Level, cfg.Burst = slog.LevelDebug, 1<<20
	return workload.NewLoggerWithConfig(writer, service, "test", "unit", cfg)
}

func Records(t testing.TB, output []byte) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range bytes.Split(bytes.TrimSpace(output), []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal(line, &record); err != nil {
			t.Fatalf("record is not JSON: %q", line)
		}
		records = append(records, record)
	}
	return records
}

func Find(records []map[string]any, event string) []map[string]any {
	var found []map[string]any
	for _, record := range records {
		if record["event"] == event {
			found = append(found, record)
		}
	}
	return found
}
