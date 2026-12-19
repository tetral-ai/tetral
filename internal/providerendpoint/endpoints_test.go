package providerendpoint

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/workload"
)

type fileCase struct {
	Case  string          `json:"case"`
	Valid bool            `json:"valid"`
	File  json.RawMessage `json:"file"`
	Raw   *string         `json:"raw"`
}

// The Gateway's test reads the same cases: a file one process starts with and
// the other refuses would leave Engine half up. A refusal's startup record
// names fields and positions, never a value of the file or its path.
func TestEntryRefusesTheSameEndpointFilesAsTheGatewayAndNamesNoValueOfThem(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "files.json"))
	if err != nil {
		t.Fatal(err)
	}
	var cases []fileCase
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	diagnostics, err := workload.DiagnosticConfigFromEnv(func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		content := []byte(c.File)
		if c.Raw != nil {
			content = []byte(*c.Raw)
		}
		folder := filepath.Join(t.TempDir(), "sentinel-path")
		if err := os.Mkdir(folder, 0o700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(folder, "endpoints.json")
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
		_, _, err := Read(path)
		if (err == nil) != c.Valid {
			t.Errorf("%s: loaded with error %v; want valid %v", c.Case, err, c.Valid)
		}
		if err == nil {
			continue
		}
		if _, ok := workload.AsConfigError(err); !ok {
			t.Errorf("%s: refused with %T, not a configuration error", c.Case, err)
		}
		var record bytes.Buffer
		process := workload.NewProcessLogger(&record, "entry", "test", "test", diagnostics)
		_ = workload.LogStartupFailure(process.Logger, "entry", err)
		process.CloseWithBudget()
		if strings.Contains(record.String(), "sentinel") {
			t.Errorf("%s: the startup record names a value of the file: %s", c.Case, record.String())
		}
	}
}
