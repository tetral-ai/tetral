package providerendpoint

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

type fileCase struct {
	Case  string          `json:"case"`
	Valid bool            `json:"valid"`
	File  json.RawMessage `json:"file"`
	Raw   *string         `json:"raw"`
}

// The Gateway's test reads the same cases: a file one process starts with and
// the other refuses would leave Engine half up.
func TestEntryRefusesTheSameEndpointFilesAsTheGateway(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "files.json"))
	if err != nil {
		t.Fatal(err)
	}
	var cases []fileCase
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		content := []byte(c.File)
		if c.Raw != nil {
			content = []byte(*c.Raw)
		}
		path := filepath.Join(t.TempDir(), "endpoints.json")
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Load(path); (err == nil) != c.Valid {
			t.Errorf("%s: loaded with error %v; want valid %v", c.Case, err, c.Valid)
		}
	}
}
