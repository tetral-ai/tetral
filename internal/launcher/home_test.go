package launcher

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestARuntimeFileWithAFieldThisVersionDoesNotReadIsStillReadAndEachSuchFieldIsWarnedOf(t *testing.T) {
	t.Parallel()
	whole := `"id":"runtime-1","grpc_address":"127.0.0.1:7711","http_address":"127.0.0.1:7712","capacity":4`
	read := RuntimeFile{ID: "runtime-1", GRPCAddress: "127.0.0.1:7711", HTTPAddress: "127.0.0.1:7712", Capacity: 4}
	for _, test := range []struct {
		name     string
		file     string
		runtimes []RuntimeFile
		warnings []string
		refusal  string
	}{
		{"only the fields of this version", `{` + whole + `}`, []RuntimeFile{read}, nil, ""},
		{"two fields of a later version", `{"zone":"b",` + whole + `,"drain":{"seconds":30}}`, []RuntimeFile{read}, []string{
			`warning: the Runtime file r.json holds the field "drain", which this version does not read`,
			`warning: the Runtime file r.json holds the field "zone", which this version does not read`,
		}, ""},
		{"a field of a later version and no capacity", `{"zone":"b","id":"runtime-1","grpc_address":"127.0.0.1:7711","http_address":"127.0.0.1:7712"}`, nil, nil, "the Runtime file r.json needs id, grpc_address, http_address and a positive capacity"},
		{"a field of a later version and a service's name", `{"zone":"b","id":"gateway","grpc_address":"a","http_address":"b","capacity":1}`, nil, nil, `the Runtime file r.json names a Runtime "gateway", which is a service's name or holds a slash or a space`},
		{"a field of this version of another type", `{"id":"runtime-1","grpc_address":"a","http_address":"b","capacity":"4"}`, nil, nil, "the Runtime file r.json does not parse"},
		{"no JSON object", `[` + whole + `]`, nil, nil, "the Runtime file r.json does not parse"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			home := Home{Dir: t.TempDir()}
			if err := os.MkdirAll(home.RuntimesDir(), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(home.RuntimesDir(), "r.json"), []byte(test.file), 0o600); err != nil {
				t.Fatal(err)
			}
			runtimes, warnings, err := home.ReadRuntimes()
			refusal := ""
			if err != nil {
				refusal = err.Error()
			}
			if !reflect.DeepEqual(runtimes, test.runtimes) || strings.Join(warnings, "\n") != strings.Join(test.warnings, "\n") || refusal != test.refusal {
				t.Fatalf("read %+v with the warnings %q and the refusal %q; want %+v, %q and %q", runtimes, warnings, refusal, test.runtimes, test.warnings, test.refusal)
			}
		})
	}
}
