package computerhub

import (
	"os"
	"strings"
	"testing"
)

type settings map[string]string

func (s settings) Getenv(name string) string { return s[name] }

func TestAReplicaThatIsNotNamedIsNamedAfterItsHostAndANamedOneKeepsItsName(t *testing.T) {
	t.Parallel()
	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	base := settings{EnvPageTokenKey: strings.Repeat("ab", 32), EnvServerURL: "https://engine.example.com"}
	unnamed, err := ConfigFromEnv(base)
	if err != nil {
		t.Fatal(err)
	}
	named := settings{EnvReplica: "entry-7"}
	for key, value := range base {
		named[key] = value
	}
	kept, err := ConfigFromEnv(named)
	if err != nil {
		t.Fatal(err)
	}
	if unnamed.Replica != host || kept.Replica != "entry-7" {
		t.Fatalf("replicas %q and %q; want the host's name %q and entry-7", unnamed.Replica, kept.Replica, host)
	}
}
