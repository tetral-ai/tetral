package helm_test

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/blob"
	bridge "github.com/tetral-ai/tetral/services/bridge"
	eventstream "github.com/tetral-ai/tetral/services/event-stream"
)

func TestBlobDeleteDeadlineProjection(t *testing.T) {
	helm := requireHelm(t)
	chart := filepath.Join(engineRoot(t), "deploy/helm/tetral")
	for _, ms := range []int64{30000, 1234} {
		t.Run(fmt.Sprint(ms), func(t *testing.T) {
			values := []string{}
			if ms != 30000 {
				values = append(values, fmt.Sprintf("blob.deleteTimeoutMs=%d", ms))
			}
			envs := configurationEnvironments(t, uniqueObjects(t, renderChart(t, helm, chart, values...)))
			consumers := 0
			for name, env := range envs {
				if env[blob.EnvTLSCAPath] == "" {
					continue
				}
				consumers++
				if env[blob.EnvDeleteTimeoutMS] != fmt.Sprint(ms) {
					t.Fatalf("%s delete timeout = %q", name, env[blob.EnvDeleteTimeoutMS])
				}
				parsed, err := blob.ParseDeleteTimeoutMS(env[blob.EnvDeleteTimeoutMS])
				if err != nil || parsed != time.Duration(ms)*time.Millisecond {
					t.Fatalf("%s parser: %s %v", name, parsed, err)
				}
			}
			if consumers == 0 {
				t.Fatal("no object-store consumers checked")
			}
		})
	}
	for _, value := range []string{"0", "-1", "1.5", `"bad"`} {
		if out, err := renderChartFailure(t, helm, chart, "blob.deleteTimeoutMs="+value); err == nil {
			t.Fatalf("invalid timeout %s rendered: %s", value, out)
		}
	}
}

func TestEveryAttachmentReaderTakesItsLifetimeFromOneValue(t *testing.T) {
	helm := requireHelm(t)
	chart := filepath.Join(engineRoot(t), "deploy/helm/tetral")
	for _, seconds := range []int64{3600, 31536000, 63072000} {
		t.Run(fmt.Sprint(seconds), func(t *testing.T) {
			values := filepath.Join(t.TempDir(), "values.yaml")
			if err := os.WriteFile(values, []byte(fmt.Sprintf("imageStore:\n  lifetimeSeconds: %d\n", seconds)), 0600); err != nil {
				t.Fatal(err)
			}
			output, err := exec.Command(helm, "template", "tetral", chart, "-f", values).CombinedOutput()
			if err != nil {
				t.Fatalf("render: %v %s", err, output)
			}
			envs := configurationEnvironments(t, uniqueObjects(t, decodeManifestObjects(t, bytes.NewReader(output), "numeric values file")))
			lifetime := time.Duration(seconds) * time.Second
			cfg, err := bridge.BridgeAPIConfigFromEnv(envs["bridge"])
			if err != nil || cfg.AttachmentLifetime != lifetime {
				t.Fatalf("Bridge lifetime: %s %v", cfg.AttachmentLifetime, err)
			}
			for key, value := range envs["event-stream"] {
				if strings.HasPrefix(key, "TETRAL_BLOB_") {
					t.Setenv(key, value)
				}
			}
			stream, err := eventstream.AttachmentConfigFromEnv(func(key string) string { return envs["event-stream"][key] })
			if err != nil || stream.Lifetime != lifetime {
				t.Fatalf("event stream lifetime: %s %v", stream.Lifetime, err)
			}
			if got := envs["api"]["TETRAL_API_ATTACHMENT_LIFETIME_SECONDS"]; got != fmt.Sprint(seconds) {
				t.Fatalf("API lifetime = %q; want %d", got, seconds)
			}
		})
	}
}

func TestTheEventStreamReachesTheImageStoreAsTheAPIDoes(t *testing.T) {
	helm := requireHelm(t)
	chart := filepath.Join(engineRoot(t), "deploy/helm/tetral")
	for profile, values := range map[string][]string{"default": nil, "hardened": {"transport.profile=hardened"}} {
		t.Run(profile, func(t *testing.T) {
			objects := uniqueObjects(t, renderChart(t, helm, chart, values...))
			envs := configurationEnvironments(t, objects)
			blobKeys := 0
			for key, value := range envs["api"] {
				if !strings.HasPrefix(key, "TETRAL_BLOB_") {
					continue
				}
				blobKeys++
				if envs["event-stream"][key] != value {
					t.Fatalf("event stream %s = %q; the API has %q", key, envs["event-stream"][key], value)
				}
			}
			if blobKeys == 0 || envs["event-stream"][blob.EnvTLSCAPath] == "" {
				t.Fatal("the API's blob settings and blob TLS are not rendered")
			}
			if envs["event-stream"]["TETRAL_EVENT_STREAM_ATTACHMENT_LIFETIME_SECONDS"] == "" {
				t.Fatal("the event stream has no attachment lifetime")
			}
			policy := func(name string) map[string]any {
				object := objects["networking.k8s.io/v1|NetworkPolicy|tetral-system|"+name]
				if object == nil {
					t.Fatalf("no NetworkPolicy %s", name)
				}
				return object
			}
			api, stream := policy("api"), policy("event-stream")
			intent := func(object map[string]any) any {
				return configurationAt(object, "metadata", "annotations", "tetral.ai/egress-intent")
			}
			if intent(api) == nil || !reflect.DeepEqual(intent(stream), intent(api)) {
				t.Fatalf("event stream egress intent %v; the API has %v", intent(stream), intent(api))
			}
			var blobEgress any
			for _, rule := range configurationList(configurationAt(api, "spec", "egress")) {
				for _, port := range configurationList(configurationMap(rule)["ports"]) {
					if fmt.Sprint(configurationMap(port)["port"]) == "443" {
						blobEgress = rule
					}
				}
			}
			if blobEgress == nil || !slices.ContainsFunc(configurationList(configurationAt(stream, "spec", "egress")), func(rule any) bool { return reflect.DeepEqual(rule, blobEgress) }) {
				t.Fatalf("event stream egress %v lacks the API's blob egress %v", configurationAt(stream, "spec", "egress"), blobEgress)
			}
		})
	}
}
