package static

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

var runtimeImageSharedCaches = []string{"/usr/local/cargo/registry", "/usr/local/cargo/git"}

func TestRuntimeImageBuildSharesOnlyTheCargoDownloads(t *testing.T) {
	root := finalArchitectureEngineRoot(t)
	body, err := os.ReadFile(filepath.Join(root, "services/agent-runtime/Dockerfile")) //nolint:gosec
	if err != nil {
		t.Fatal(err)
	}
	mounts, shared := runtimeImageCacheMounts(string(body))
	if mounts == 0 {
		t.Fatal("the Runtime Dockerfile mounts no cache; the cargo downloads are expected to be shared")
	}
	for _, target := range shared {
		t.Errorf("the Runtime Dockerfile shares the cache %s between builds; only %q may be shared, since compiled output from another build context can enter the image", target, runtimeImageSharedCaches)
	}
}

func TestRuntimeImageCacheScanRefusesASharedTargetDirectory(t *testing.T) {
	dockerfile := "RUN --mount=type=cache,target=/usr/local/cargo/registry \\\n    --mount=type=cache,id=runtime,target=/app/services/agent-runtime/target \\\n    --mount=type=cache,target=/usr/local/cargo/git \\\n    --mount=type=bind,source=a,target=/b \\\n    cargo build --locked --release\n"
	mounts, shared := runtimeImageCacheMounts(dockerfile)
	if want := []string{"/app/services/agent-runtime/target"}; mounts != 3 || !slices.Equal(shared, want) {
		t.Fatalf("scan found %d cache mounts and refused %q; want 3 mounts and %q", mounts, shared, want)
	}
}

func runtimeImageCacheMounts(dockerfile string) (mounts int, refused []string) {
	option := regexp.MustCompile(`--mount=(\S+)`)
	for _, match := range option.FindAllStringSubmatch(dockerfile, -1) {
		fields := map[string]string{}
		for _, field := range strings.Split(match[1], ",") {
			key, value, _ := strings.Cut(field, "=")
			fields[key] = value
		}
		if fields["type"] != "cache" {
			continue
		}
		mounts++
		if !slices.Contains(runtimeImageSharedCaches, fields["target"]) {
			refused = append(refused, fields["target"])
		}
	}
	return mounts, refused
}
