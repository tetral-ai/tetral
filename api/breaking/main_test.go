package main

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/api"
)

type remoteRepository struct {
	t                 *testing.T
	dir               string
	empty, base, tip  string
	baseFile, noLists []byte
}

func gitIn(t *testing.T, dir string, args ...string) (string, error) {
	t.Helper()
	command := exec.Command("git", append([]string{"-C", dir, "-c", "user.name=test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false"}, args...)...) //nolint:gosec
	command.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + t.TempDir(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null", "GIT_TERMINAL_PROMPT=0"}
	out, err := command.CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func mustGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	out, err := gitIn(t, dir, args...)
	if err != nil {
		t.Fatalf("git %q: %v: %s", args, err, out)
	}
	return out
}

func put(t *testing.T, dir, name string, content []byte) {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
}

func newRemote(t *testing.T) *remoteRepository {
	t.Helper()
	file, err := api.Files.ReadFile(api.File)
	if err != nil {
		t.Fatal(err)
	}
	r := &remoteRepository{t: t, dir: t.TempDir(), baseFile: file, noLists: []byte(`{"transitions":[]}`)}
	mustGit(t, r.dir, "init", "-q", "-b", "main")
	mustGit(t, r.dir, "config", "uploadpack.allowAnySHA1InWant", "true")
	commit := func(message string) string {
		mustGit(t, r.dir, "add", "-A")
		mustGit(t, r.dir, "commit", "-q", "-m", message)
		return mustGit(t, r.dir, "rev-parse", "HEAD")
	}
	put(t, r.dir, "README.md", []byte("before the API file\n"))
	r.empty = commit("before the API file")
	put(t, r.dir, "api/"+api.File, file)
	put(t, r.dir, "api/"+api.ApprovedTransitions, r.noLists)
	r.base = commit("the API file")
	put(t, r.dir, "README.md", []byte("after the API file\n"))
	r.tip = commit("a later commit")
	return r
}

func (r *remoteRepository) shallowCheckout() string {
	r.t.Helper()
	dir := filepath.Join(r.t.TempDir(), "checkout")
	mustGit(r.t, filepath.Dir(dir), "clone", "-q", "--depth=1", "file://"+r.dir, dir)
	if held := mustGit(r.t, dir, "rev-list", "--count", "HEAD"); held != "1" {
		r.t.Fatalf("the shallow checkout holds %s commits; want one", held)
	}
	for _, absent := range []string{r.base, r.empty} {
		if _, err := gitIn(r.t, dir, "cat-file", "-e", absent+"^{commit}"); err == nil {
			r.t.Fatalf("the shallow checkout already holds the commit %s", absent)
		}
	}
	return dir
}

func (r *remoteRepository) without(path string) []byte {
	r.t.Helper()
	var file map[string]any
	if err := json.Unmarshal(r.baseFile, &file); err != nil {
		r.t.Fatal(err)
	}
	paths := file["paths"].(map[string]any)
	if _, held := paths[path]; !held {
		r.t.Fatalf("the API file holds no path %s", path)
	}
	delete(paths, path)
	out, err := json.Marshal(file)
	if err != nil {
		r.t.Fatal(err)
	}
	return out
}

func compared(args ...string) (int, string, string) {
	var out, problems bytes.Buffer
	status := run(args, &out, &problems)
	return status, out.String(), problems.String()
}

func TestTheGateFetchesTheBaseOfAShallowCheckoutAndRefusesAnUnapprovedBreakingChangeOrABaseItCannotRead(t *testing.T) {
	t.Parallel()
	remote := newRemote(t)
	approving := func(from, to []byte) []byte {
		out, _ := json.Marshal(map[string]any{"transitions": []any{map[string]any{"from_sha256": api.FileDigest(from), "to_sha256": api.FileDigest(to), "reason": "the models are served elsewhere"}}})
		return out
	}
	withoutModels := remote.without("/v1/models")
	withoutBoth := func() []byte {
		var file map[string]any
		_ = json.Unmarshal(withoutModels, &file)
		delete(file["paths"].(map[string]any), "/v1/agents")
		out, _ := json.Marshal(file)
		return out
	}()

	t.Run("an unchanged file", func(t *testing.T) {
		t.Parallel()
		checkout := remote.shallowCheckout()
		status, out, problems := compared("-base-commit", remote.base, "-repository", checkout)
		if status != passed || !strings.Contains(out, "breaks nothing of the file at "+remote.base) || problems != "" {
			t.Fatalf("the gate = %d %q %q; want it passed against the base", status, out, problems)
		}
		if _, err := gitIn(t, checkout, "cat-file", "-e", remote.base+"^{commit}"); err != nil {
			t.Fatalf("after the gate the shallow checkout does not hold the base commit: %v", err)
		}
	})
	t.Run("a file with a path removed", func(t *testing.T) {
		t.Parallel()
		checkout := remote.shallowCheckout()
		put(t, checkout, "api/"+api.File, withoutModels)
		status, out, problems := compared("-base-commit", remote.base, "-repository", checkout)
		want := "from_sha256 " + api.FileDigest(remote.baseFile) + ", to_sha256 " + api.FileDigest(withoutModels)
		if status != broken || !strings.Contains(out, "/paths/~1v1~1models: removed\n") || !strings.Contains(out, want) || problems != "" {
			t.Fatalf("the gate = %d %q %q; want it broken, naming the removed path and %s", status, out, problems, want)
		}
	})
	t.Run("an approved removal and one more", func(t *testing.T) {
		t.Parallel()
		checkout := remote.shallowCheckout()
		put(t, checkout, "api/"+api.File, withoutModels)
		put(t, checkout, "api/"+api.ApprovedTransitions, approving(remote.baseFile, withoutModels))
		if status, out, problems := compared("-base-commit", remote.base, "-repository", checkout); status != passed || !strings.Contains(out, "this exact transition is approved: the models are served elsewhere") || problems != "" {
			t.Fatalf("the gate on the approved transition = %d %q %q; want it passed for its reason", status, out, problems)
		}
		put(t, checkout, "api/"+api.File, withoutBoth)
		if status, out, _ := compared("-base-commit", remote.base, "-repository", checkout); status != broken || !strings.Contains(out, "/paths/~1v1~1agents: removed\n") {
			t.Fatalf("the gate on one more removal than was approved = %d %q; want it broken", status, out)
		}
	})
	for name, row := range map[string]struct {
		base   string
		remote string
		change func(checkout string)
		want   string
	}{
		"no base":                           {base: "", want: "the comparison base must be named"},
		"a branch as the base":              {base: "main", want: "the comparison base must be named"},
		"a short hash as the base":          {base: remote.base[:12], want: "the comparison base must be named"},
		"a base no repository holds":        {base: strings.Repeat("0", 39) + "1", want: "nothing was compared"},
		"a base the remote cannot be asked": {base: remote.base, remote: "nowhere", want: "could not be fetched from nowhere"},
		"a base from before the API file":   {base: remote.empty, want: "nothing was compared"},
		"a checkout without its API file":   {base: remote.base, change: func(checkout string) { _ = os.Remove(filepath.Join(checkout, "api", api.File)) }, want: "the changed API file could not be read"},
		"a checkout whose file is no JSON":  {base: remote.base, change: func(checkout string) { put(t, checkout, "api/"+api.File, []byte(`{"openapi":`)) }, want: "the changed file: not JSON"},
		"a checkout without its approvals":  {base: remote.base, change: func(checkout string) { _ = os.Remove(filepath.Join(checkout, "api", api.ApprovedTransitions)) }, want: "the list of approved transitions could not be read"},
		"a checkout whose approvals are bad": {base: remote.base, change: func(checkout string) {
			put(t, checkout, "api/"+api.ApprovedTransitions, []byte(`{"transitions":[{}]}`))
		}, want: "needs from_sha256 and to_sha256"},
		"an argument the gate does not take":  {base: remote.base + " extra", want: "the comparison base must be named"},
		"a base written in uppercase letters": {base: strings.ToUpper(remote.base), want: "the comparison base must be named"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			checkout := remote.shallowCheckout()
			if row.change != nil {
				row.change(checkout)
			}
			args := []string{"-base-commit", row.base, "-repository", checkout}
			if row.remote != "" {
				args = append(args, "-remote", row.remote)
			}
			status, out, problems := compared(args...)
			if status != unknown || out != "" || !strings.Contains(problems, row.want) {
				t.Fatalf("the gate = %d %q %q; want it to end as unknown, naming %q", status, out, problems, row.want)
			}
		})
	}
}
