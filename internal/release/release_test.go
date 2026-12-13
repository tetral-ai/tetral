package release_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/release"
)

const built = "v1.2.3"

func staged(t *testing.T, version string) string {
	t.Helper()
	dir := t.TempDir()
	for _, program := range release.Programs() {
		path := filepath.Join(dir, filepath.FromSlash(program.Path))
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}
		content := "#!/bin/sh\n[ \"$1\" = --version ] && echo " + version + "\n"
		if program.RunsOn == "bun" {
			content = "if (process.argv[2] === \"--version\") console.log(" + `"` + version + `"` + ");\n"
		}
		if err := os.WriteFile(path, []byte(content), 0o750); err != nil { //nolint:gosec
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(dir, "deploy"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "deploy", "unit.service"), []byte("[Unit]\n"), 0o640); err != nil { //nolint:gosec
		t.Fatal(err)
	}
	return dir
}

func packed(t *testing.T) string {
	t.Helper()
	dir := staged(t, built)
	if _, err := release.Pack(dir, built, "linux/amd64", release.CLIVersions{Minimum: "0.4.0", Recommended: "0.5.0"}); err != nil {
		t.Fatal(err)
	}
	return dir
}

func rewriteManifest(t *testing.T, dir string, change func(*release.Manifest)) {
	t.Helper()
	path := filepath.Join(dir, release.ManifestFile)
	encoded, err := os.ReadFile(path) //nolint:gosec
	if err != nil {
		t.Fatal(err)
	}
	var manifest release.Manifest
	if err := json.Unmarshal(encoded, &manifest); err != nil {
		t.Fatal(err)
	}
	change(&manifest)
	encoded, err = json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	encoded = append(encoded, '\n')
	if err := os.WriteFile(path, encoded, 0o640); err != nil { //nolint:gosec
		t.Fatal(err)
	}
	var sums strings.Builder
	for _, file := range manifest.Files {
		sums.WriteString(file.SHA256 + "  " + file.Path + "\n")
	}
	sum := sha256.Sum256(encoded)
	sums.WriteString(hex.EncodeToString(sum[:]) + "  " + release.ManifestFile + "\n")
	if err := os.WriteFile(filepath.Join(dir, release.ChecksumsFile), []byte(sums.String()), 0o640); err != nil { //nolint:gosec
		t.Fatal(err)
	}
}

func TestAPackedReleaseVerifiesWholeAndEachWayItCanBeBrokenIsNamed(t *testing.T) {
	t.Parallel()
	whole := packed(t)
	manifest, problems := release.Verify(t.Context(), whole)
	if len(problems) != 0 || manifest.Version != built || len(manifest.Files) != len(release.Programs())+1 || manifest.Requires["bun"] != release.BunVersion {
		t.Fatalf("a release as packed verifies with the problems %q as version %q with %d files; want none, %s and every program and the unit", problems, manifest.Version, len(manifest.Files), built)
	}
	sums, err := os.ReadFile(filepath.Join(whole, release.ChecksumsFile)) //nolint:gosec
	if err != nil || strings.Count(string(sums), "\n") != len(manifest.Files)+1 || !strings.HasSuffix(string(sums), "  "+release.ManifestFile+"\n") {
		t.Fatalf("the checksums file holds %q (%v); want one line for each file and a last one for the manifest", sums, err)
	}

	for name, broken := range map[string]struct {
		change func(t *testing.T, dir string)
		want   string
	}{
		"a program whose bytes changed": {func(t *testing.T, dir string) {
			appendTo(t, filepath.Join(dir, "bin", "tetral-entry"), "# changed\n")
		}, "bin/tetral-entry differs from the manifest"},
		"a program that is missing": {func(t *testing.T, dir string) {
			remove(t, filepath.Join(dir, "bin", "codex-code-mode-host"))
		}, "bin/codex-code-mode-host is missing"},
		"a file the manifest does not name": {func(t *testing.T, dir string) {
			appendTo(t, filepath.Join(dir, "bin", "tetral-extra"), "#!/bin/sh\n")
		}, "bin/tetral-extra is not named by the manifest"},
		"a program of another build under the right checksum": {func(t *testing.T, dir string) {
			other := filepath.Join(dir, "bin", "tetral-agent-runtime")
			content := []byte("#!/bin/sh\necho v1.2.2\n")
			if err := os.WriteFile(other, content, 0o750); err != nil { //nolint:gosec
				t.Fatal(err)
			}
			sum := sha256.Sum256(content)
			rewriteManifest(t, dir, func(m *release.Manifest) {
				for i := range m.Files {
					if m.Files[i].Path == "bin/tetral-agent-runtime" {
						m.Files[i].SHA256, m.Files[i].Size = hex.EncodeToString(sum[:]), int64(len(content))
					}
				}
			})
		}, `tetral-agent-runtime is of the version "v1.2.2"; the release is "v1.2.3"`},
		"a Gateway of another build under the right checksum": {func(t *testing.T, dir string) {
			other := filepath.Join(dir, "bin", "gateway.js")
			content := []byte("console.log(\"dev\");\n")
			if err := os.WriteFile(other, content, 0o640); err != nil { //nolint:gosec
				t.Fatal(err)
			}
			sum := sha256.Sum256(content)
			rewriteManifest(t, dir, func(m *release.Manifest) {
				for i := range m.Files {
					if m.Files[i].Path == "bin/gateway.js" {
						m.Files[i].SHA256, m.Files[i].Size = hex.EncodeToString(sum[:]), int64(len(content))
					}
				}
			})
		}, `gateway is of the version "dev"; the release is "v1.2.3"`},
		"a manifest that drops a program": {func(t *testing.T, dir string) {
			rewriteManifest(t, dir, func(m *release.Manifest) { m.Programs = m.Programs[1:] })
		}, "the manifest names no program tetral-entry at bin/tetral-entry"},
		"a manifest of a working tree's version": {func(t *testing.T, dir string) {
			rewriteManifest(t, dir, func(m *release.Manifest) { m.Version = "dev" })
		}, `the version "dev" marks a build of a working tree`},
		"a manifest for another Bun": {func(t *testing.T, dir string) {
			rewriteManifest(t, dir, func(m *release.Manifest) { m.Requires["bun"] = "9.9.9" })
		}, `the manifest requires Bun "9.9.9"`},
		"checksums that were edited": {func(t *testing.T, dir string) {
			appendTo(t, filepath.Join(dir, release.ChecksumsFile), "0000  bin/another\n")
		}, "checksums.txt does not hold the checksums"},
		"no manifest": {func(t *testing.T, dir string) {
			remove(t, filepath.Join(dir, release.ManifestFile))
		}, "the installation holds no MANIFEST.json"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := packed(t)
			broken.change(t, dir)
			_, problems := release.Verify(t.Context(), dir)
			if joined := strings.Join(problems, "\n"); !strings.Contains(joined, broken.want) {
				t.Fatalf("the problems of %s are %q; want one holding %q", name, joined, broken.want)
			}
		})
	}
}

func TestAReleaseIsPackedOnlyUnderAReleaseVersionWithEveryProgramAndItsArchiveIsTheSameBytesEachTime(t *testing.T) {
	t.Parallel()
	for _, version := range []string{"", "dev", "local", "LOCAL", "v1.2.3-dirty", "v1.2.3-test", "v1 2", "v1/2", strings.Repeat("9", 65)} {
		if _, err := release.Pack(staged(t, version), version, "linux/amd64", release.CLIVersions{}); err == nil {
			t.Fatalf("a release was packed under the version %q", version)
		}
	}
	for _, version := range []string{"v1.2.3", "v1.2.3-rc.1", "0cc73fde4", "v1.0.0-4-g0cc73fde4"} {
		if err := release.ValidVersion(version); err != nil {
			t.Fatalf("the version %q is refused: %v", version, err)
		}
	}
	short := staged(t, built)
	remove(t, filepath.Join(short, "bin", "tetral-script-host"))
	if _, err := release.Pack(short, built, "linux/amd64", release.CLIVersions{}); err == nil || !strings.Contains(err.Error(), "bin/tetral-script-host") {
		t.Fatalf("a release without the Script Host was packed: %v", err)
	}

	dir := packed(t)
	var first, second bytes.Buffer
	if err := release.Archive(dir, "tetral-engine-"+built, &first); err != nil {
		t.Fatal(err)
	}
	at := filepath.Join(dir, "bin", "tetral-entry")
	info, err := os.Stat(at)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(at, info.ModTime().Add(-48*60*60*1e9), info.ModTime().Add(-48*60*60*1e9)); err != nil {
		t.Fatal(err)
	}
	if err := release.Archive(dir, "tetral-engine-"+built, &second); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first.Bytes(), second.Bytes()) || first.Len() == 0 {
		t.Fatalf("two archives of one release differ: %d and %d bytes", first.Len(), second.Len())
	}
}

func appendTo(t *testing.T, path, text string) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o750) //nolint:gosec
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteString(text); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
}

func remove(t *testing.T, path string) {
	t.Helper()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
}
