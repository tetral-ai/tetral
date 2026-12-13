package release

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

const (
	ManifestFile  = "MANIFEST.json"
	ChecksumsFile = "checksums.txt"
	BunVersion    = "1.4.5"
	versionFlag   = "--version"
	answerLimit   = 10 * time.Second
)

type Manifest struct {
	Name     string            `json:"name"`
	Version  string            `json:"version"`
	Platform string            `json:"platform"`
	Requires map[string]string `json:"requires"`
	CLI      CLIVersions       `json:"cli"`
	Programs []Program         `json:"programs"`
	Files    []File            `json:"files"`
}

type CLIVersions struct {
	Minimum     string `json:"minimum"`
	Recommended string `json:"recommended"`
}

type Program struct {
	Name     string   `json:"name"`
	Path     string   `json:"path"`
	Kind     string   `json:"kind"`
	RunsOn   string   `json:"runs_on,omitempty"`
	Stamped  bool     `json:"stamped"`
	Commands []string `json:"commands,omitempty"`
}

type File struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

func Programs() []Program {
	return []Program{
		{Name: "tetral-entry", Path: "bin/tetral-entry", Kind: "service", Stamped: true},
		{Name: "tetral-agent-controller", Path: "bin/tetral-agent-controller", Kind: "service", Stamped: true},
		{Name: "tetral-agent-runtime", Path: "bin/tetral-agent-runtime", Kind: "service", Stamped: true},
		{Name: "tetral-script-host", Path: "bin/tetral-script-host", Kind: "service", Stamped: true},
		{Name: "gateway", Path: "bin/gateway.js", Kind: "service", RunsOn: "bun", Stamped: true},
		{Name: "codex-code-mode-host", Path: "bin/codex-code-mode-host", Kind: "companion"},
		{Name: "tetral-server", Path: "bin/tetral-server", Kind: "operator", Stamped: true, Commands: OperatorCommands()},
		{Name: "tetral-auth-policy", Path: "bin/tetral-auth-policy", Kind: "operator", Stamped: true},
	}
}

func OperatorCommands() []string {
	return []string{
		"init", "migrate", "start", "stop", "status", "exec",
		"workspace create", "workspace list",
		"api-key create", "api-key list", "api-key revoke",
		"provider-key add",
		"export",
		"verify-install", "verify-restore",
	}
}

var versionShape = regexp.MustCompile(`^[0-9A-Za-z][0-9A-Za-z._+-]{0,63}$`)

func ValidVersion(version string) error {
	lowered := strings.ToLower(version)
	switch {
	case !versionShape.MatchString(version):
		return fmt.Errorf("the version %q is not a release name: one to 64 letters, digits, dots, pluses, dashes and underscores", version)
	case lowered == "dev" || lowered == "local":
		return fmt.Errorf("the version %q marks a build of a working tree, not a release", version)
	case strings.Contains(lowered, "dirty") || strings.Contains(lowered, "test"):
		return fmt.Errorf("the version %q marks a changed tree or a test build, not a release", version)
	}
	return nil
}

func digest(path string) (string, int64, error) {
	file, err := os.Open(path) //nolint:gosec
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = file.Close() }()
	hash := sha256.New()
	size, err := io.Copy(hash, file)
	return hex.EncodeToString(hash.Sum(nil)), size, err
}

func listed(dir string) ([]string, error) {
	var paths []string
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		if entry.IsDir() || relative == ManifestFile || relative == ChecksumsFile {
			return nil
		}
		if !entry.Type().IsRegular() {
			return fmt.Errorf("%s is not a regular file", relative)
		}
		paths = append(paths, filepath.ToSlash(relative))
		return nil
	})
	slices.Sort(paths)
	return paths, err
}

func Pack(dir, version, platform string, cli CLIVersions) (Manifest, error) {
	if err := ValidVersion(version); err != nil {
		return Manifest{}, err
	}
	manifest := Manifest{Name: "tetral-engine", Version: version, Platform: platform, Requires: map[string]string{"bun": BunVersion}, CLI: cli, Programs: Programs()}
	paths, err := listed(dir)
	if err != nil {
		return Manifest{}, err
	}
	for _, program := range manifest.Programs {
		if !slices.Contains(paths, program.Path) {
			return Manifest{}, fmt.Errorf("the release holds no %s", program.Path)
		}
	}
	for _, path := range paths {
		sum, size, err := digest(filepath.Join(dir, filepath.FromSlash(path)))
		if err != nil {
			return Manifest{}, err
		}
		manifest.Files = append(manifest.Files, File{Path: path, SHA256: sum, Size: size})
	}
	encoded, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return Manifest{}, err
	}
	encoded = append(encoded, '\n')
	if err := os.WriteFile(filepath.Join(dir, ManifestFile), encoded, 0o644); err != nil { //nolint:gosec
		return Manifest{}, err
	}
	var sums strings.Builder
	for _, file := range manifest.Files {
		fmt.Fprintf(&sums, "%s  %s\n", file.SHA256, file.Path)
	}
	manifestSum := sha256.Sum256(encoded)
	fmt.Fprintf(&sums, "%s  %s\n", hex.EncodeToString(manifestSum[:]), ManifestFile)
	return manifest, os.WriteFile(filepath.Join(dir, ChecksumsFile), []byte(sums.String()), 0o644) //nolint:gosec
}

func Archive(dir, name string, out io.Writer) error {
	paths, err := listed(dir)
	if err != nil {
		return err
	}
	paths = append(paths, ChecksumsFile, ManifestFile)
	slices.Sort(paths)
	compressed, err := gzip.NewWriterLevel(out, gzip.BestCompression)
	if err != nil {
		return err
	}
	archive := tar.NewWriter(compressed)
	for _, path := range paths {
		full := filepath.Join(dir, filepath.FromSlash(path))
		info, err := os.Stat(full)
		if err != nil {
			return err
		}
		mode := int64(0o644)
		if info.Mode()&0o111 != 0 {
			mode = 0o755
		}
		if err := archive.WriteHeader(&tar.Header{Name: name + "/" + path, Mode: mode, Size: info.Size(), Typeflag: tar.TypeReg, Format: tar.FormatPAX}); err != nil {
			return err
		}
		file, err := os.Open(full) //nolint:gosec
		if err != nil {
			return err
		}
		_, err = io.Copy(archive, file)
		_ = file.Close()
		if err != nil {
			return err
		}
	}
	if err := archive.Close(); err != nil {
		return err
	}
	return compressed.Close()
}

func answered(ctx context.Context, dir string, program Program) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, answerLimit)
	defer cancel()
	path := filepath.Join(dir, filepath.FromSlash(program.Path))
	command := exec.CommandContext(ctx, path, versionFlag) //nolint:gosec
	if program.RunsOn != "" {
		command = exec.CommandContext(ctx, program.RunsOn, path, versionFlag) //nolint:gosec
	}
	command.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME")}
	output, err := command.Output()
	return strings.TrimSpace(string(output)), err
}

func Verify(ctx context.Context, dir string) (Manifest, []string) {
	var manifest Manifest
	encoded, err := os.ReadFile(filepath.Join(dir, ManifestFile)) //nolint:gosec
	if err != nil {
		return manifest, []string{"the installation holds no " + ManifestFile}
	}
	if err := json.Unmarshal(encoded, &manifest); err != nil {
		return manifest, []string{ManifestFile + " cannot be read"}
	}
	var problems []string
	note := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }
	if err := ValidVersion(manifest.Version); err != nil {
		note("%v", err)
	}

	named := map[string]File{}
	for _, file := range manifest.Files {
		named[file.Path] = file
	}
	present, err := listed(dir)
	if err != nil {
		note("the installation cannot be listed: %v", err)
	}
	for _, path := range present {
		if _, known := named[path]; !known {
			note("%s is not named by the manifest", path)
		}
	}
	for _, file := range manifest.Files {
		sum, size, err := digest(filepath.Join(dir, filepath.FromSlash(file.Path)))
		switch {
		case errors.Is(err, fs.ErrNotExist):
			note("%s is missing", file.Path)
		case err != nil:
			note("%s cannot be read", file.Path)
		case sum != file.SHA256 || size != file.Size:
			note("%s differs from the manifest: sha256 %s of %d bytes, want %s of %d", file.Path, sum, size, file.SHA256, file.Size)
		}
	}

	var sums strings.Builder
	for _, file := range manifest.Files {
		fmt.Fprintf(&sums, "%s  %s\n", file.SHA256, file.Path)
	}
	manifestSum := sha256.Sum256(encoded)
	fmt.Fprintf(&sums, "%s  %s\n", hex.EncodeToString(manifestSum[:]), ManifestFile)
	if held, err := os.ReadFile(filepath.Join(dir, ChecksumsFile)); err != nil || !bytes.Equal(held, []byte(sums.String())) { //nolint:gosec
		note("%s does not hold the checksums of the manifest and its files", ChecksumsFile)
	}

	declared := map[string]Program{}
	for _, program := range manifest.Programs {
		declared[program.Name] = program
	}
	for _, needed := range Programs() {
		program, ok := declared[needed.Name]
		if !ok || program.Path != needed.Path {
			note("the manifest names no program %s at %s", needed.Name, needed.Path)
			continue
		}
		if _, known := named[program.Path]; !known {
			note("the manifest lists no file for the program %s", program.Name)
			continue
		}
		if !needed.Stamped {
			continue
		}
		if got, err := answered(ctx, dir, program); err != nil {
			note("%s did not answer %s: %v", program.Name, versionFlag, err)
		} else if got != manifest.Version {
			note("%s is of the version %q; the release is %q", program.Name, got, manifest.Version)
		}
	}

	if want := manifest.Requires["bun"]; want != BunVersion {
		note("the manifest requires Bun %q; this version runs on %s", want, BunVersion)
	} else {
		bunCtx, cancel := context.WithTimeout(ctx, answerLimit)
		output, err := exec.CommandContext(bunCtx, "bun", versionFlag).Output()
		cancel()
		if got := strings.TrimSpace(string(output)); err != nil {
			note("Bun %s is required and no bun answers on PATH", want)
		} else if got != want {
			note("Bun %s is required; the bun on PATH is %s", want, got)
		}
	}
	return manifest, problems
}
