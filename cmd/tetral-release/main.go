package main

import (
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"

	"github.com/tetral-ai/tetral/internal/release"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "tetral-release: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("tetral-release", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	stage := flags.String("stage", "", "")
	version := flags.String("version", "", "")
	minimum := flags.String("cli-minimum", "", "")
	recommended := flags.String("cli-recommended", "", "")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 || *stage == "" {
		return fmt.Errorf("usage: tetral-release --stage DIR --version VERSION --cli-minimum V --cli-recommended V")
	}
	if *minimum == "" || *recommended == "" {
		return fmt.Errorf("a release names the lowest CLI version it serves and the one it recommends")
	}
	dir, err := filepath.Abs(*stage)
	if err != nil {
		return err
	}
	platform := runtime.GOOS + "/" + runtime.GOARCH
	manifest, err := release.Pack(dir, *version, platform, release.CLIVersions{Minimum: *minimum, Recommended: *recommended})
	if err != nil {
		return err
	}
	name := "tetral-engine-" + manifest.Version + "-" + runtime.GOOS + "-" + runtime.GOARCH
	target := filepath.Join(filepath.Dir(dir), name+".tar.gz")
	file, err := os.Create(target) //nolint:gosec
	if err != nil {
		return err
	}
	hash := sha256.New()
	if err := release.Archive(dir, name, io.MultiWriter(file, hash)); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "%s  %s\n%d files, %d programs, version %s, %s\n", hex.EncodeToString(hash.Sum(nil)), target, len(manifest.Files), len(manifest.Programs), manifest.Version, platform)
	return err
}
