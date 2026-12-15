package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/api"
)

const (
	passed  = 0
	broken  = 1
	unknown = 2
)

var commit = regexp.MustCompile(`^[0-9a-f]{40}([0-9a-f]{24})?$`)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, out, problems io.Writer) int {
	flags := flag.NewFlagSet("breaking", flag.ContinueOnError)
	flags.SetOutput(problems)
	base := flags.String("base-commit", "", "the full hash of the commit the change is compared with")
	repository := flags.String("repository", ".", "the checkout that holds the changed API file")
	remote := flags.String("remote", "origin", "the remote the base commit is fetched from when the checkout does not hold it")
	if err := flags.Parse(args); err != nil {
		return unknown
	}
	if flags.NArg() != 0 || !commit.MatchString(*base) {
		_, _ = fmt.Fprintf(problems, "the comparison base must be named by -base-commit as the full hash of a commit; got %q\n", *base)
		return unknown
	}
	before, err := baseFile(*repository, *remote, *base)
	if err != nil {
		_, _ = fmt.Fprintf(problems, "the API file of the comparison base %s could not be read, so nothing was compared: %v\n", *base, err)
		return unknown
	}
	after, err := os.ReadFile(filepath.Join(*repository, "api", api.File)) //nolint:gosec
	if err != nil {
		_, _ = fmt.Fprintf(problems, "the changed API file could not be read: %v\n", err)
		return unknown
	}
	approvals, err := os.ReadFile(filepath.Join(*repository, "api", api.ApprovedTransitions)) //nolint:gosec
	if err != nil {
		_, _ = fmt.Fprintf(problems, "the list of approved transitions could not be read: %v\n", err)
		return unknown
	}
	reason, approved, err := api.ApprovedTransition(approvals, before, after)
	if err != nil {
		_, _ = fmt.Fprintln(problems, err)
		return unknown
	}
	changes, err := api.BreakingChanges(before, after)
	if err != nil {
		_, _ = fmt.Fprintln(problems, err)
		return unknown
	}
	switch {
	case len(changes) == 0:
		_, _ = fmt.Fprintf(out, "the API file breaks nothing of the file at %s\n", *base)
		return passed
	case approved:
		_, _ = fmt.Fprintf(out, "the API file differs from the file at %s in %d places that may break a client; this exact transition is approved: %s\n", *base, len(changes), reason)
		return passed
	}
	for _, change := range changes {
		_, _ = fmt.Fprintln(out, change)
	}
	_, _ = fmt.Fprintf(out, "%d changes of the API file may break a client of the file at %s and no approved transition names this pair: from_sha256 %s, to_sha256 %s\n",
		len(changes), *base, api.FileDigest(before), api.FileDigest(after))
	return broken
}

func baseFile(repository, remote, base string) ([]byte, error) {
	if _, err := git(repository, "cat-file", "-e", base+"^{commit}"); err != nil {
		if _, err := git(repository, "fetch", "--no-tags", "--depth=1", remote, base); err != nil {
			return nil, fmt.Errorf("the checkout does not hold the commit and it could not be fetched from %s: %w", remote, err)
		}
	}
	return git(repository, "show", base+":api/"+api.File)
}

func git(repository string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	command := exec.CommandContext(ctx, "git", append([]string{"-C", repository}, args...)...) //nolint:gosec
	command.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	var out, problems bytes.Buffer
	command.Stdout, command.Stderr = &out, &problems
	if err := command.Run(); err != nil {
		return nil, fmt.Errorf("git %s: %w: %s", args[0], err, strings.TrimSpace(problems.String()))
	}
	return out.Bytes(), nil
}
