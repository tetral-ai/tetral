package blob_test

import (
	"bufio"
	"context"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/stagedfile"
)

const stagingChild = "TETRAL_BLOB_TEST_STAGING_ROOT"

func stagedIn(t *testing.T, root string) []string {
	t.Helper()
	var found []string
	if err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() && strings.HasPrefix(entry.Name(), ".put-") {
			found = append(found, filepath.Base(filepath.Dir(path)))
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return found
}

func putHeldHalfway(store *blob.FolderBlobStore, key string) (finish func() error) {
	reader, writer := io.Pipe()
	done := make(chan error, 1)
	go func() { done <- store.Put(context.Background(), key, reader, 12) }()
	_, _ = writer.Write([]byte("first"))
	_, _ = writer.Write([]byte(" "))
	return func() error {
		_, _ = writer.Write([]byte("second"))
		_ = writer.Close()
		return <-done
	}
}

func TestACleanupRemovesTheStagedFileAKilledProcessLeftOnceItIsAnHourOldAndNeverOneAPutStillHolds(t *testing.T) {
	t.Parallel()
	if root := os.Getenv(stagingChild); root != "" {
		store, err := blob.NewFolderBlobStore(root)
		if err != nil {
			t.Fatal(err)
		}
		putHeldHalfway(store, "killed/object")
		_, _ = os.Stdout.WriteString("staged\n")
		select {}
	}
	root := t.TempDir()
	store, err := blob.NewFolderBlobStore(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), "stored/object", strings.NewReader("whole"), 5); err != nil {
		t.Fatal(err)
	}
	child := exec.Command(os.Args[0], "-test.run", "^"+t.Name()+"$", "-test.count=1") //nolint:gosec
	child.Env = append(os.Environ(), stagingChild+"="+root)
	output, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(output).ReadString('\n')
	if err != nil || line != "staged\n" {
		_ = child.Process.Kill()
		t.Fatalf("the other process reported %q (%v); want it to stage its object", line, err)
	}
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = child.Wait()
	finish := putHeldHalfway(store, "live/object")
	if got := stagedIn(t, root); len(got) != 2 {
		t.Fatalf("the staged files are in %v; want one of the killed process and one of the put in flight", got)
	}

	if removed, err := store.RemoveAbandonedStaging(time.Now().Add(stagedfile.Grace - time.Minute)); err != nil || removed != 0 {
		t.Fatalf("a cleanup before the hour removed %d staged files (%v); want none", removed, err)
	}
	late := time.Now().Add(2 * stagedfile.Grace)
	if removed, err := store.RemoveAbandonedStaging(late); err != nil || removed != 1 {
		t.Fatalf("a cleanup after the hour removed %d staged files (%v); want the one the killed process left", removed, err)
	}
	if got := stagedIn(t, root); len(got) != 1 || got[0] != "live" {
		t.Fatalf("after the cleanup the staged files are in %v; want only the put in flight", got)
	}
	if err := finish(); err != nil {
		t.Fatalf("the put that was in flight during the cleanup: %v", err)
	}
	for key, want := range map[string]string{"live/object": "first second", "stored/object": "whole"} {
		body, err := store.Get(t.Context(), key)
		if err != nil {
			t.Fatalf("read %s after the cleanup: %v", key, err)
		}
		data, err := io.ReadAll(body)
		_ = body.Close()
		if err != nil || string(data) != want {
			t.Fatalf("%s reads as %q (%v) after the cleanup; want %q", key, data, err, want)
		}
	}
	if removed, err := store.RemoveAbandonedStaging(late); err != nil || removed != 0 || len(stagedIn(t, root)) != 0 {
		t.Fatalf("a second cleanup removed %d (%v) and left %v; want nothing to remove and nothing staged", removed, err, stagedIn(t, root))
	}
	if _, err := store.Get(t.Context(), "killed/object"); err == nil {
		t.Fatal("the object the killed process never finished is stored")
	}
}
