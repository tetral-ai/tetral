package drive_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/blob/blobtest"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/drive"
	"github.com/tetral-ai/tetral/internal/stagedfile"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
)

func TestACleanupRemovesTheUploadAndTheArchiveAnEarlierProcessLeftOnceAnHourOldAndNeverAnArchiveStillHeld(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	service, err := drive.NewService(dbconnect.NewClientForTesting(storagetest.NewPostgreSQLDB(t)), blobtest.NewFakeBlobStore(), data)
	if err != nil {
		t.Fatal(err)
	}
	stage := filepath.Join(data, "drive-upload-stage")
	for _, name := range []string{"upload-left", "skill-left", "kept-by-another-owner"} {
		if err := os.WriteFile(filepath.Join(stage, name), []byte("left"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	held, err := service.StageSkillArchive(strings.NewReader("an archive still in use"))
	if err != nil {
		t.Fatal(err)
	}
	names := func() string {
		t.Helper()
		entries, err := os.ReadDir(stage)
		if err != nil {
			t.Fatal(err)
		}
		var all []string
		for _, entry := range entries {
			name := entry.Name()
			if strings.HasPrefix(name, "skill-") && name != "skill-left" {
				name = "skill-held"
			}
			all = append(all, name)
		}
		return strings.Join(all, " ")
	}
	if removed, err := service.RemoveAbandonedStaging(time.Now().Add(stagedfile.Grace - time.Minute)); err != nil || removed != 0 {
		t.Fatalf("a cleanup before the hour removed %d staged files (%v); want none", removed, err)
	}
	late := time.Now().Add(2 * stagedfile.Grace)
	if removed, err := service.RemoveAbandonedStaging(late); err != nil || removed != 2 || names() != "kept-by-another-owner skill-held" {
		t.Fatalf("a cleanup after the hour removed %d staged files (%v) and left %q; want the two an earlier process left removed and the held archive and the other owner's file kept", removed, err, names())
	}
	held.Remove()
	if removed, err := service.RemoveAbandonedStaging(late); err != nil || removed != 0 || names() != "kept-by-another-owner" {
		t.Fatalf("after the archive was released a cleanup removed %d (%v) and left %q; want nothing more to remove", removed, err, names())
	}
}
