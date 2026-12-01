package integration

import (
	"context"
	"database/sql"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
)

type residentCleanupWork struct {
	t      *testing.T
	admin  *sql.DB
	blobs  *blob.FolderBlobStore
	output *lockedBuffer
}

func (w residentCleanupWork) seed(name string) {
	w.t.Helper()
	key := "drives/default/drive_" + name + "/object"
	for _, statement := range []string{
		`INSERT INTO session_event_idempotency_keys (workspace_id, session_id, idempotency_key_digest, canonical_request_hash, response_events_json, created_at, updated_at)
			VALUES ('default', 'sesn_resident', convert_to('` + name + `', 'UTF8'), '\x00', '[]', clock_timestamp() - interval '25 hours', clock_timestamp() - interval '25 hours')`,
		`INSERT INTO drives(workspace_id, drive_id, deleted_at) VALUES ('default', 'drive_` + name + `', clock_timestamp())`,
		`INSERT INTO drive_blob_cleanup(workspace_id, blob_key, delete_after) VALUES ('default', '` + key + `', clock_timestamp())`,
	} {
		if _, err := w.admin.Exec(statement); err != nil {
			w.t.Fatalf("seed %s: %v", name, err)
		}
	}
	if err := w.blobs.Put(context.Background(), key, strings.NewReader(name), int64(len(name))); err != nil {
		w.t.Fatal(err)
	}
}

func (w residentCleanupWork) left(name string) (receipt, drive bool) {
	w.t.Helper()
	var receipts, drives int
	if err := w.admin.QueryRow(`SELECT count(*) FROM session_event_idempotency_keys WHERE idempotency_key_digest = convert_to($1, 'UTF8')`, name).Scan(&receipts); err != nil {
		w.t.Fatal(err)
	}
	if err := w.admin.QueryRow(`SELECT (SELECT count(*) FROM drives WHERE drive_id = 'drive_' || $1) + (SELECT count(*) FROM drive_blob_cleanup WHERE blob_key = 'drives/default/drive_' || $1 || '/object')`, name).Scan(&drives); err != nil {
		w.t.Fatal(err)
	}
	_, err := w.blobs.HeadObject(context.Background(), "drives/default/drive_"+name+"/object")
	return receipts != 0, drives != 0 || err == nil
}

func (w residentCleanupWork) cleaned(name string, limit time.Duration) {
	w.t.Helper()
	deadline := time.Now().Add(limit)
	for {
		receipt, drive := w.left(name)
		if !receipt && !drive {
			return
		}
		if time.Now().After(deadline) {
			w.t.Fatalf("the %s work within %s: receipt left %t, drive left %t; records %v", name, limit, receipt, drive, recordNames(w.output.String()))
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func recordNames(output string) []string {
	var names []string
	for _, line := range strings.Split(output, "\n") {
		if _, rest, ok := strings.Cut(line, `"msg":"`); ok {
			name, _, _ := strings.Cut(rest, `"`)
			names = append(names, name)
		}
	}
	return names
}

func TestResidentCleanupCleansWorkSeededAfterItsFirstPassesOnItsOwnTicks(t *testing.T) {
	bin := engineBin(t)
	admin := storagetest.NewPostgreSQLAdminDB(t)
	folder := filepath.Join(t.TempDir(), "objects")
	blobs, err := blob.NewFolderBlobStore(folder)
	if err != nil {
		t.Fatal(err)
	}
	work := residentCleanupWork{t: t, admin: admin, blobs: blobs, output: &lockedBuffer{}}
	for _, statement := range []string{
		`INSERT INTO workspaces (id, type, name, created_at) VALUES ('default', 'workspace', 'default', now()) ON CONFLICT DO NOTHING`,
		`INSERT INTO agents (workspace_id, id, name, version, created_at, updated_at) VALUES ('default', 'agent_resident', 'agent_resident', 1, now(), now())`,
		`INSERT INTO agent_versions (workspace_id, id, agent_id, version, config_json, config_hash, created_at) VALUES ('default', 'agv_resident', 'agent_resident', 1, '{}', 'agv_resident', now())`,
		`INSERT INTO sessions (workspace_id, id, main_thread_id, type, status, lifecycle_state, agent_id, agent_version, created_at, updated_at)
			VALUES ('default', 'sesn_resident', 'thr_resident', 'session', 'idle', 'active', 'agent_resident', 1, now(), now())`,
		`INSERT INTO session_threads (workspace_id, id, session_id, role, visibility, status, created_at, last_active_at, updated_at)
			VALUES ('default', 'thr_resident', 'sesn_resident', 'main', 'public', 'idle', now(), now(), now())`,
	} {
		if _, err := admin.Exec(statement); err != nil {
			t.Fatalf("seed the session: %v", err)
		}
	}
	work.seed("before_start")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	cmd := exec.Command(filepath.Join(bin, "tetral-cleanup")) //nolint:gosec
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"TETRAL_DATABASE_URL=" + storagetest.RuntimeDatabaseURL(t, storagetest.OpenRuntimeRoleDBWithTracer(t, admin, nil)),
		"TETRAL_BLOB_DIRECTORY=" + folder,
		"TETRAL_CLEANUP_HTTP_ADDR=" + address,
		"TETRAL_CLEANUP_INTERVAL=300ms",
		"TETRAL_CLEANUP_DRIVES_INTERVAL=1s",
	}
	cmd.Stdout, cmd.Stderr = work.output, work.output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		_ = cmd.Wait()
	})

	work.cleaned("before_start", 20*time.Second)
	passesAtSeed := strings.Count(work.output.String(), `"msg":"cleanup.claim_due.completed"`)
	work.seed("after_start")
	work.cleaned("after_start", 20*time.Second)
	if passes := strings.Count(work.output.String(), `"msg":"cleanup.claim_due.completed"`); passes <= passesAtSeed {
		t.Fatalf("ordinary passes when the second work was seeded %d, after it was cleaned %d; want a later pass", passesAtSeed, passes)
	}
}
