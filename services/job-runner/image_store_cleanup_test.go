package jobrunner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/blob/blobtest"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/imagestore"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func TestSessionDeleteCleanupReleasesOnlyUnsharedAttachmentBytes(t *testing.T) {
	_, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		deleted = "sesn_delete_attachments"
		kept    = "sesn_keep_attachments"
	)
	for _, session := range []string{deleted, kept} {
		sessionfixture.SeedBridgeAPISession(t, admin, "default", session, "thr_"+session)
	}
	blobs := cleanupMinIO(t)
	roles := storagetest.OpenRuntimeRoleDBWithTracer(t, admin, nil)
	writer := dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, roles, nil))
	upload := func(data string) imagestore.Uploaded {
		t.Helper()
		upload, err := imagestore.Upload(context.Background(), writer, blobs, workspace.DefaultID, "image/png", []byte(data))
		if err != nil {
			t.Fatal(err)
		}
		return upload
	}
	for _, attachment := range []struct{ session, data string }{{deleted, "only deleted"}, {deleted, "shared"}, {kept, "shared"}, {deleted, "uploaded again"}} {
		uploaded := upload(attachment.data)
		if err := writer.WithWorkspaceTx(context.Background(), "default", "test.store_attachment", func(tx *dbconnect.Tx) error {
			_, err := imagestore.Store(context.Background(), tx, workspace.DefaultID, uploaded, attachment.session, "thr_"+attachment.session)
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	upload("uploaded again")

	store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, roles, nil)))
	store.AttachmentBlobStore = blobs
	if err := session.NewPostgreSQLSessionStore(dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, roles, nil))).WithWorkspaceTx(context.Background(), workspace.DefaultID, func(tx session.Transaction) error {
		return tx.DeleteSession(context.Background(), deleted)
	}); err != nil {
		t.Fatalf("delete the Session: %v", err)
	}
	var cleanupID string
	if err := admin.QueryRow(`SELECT delete_cleanup_id FROM sessions WHERE workspace_id='default' AND id=$1`, deleted).Scan(&cleanupID); err != nil {
		t.Fatal(err)
	}
	result, err := store.finalizeSessionDeleteCleanup(context.Background(), leasedQueueJob(t, admin, queue.FormatSessionDeleteCleanupDedupeKey(workspace.DefaultID, deleted, cleanupID)))
	if err != nil || result.Status != RuntimeDeliveryAccepted {
		t.Fatalf("cleanup = %+v, %v; want accepted", result, err)
	}
	var deletedRows, keptRows int
	if err := admin.QueryRow(`SELECT count(*) FILTER (WHERE session_id=$1), count(*) FILTER (WHERE session_id=$2) FROM session_attachments`, deleted, kept).Scan(&deletedRows, &keptRows); err != nil {
		t.Fatal(err)
	}
	if deletedRows != 0 || keptRows != 1 || cleanupBlobExists(t, blobs, "only deleted") || !cleanupBlobExists(t, blobs, "shared") || !cleanupBlobExists(t, blobs, "uploaded again") {
		t.Fatalf("after the cleanup: %d rows of the deleted Session, %d of the other; unshared bytes stored %v, shared %v, uploaded again %v; want 0, 1, false, true, true",
			deletedRows, keptRows, cleanupBlobExists(t, blobs, "only deleted"), cleanupBlobExists(t, blobs, "shared"), cleanupBlobExists(t, blobs, "uploaded again"))
	}
}

func cleanupBlobExists(t *testing.T, blobs blob.BlobStore, data string) bool {
	t.Helper()
	sum := sha256.Sum256([]byte(data))
	_, err := blobs.HeadObject(context.Background(), "attachments/default/"+hex.EncodeToString(sum[:]))
	var notFound *blob.NotFoundError
	if errors.As(err, &notFound) {
		return false
	}
	if err != nil {
		t.Fatal(err)
	}
	return true
}

func cleanupMinIO(t *testing.T) *blob.S3BlobStore {
	t.Helper()
	endpoint := os.Getenv("TETRAL_TEST_MINIO_ENDPOINT")
	if endpoint == "" {
		t.Fatal("TETRAL_TEST_MINIO_ENDPOINT is required")
	}
	cfg := blob.Config{Endpoint: endpoint, Region: os.Getenv("TETRAL_TEST_MINIO_REGION"), Bucket: fmt.Sprintf("cleanup-images-%d", time.Now().UnixNano()),
		AccessKey: os.Getenv("TETRAL_TEST_MINIO_ACCESS_KEY"), SecretKey: os.Getenv("TETRAL_TEST_MINIO_SECRET_KEY"), AllowInsecure: true, LocalTestMode: true}
	if err := blobtest.CreateBucket(context.Background(), http.DefaultClient, cfg); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := blobtest.DeleteBucketContents(context.Background(), http.DefaultClient, cfg); err != nil {
			t.Error(err)
		}
	})
	store, err := blob.NewS3BlobStore(context.Background(), &cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

type takingBlobStore struct {
	blob.BlobStore
	take func()
}

func (s *takingBlobStore) Delete(ctx context.Context, key string) error {
	if take := s.take; take != nil {
		s.take = nil
		take()
	}
	return s.BlobStore.Delete(ctx, key)
}

func TestSessionDeleteCleanupRemovesNoAttachmentRowAfterItsLeaseWasTakenAndTheHolderFinishes(t *testing.T) {
	_, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const deleted = "sesn_delete_attachments_taken"
	sessionfixture.SeedBridgeAPISession(t, admin, "default", deleted, "thr_"+deleted)
	blobs := cleanupMinIO(t)
	roles := storagetest.OpenRuntimeRoleDBWithTracer(t, admin, nil)
	writer := dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, roles, nil))
	for _, data := range []string{"first attachment", "second attachment"} {
		uploaded, err := imagestore.Upload(context.Background(), writer, blobs, workspace.DefaultID, "image/png", []byte(data))
		if err != nil {
			t.Fatal(err)
		}
		if err := writer.WithWorkspaceTx(context.Background(), "default", "test.store_attachment", func(tx *dbconnect.Tx) error {
			_, err := imagestore.Store(context.Background(), tx, workspace.DefaultID, uploaded, deleted, "thr_"+deleted)
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := session.NewPostgreSQLSessionStore(dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, roles, nil))).WithWorkspaceTx(context.Background(), workspace.DefaultID, func(tx session.Transaction) error {
		return tx.DeleteSession(context.Background(), deleted)
	}); err != nil {
		t.Fatalf("delete the Session: %v", err)
	}
	var cleanupID string
	if err := admin.QueryRow(`SELECT delete_cleanup_id FROM sessions WHERE workspace_id='default' AND id=$1`, deleted).Scan(&cleanupID); err != nil {
		t.Fatal(err)
	}
	former := leasedQueueJob(t, admin, queue.FormatSessionDeleteCleanupDedupeKey(workspace.DefaultID, deleted, cleanupID))
	holder := former
	holder.LeaseToken = "lease_of_the_holder"
	taking := &takingBlobStore{BlobStore: blobs}
	taking.take = func() {
		taken := make(chan error, 1)
		go func() {
			_, err := admin.Exec(`UPDATE queue_jobs SET lease_token=$2 WHERE id=$1`, former.JobID, holder.LeaseToken)
			taken <- err
		}()
		for deadline := time.Now().Add(10 * time.Second); ; {
			var waiting bool
			if err := admin.QueryRow(`SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE 'UPDATE queue_jobs SET lease_token%')`).Scan(&waiting); err != nil {
				t.Fatal(err)
			}
			if waiting {
				return
			}
			select {
			case err := <-taken:
				if err != nil {
					t.Fatal(err)
				}
				return
			default:
			}
			if time.Now().After(deadline) {
				t.Fatal("the takeover never waited for the former worker's transaction")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, roles, nil)))
	store.AttachmentBlobStore = taking
	rows := func() int {
		t.Helper()
		var count int
		if err := admin.QueryRow(`SELECT count(*) FROM session_attachments WHERE session_id=$1`, deleted).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count
	}
	formerResult, formerErr := store.finalizeSessionDeleteCleanup(context.Background(), former)
	afterFormer := rows()
	holderResult, holderErr := store.finalizeSessionDeleteCleanup(context.Background(), holder)
	got := fmt.Sprintf("former %s %v rows=%d; holder %s %v rows=%d first=%t second=%t", formerResult.Status, formerErr, afterFormer, holderResult.Status, holderErr, rows(),
		cleanupBlobExists(t, blobs, "first attachment"), cleanupBlobExists(t, blobs, "second attachment"))
	want := fmt.Sprintf("former %s <nil> rows=1; holder %s <nil> rows=0 first=false second=false", RuntimeDeliveryAuthorityLost, RuntimeDeliveryAccepted)
	if got != want {
		t.Fatalf("the delete job's attachment removal under a taken and a held lease = %s; want %s", got, want)
	}
}
