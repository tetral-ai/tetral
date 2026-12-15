package imagestore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/blob/blobtest"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/incharge"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func TestUploadsAndStoresRacingACollectionAllResolve(t *testing.T) {
	f := newUploadFixture(t)
	data := []byte("raced image bytes")
	expired := f.store(f.upload(data))
	f.exec(`UPDATE session_attachments SET created_at=clock_timestamp()-interval '2 minutes' WHERE attachment_id=$1`, expired.AttachmentID)

	references := make([]Reference, 51)
	first := f.upload(data)
	stored, commit := make(chan error, 1), make(chan struct{})
	release := sync.OnceFunc(func() { close(commit) })
	t.Cleanup(release)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := f.writer.WithWorkspaceTx(f.ctx, "default", "test.store_open", func(tx *dbconnect.Tx) error {
			var err error
			references[0], err = Store(f.ctx, tx, workspace.DefaultID, first, "sesn_race", "thr_race")
			stored <- err
			if err != nil {
				return err
			}
			<-commit
			return nil
		}); err != nil {
			t.Error(err)
		}
	}()
	if err := <-stored; err != nil {
		t.Fatal(err)
	}
	if result := f.collect(); result.Deleted != 1 || result.Failed != 0 {
		t.Fatalf("collection = %+v; want the one expired row deleted", result)
	}
	if !f.blobExists(data) {
		t.Fatal("the collection pass deleted the bytes an open Store's upload entry names")
	}
	release()
	wg.Wait()

	other := []byte("raced image bytes again")
	otherExpired := f.store(f.upload(other))
	f.exec(`UPDATE session_attachments SET created_at=clock_timestamp()-interval '2 minutes' WHERE attachment_id=$1`, otherExpired.AttachmentID)
	lock, err := f.admin.BeginTx(f.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lock.ExecContext(f.ctx, "SELECT pg_advisory_xact_lock($1, $2)", contentLockCategory, contentLockResource("default", contentHash(other))); err != nil {
		t.Fatal(err)
	}
	collected := make(chan CollectResult, 1)
	go func() {
		result, err := CollectExpired(f.ctx, f.collector, f.blobs, incharge.Controller{}.Limit(time.Minute), 100)
		if err != nil {
			t.Error(err)
		}
		collected <- result
	}()
	waitForLockWaiters(t, f.admin, 1)
	wg.Add(len(references) - 1)
	for i := 1; i < len(references); i++ {
		go func() {
			defer wg.Done()
			references[i] = f.store(f.upload(other))
		}()
	}
	waitForLockWaiters(t, f.admin, len(references))
	if entries := f.entries(); entries != 0 {
		t.Fatalf("%d upload entries recorded while the content's lock was held; want 0", entries)
	}
	if err := lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	if result := <-collected; result.Deleted != 1 || result.Failed != 0 {
		t.Fatalf("collection = %+v; want the other content's expired row deleted", result)
	}
	wg.Wait()
	for i, reference := range references {
		want := other
		if i == 0 {
			want = data
		}
		attachment, found := resolve(t, f.writer, f.blobs, "sesn_race", reference.AttachmentID)
		if !found || string(attachment.Data) != string(want) {
			t.Fatalf("attachment %s after the race: found %v, %q", reference.AttachmentID, found, attachment.Data)
		}
	}
}

func TestUncommittedUploadsAreCollectedAfterTheirCheck(t *testing.T) {
	f := newUploadFixture(t)
	orphan, shared := []byte("orphan bytes"), []byte("shared bytes")
	f.rolledBack(f.upload(orphan))
	kept := f.store(f.upload(shared))
	if entries := f.entries(); entries != 1 {
		t.Fatalf("upload entries after a rolled-back and a committed Store = %d; want 1", entries)
	}
	f.rolledBack(f.upload(shared))
	if result := f.collect(); result != (CollectResult{}) || f.entries() != 2 || !f.blobExists(orphan) || !f.blobExists(shared) {
		t.Fatalf("pass before check_after = %+v with %d entries; want nothing released and both blobs stored", result, f.entries())
	}
	f.exec(`UPDATE session_attachment_uploads SET check_after=clock_timestamp()-interval '1 second'`)
	if result := f.collect(); result != (CollectResult{}) || f.entries() != 0 || f.blobExists(orphan) || !f.blobExists(shared) {
		t.Fatalf("pass after check_after = %+v with %d entries, orphan bytes stored %v, shared %v; want no entry, only the shared bytes",
			result, f.entries(), f.blobExists(orphan), f.blobExists(shared))
	}
	if attachment, found := resolve(t, f.writer, f.blobs, "sesn_race", kept.AttachmentID); !found || string(attachment.Data) != string(shared) {
		t.Fatalf("the stored attachment after the pass: found %v, %q", found, attachment.Data)
	}
}

func TestAReleasedUploadLeavesNoEntryAndItsBytesStayOnlyWhileAnotherUploadOrAnAttachmentNamesThem(t *testing.T) {
	t.Parallel()
	f := newUploadFixture(t)
	alone, twice, stored := []byte("bytes of one upload"), []byte("bytes of two uploads"), []byte("bytes of an attachment")
	released := f.upload(alone)
	f.release(released)
	f.release(released)
	first, second := f.upload(twice), f.upload(twice)
	f.release(first)
	if f.entries() != 1 || f.blobExists(alone) || !f.blobExists(twice) {
		t.Fatalf("after the release of a lone upload and of one of two: %d entries, lone bytes stored %v, shared %v; want 1 entry and only the shared bytes",
			f.entries(), f.blobExists(alone), f.blobExists(twice))
	}
	f.release(second)
	kept := f.store(f.upload(stored))
	f.release(f.upload(stored))
	if f.entries() != 0 || f.blobExists(twice) || !f.blobExists(stored) {
		t.Fatalf("after the release of the last upload of its bytes and of one beside an attachment: %d entries, released bytes stored %v, the attachment's %v; want no entry and only the attachment's bytes",
			f.entries(), f.blobExists(twice), f.blobExists(stored))
	}
	if attachment, found := resolve(t, f.writer, f.blobs, "sesn_race", kept.AttachmentID); !found || string(attachment.Data) != string(stored) {
		t.Fatalf("the stored attachment after the releases: found %v, %q", found, attachment.Data)
	}
}

type uploadFixture struct {
	t         *testing.T
	ctx       context.Context
	admin     *sql.DB
	writer    *dbconnect.Client
	collector *dbconnect.Client
	blobs     *blob.S3BlobStore
}

func newUploadFixture(t *testing.T) *uploadFixture {
	t.Helper()
	_, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedRuntimeAPISession(t, admin, "default", "sesn_race", "thr_race")
	roles := storagetest.OpenRuntimeRoleDBWithTracer(t, admin, nil)

	writer := storagetest.OpenRuntimeRoleDBWithTracer(t, roles, nil)
	writer.SetMaxOpenConns(64)
	return &uploadFixture{t: t, ctx: context.Background(), admin: admin, writer: dbconnect.NewClientForTesting(writer),
		collector: dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, roles, nil)), blobs: minioStore(t)}
}

func (f *uploadFixture) upload(data []byte) Uploaded {
	f.t.Helper()
	return f.uploadOf("image/png", data, nil)
}

func (f *uploadFixture) uploadOf(mediaType string, data []byte, pdfPageCount *int32) Uploaded {
	f.t.Helper()
	upload, err := Upload(f.ctx, f.writer, f.blobs, workspace.DefaultID, mediaType, data, pdfPageCount)
	if err != nil {
		f.t.Error(err)
	}
	return upload
}

func (f *uploadFixture) storeRefused(upload Uploaded) string {
	f.t.Helper()
	err := f.writer.WithWorkspaceTx(f.ctx, "default", "test.store_refused", func(tx *dbconnect.Tx) error {
		_, err := Store(f.ctx, tx, workspace.DefaultID, upload, "sesn_race", "thr_race")
		return err
	})
	if err == nil {
		return "stored"
	}
	return err.Error()
}

func (f *uploadFixture) rowRefused(mediaType string, pdfPageCount any) string {
	f.t.Helper()
	_, err := f.admin.ExecContext(f.ctx, `INSERT INTO session_attachments (workspace_id,attachment_id,session_id,session_thread_id,media_type,size_bytes,content_sha256,pdf_page_count)
		VALUES ('default',$1,'sesn_race','thr_race',$2,1,$3,$4)`, id.New("att_"), mediaType, contentHash([]byte(mediaType)), pdfPageCount)
	var refused *pgconn.PgError
	if errors.As(err, &refused) {
		return refused.Code + " " + refused.ConstraintName
	}
	if err != nil {
		f.t.Fatal(err)
	}
	return "stored"
}

func TestAPDFIsStoredAndResolvedWithThePagesItWasUploadedWithAndEveryOtherAttachmentWithNone(t *testing.T) {
	f := newUploadFixture(t)
	pages := func(count int32) *int32 { return &count }
	type stored struct {
		MediaType string
		Pages     sql.NullInt32
	}
	type resolved struct {
		MediaType string
		Data      string
		Pages     sql.NullInt32
	}
	counted := func(count *int32) sql.NullInt32 {
		if count == nil {
			return sql.NullInt32{}
		}
		return sql.NullInt32{Int32: *count, Valid: true}
	}
	uploads := []Uploaded{
		f.uploadOf("application/pdf", []byte("a PDF of sixty pages"), pages(60)),
		f.uploadOf("application/pdf", []byte("a PDF of no pages"), pages(0)),
		f.uploadOf("image/png", []byte("an image"), nil),
		f.uploadOf("text/plain", []byte("a text document"), nil),
	}
	var rows []stored
	var answers []resolved
	for _, upload := range uploads {
		reference := f.store(upload)
		var row stored
		if err := f.admin.QueryRowContext(f.ctx, `SELECT media_type, pdf_page_count FROM session_attachments WHERE attachment_id=$1`, reference.AttachmentID).Scan(&row.MediaType, &row.Pages); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, row)
		attachment, found := resolve(t, f.writer, f.blobs, "sesn_race", reference.AttachmentID)
		if !found {
			t.Fatalf("the stored attachment %s of %s does not resolve", reference.AttachmentID, upload.MediaType)
		}
		answers = append(answers, resolved{attachment.MediaType, string(attachment.Data), counted(attachment.PDFPageCount)})
	}
	sixty, none, absent := sql.NullInt32{Int32: 60, Valid: true}, sql.NullInt32{Valid: true}, sql.NullInt32{}
	wantRows := []stored{{"application/pdf", sixty}, {"application/pdf", none}, {"image/png", absent}, {"text/plain", absent}}
	if !reflect.DeepEqual(rows, wantRows) {
		t.Fatalf("the stored rows = %+v; want %+v", rows, wantRows)
	}
	wantAnswers := []resolved{
		{"application/pdf", "a PDF of sixty pages", sixty}, {"application/pdf", "a PDF of no pages", none},
		{"image/png", "an image", absent}, {"text/plain", "a text document", absent},
	}
	if !reflect.DeepEqual(answers, wantAnswers) {
		t.Fatalf("the resolved attachments = %+v; want %+v", answers, wantAnswers)
	}

	refusals := map[string]string{}
	for name, upload := range map[string]struct {
		mediaType string
		pages     *int32
	}{"a PDF with no pages stated": {"application/pdf", nil}, "a PDF of minus one page": {"application/pdf", pages(-1)}, "an image with pages": {"image/png", pages(1)}} {
		if _, err := Upload(f.ctx, f.writer, f.blobs, workspace.DefaultID, upload.mediaType, []byte(name), upload.pages); err != nil {
			refusals["upload of "+name] = err.Error()
		} else {
			refusals["upload of "+name] = "uploaded"
		}
		wrong := uploads[0]
		wrong.MediaType, wrong.PDFPageCount = upload.mediaType, upload.pages
		refusals["store of "+name] = f.storeRefused(wrong)
	}
	wantRefusals := map[string]string{
		"upload of a PDF with no pages stated": "imagestore: a PDF attachment carries no page count",
		"store of a PDF with no pages stated":  "imagestore: a PDF attachment carries no page count",
		"upload of a PDF of minus one page":    "imagestore: a PDF attachment carries the page count -1",
		"store of a PDF of minus one page":     "imagestore: a PDF attachment carries the page count -1",
		"upload of an image with pages":        "imagestore: an attachment of image/png carries a PDF page count",
		"store of an image with pages":         "imagestore: an attachment of image/png carries a PDF page count",
	}
	if !reflect.DeepEqual(refusals, wantRefusals) {
		t.Fatalf("the refused uploads and stores = %v; want %v", refusals, wantRefusals)
	}

	const refusedByTheTable = "23514 session_attachments_pdf_page_count_shape"
	table := []string{
		f.rowRefused("application/pdf", nil), f.rowRefused("application/pdf", -1), f.rowRefused("image/png", 1), f.rowRefused("text/plain", 0),
		f.rowRefused("application/pdf", 0), f.rowRefused("application/pdf", 60), f.rowRefused("image/png", nil),
	}
	wantTable := []string{refusedByTheTable, refusedByTheTable, refusedByTheTable, refusedByTheTable, "stored", "stored", "stored"}
	if !reflect.DeepEqual(table, wantTable) {
		t.Fatalf("rows written past the store = %v; want %v", table, wantTable)
	}
}

func (f *uploadFixture) store(upload Uploaded) Reference {
	f.t.Helper()
	var reference Reference
	if err := f.writer.WithWorkspaceTx(f.ctx, "default", "test.store", func(tx *dbconnect.Tx) error {
		var err error
		reference, err = Store(f.ctx, tx, workspace.DefaultID, upload, "sesn_race", "thr_race")
		return err
	}); err != nil {
		f.t.Error(err)
	}
	return reference
}

func (f *uploadFixture) rolledBack(upload Uploaded) {
	f.t.Helper()
	rollback := errors.New("roll back the caller's transaction")
	err := f.writer.WithWorkspaceTx(f.ctx, "default", "test.store_rolled_back", func(tx *dbconnect.Tx) error {
		if _, err := Store(f.ctx, tx, workspace.DefaultID, upload, "sesn_race", "thr_race"); err != nil {
			return err
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		f.t.Fatal(err)
	}
}

func (f *uploadFixture) release(upload Uploaded) {
	f.t.Helper()
	if err := Release(f.ctx, f.writer, f.blobs, workspace.DefaultID, upload); err != nil {
		f.t.Fatal(err)
	}
}

func (f *uploadFixture) collect() CollectResult {
	f.t.Helper()
	result, err := CollectExpired(f.ctx, f.collector, f.blobs, incharge.Controller{}.Limit(time.Minute), 100)
	if err != nil {
		f.t.Fatal(err)
	}
	return result
}

func (f *uploadFixture) entries() int {
	f.t.Helper()
	var entries int
	if err := f.admin.QueryRowContext(f.ctx, `SELECT count(*) FROM session_attachment_uploads`).Scan(&entries); err != nil {
		f.t.Fatal(err)
	}
	return entries
}

func (f *uploadFixture) exec(query string, args ...any) {
	f.t.Helper()
	if _, err := f.admin.ExecContext(f.ctx, query, args...); err != nil {
		f.t.Fatal(err)
	}
}

func (f *uploadFixture) blobExists(data []byte) bool {
	f.t.Helper()
	rows, err := f.admin.QueryContext(f.ctx, `SELECT object_id FROM session_attachment_objects WHERE workspace_id='default' AND content_sha256=$1`, contentHash(data))
	if err != nil {
		f.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var objectID string
		if err := rows.Scan(&objectID); err != nil {
			f.t.Fatal(err)
		}
		if f.keyExists(blobKey("default", contentHash(data), objectID)) {
			return true
		}
	}
	if err := rows.Err(); err != nil {
		f.t.Fatal(err)
	}
	return false
}

func (f *uploadFixture) keyExists(key string) bool {
	f.t.Helper()
	_, err := f.blobs.HeadObject(f.ctx, key)
	var notFound *blob.NotFoundError
	if errors.As(err, &notFound) {
		return false
	}
	if err != nil {
		f.t.Fatal(err)
	}
	return true
}

func (f *uploadFixture) liveKey(data []byte) string {
	f.t.Helper()
	var objectID string
	if err := f.admin.QueryRowContext(f.ctx, `SELECT object_id FROM session_attachment_objects WHERE workspace_id='default' AND content_sha256=$1 AND released_at IS NULL`, contentHash(data)).Scan(&objectID); err != nil {
		f.t.Fatalf("the live object of the bytes: %v", err)
	}
	return blobKey("default", contentHash(data), objectID)
}

func (f *uploadFixture) objects() string {
	f.t.Helper()
	var live, released int
	if err := f.admin.QueryRowContext(f.ctx, `SELECT count(*) FILTER (WHERE released_at IS NULL), count(*) FILTER (WHERE released_at IS NOT NULL) FROM session_attachment_objects`).Scan(&live, &released); err != nil {
		f.t.Fatal(err)
	}
	return fmt.Sprintf("%d live, %d released", live, released)
}

type heldDeleteStore struct {
	blob.BlobStore
	fails   bool
	entered chan string
	resume  chan struct{}
}

func (s *heldDeleteStore) Delete(ctx context.Context, key string) error {
	if s.fails {
		s.entered <- key
		return errors.New("the store did not answer the delete")
	}
	s.entered <- key
	<-s.resume
	return s.BlobStore.Delete(ctx, key)
}

func TestADeleteOfAnObjectThatIsHeldOrFailsNeverTakesTheSameBytesUploadedAgainAndALaterCollectionCompletesIt(t *testing.T) {
	t.Parallel()
	for _, last := range []string{"its attachment expired", "its upload was abandoned", "its Session was deleted"} {
		for _, fails := range []bool{false, true} {
			name := last + map[bool]string{false: " and the delete is held", true: " and the delete fails"}[fails]
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				f := newUploadFixture(t)
				data := []byte("the bytes of " + name)
				first := f.upload(data)
				if last != "its upload was abandoned" {
					f.store(first)
				}
				old := f.liveKey(data)
				held := &heldDeleteStore{BlobStore: f.blobs, fails: fails, entered: make(chan string, 4), resume: make(chan struct{})}
				ended := make(chan error, 1)
				go func() {
					switch last {
					case "its attachment expired":
						f.exec(`UPDATE session_attachments SET created_at = now() - interval '2 minutes'`)
						_, err := CollectExpired(f.ctx, f.collector, held, incharge.Controller{}.Limit(time.Minute), 100)
						ended <- err
					case "its upload was abandoned":
						_ = Release(f.ctx, f.writer, held, workspace.DefaultID, first)
						ended <- nil
					default:
						_ = DeleteSession(f.ctx, f.writer, held, workspace.DefaultID, "sesn_race")
						ended <- nil
					}
				}()
				select {
				case key := <-held.entered:
					if key != old {
						t.Fatalf("the delete names %q; want the object %q", key, old)
					}
				case <-time.After(30 * time.Second):
					t.Fatalf("no delete of the object %q began within 30s of its last owner going", old)
				}
				again := f.store(f.upload(data))
				renewed := f.liveKey(data)
				if renewed == old || !f.keyExists(renewed) {
					t.Fatalf("the bytes uploaded again are held by %q, stored %v; want another object than %q", renewed, f.keyExists(renewed), old)
				}
				close(held.resume)
				if err := <-ended; err != nil {
					t.Fatal(err)
				}
				if fails && (!f.keyExists(old) || f.objects() != "1 live, 1 released") {
					t.Fatalf("after the failed delete the old object is stored %v and the objects are %s; want it kept and one released", f.keyExists(old), f.objects())
				}
				if result := f.collect(); result.Failed != 0 {
					t.Fatalf("the later collection: %+v", result)
				}
				if f.keyExists(old) || !f.keyExists(renewed) || f.objects() != "1 live, 0 released" {
					t.Fatalf("after the later collection the old object is stored %v, the new %v and the objects are %s; want only the new one", f.keyExists(old), f.keyExists(renewed), f.objects())
				}
				if attachment, found := resolve(t, f.writer, f.blobs, "sesn_race", again.AttachmentID); !found || string(attachment.Data) != string(data) {
					t.Fatalf("the attachment of the bytes uploaded again: found %v, %q; want %q", found, attachment.Data, data)
				}
			})
		}
	}
}

func waitForLockWaiters(t *testing.T, admin *sql.DB, n int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var waiting int
		if err := admin.QueryRow(`SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND NOT granted
			AND database=(SELECT oid FROM pg_database WHERE datname=current_database())`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d sessions waited for the content's lock within 10s; want %d", waiting, n)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func resolve(t *testing.T, client *dbconnect.Client, blobs blob.BlobStore, sessionID, attachmentID string) (Attachment, bool) {
	t.Helper()
	var attachment Attachment
	var found bool
	if err := client.WithWorkspaceReadOnlyTx(context.Background(), "default", "test.resolve", func(tx *dbconnect.Tx) error {
		var err error
		attachment, found, err = Resolve(context.Background(), tx, blobs, workspace.DefaultID, sessionID, attachmentID, time.Minute)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return attachment, found
}

func minioStore(t *testing.T) *blob.S3BlobStore {
	t.Helper()
	endpoint := os.Getenv("TETRAL_TEST_MINIO_ENDPOINT")
	if endpoint == "" {
		t.Fatal("TETRAL_TEST_MINIO_ENDPOINT is required")
	}
	cfg := blob.Config{Endpoint: endpoint, Region: os.Getenv("TETRAL_TEST_MINIO_REGION"), Bucket: fmt.Sprintf("imagestore-%d", time.Now().UnixNano()),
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
