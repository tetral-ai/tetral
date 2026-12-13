package imagestore

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/incharge"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const uploadCheckDelay = time.Hour

func NewAttachmentID() string {
	return id.New("att_")
}

func Upload(ctx context.Context, client *dbconnect.Client, blobs blob.BlobStore, ws workspace.ID, mediaType string, data []byte, pdfPageCount *int32) (Uploaded, error) {
	if !mediaTypes[mediaType] {
		return Uploaded{}, fmt.Errorf("imagestore: unsupported media type %q", mediaType)
	}
	if err := checkPDFPageCount(mediaType, pdfPageCount); err != nil {
		return Uploaded{}, err
	}
	upload := Uploaded{UploadID: id.New("atu_"), ContentSHA256: contentHash(data), MediaType: mediaType, SizeBytes: int64(len(data)), PDFPageCount: pdfPageCount}
	var objectID string
	if err := client.WithWorkspaceTx(ctx, string(ws), "imagestore.upload", func(tx *dbconnect.Tx) error {
		if err := lockContent(ctx, tx, string(ws), upload.ContentSHA256); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO session_attachment_uploads (workspace_id,upload_id,content_sha256,check_after)
			VALUES ($1,$2,$3,now()+make_interval(secs => $4))`, string(ws), upload.UploadID, upload.ContentSHA256, uploadCheckDelay.Seconds()); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO session_attachment_objects (workspace_id,object_id,content_sha256) VALUES ($1,$2,$3)
			ON CONFLICT (workspace_id, content_sha256) WHERE released_at IS NULL DO NOTHING`, string(ws), id.New("ato_"), upload.ContentSHA256); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT object_id FROM session_attachment_objects WHERE workspace_id=$1 AND content_sha256=$2 AND released_at IS NULL`,
			string(ws), upload.ContentSHA256).Scan(&objectID)
	}); err != nil {
		return Uploaded{}, err
	}
	if err := blobs.Put(ctx, blobKey(string(ws), upload.ContentSHA256, objectID), bytes.NewReader(data), upload.SizeBytes); err != nil {
		var duplicate *blob.DuplicateKeyError
		if !errors.As(err, &duplicate) {
			return Uploaded{}, err
		}
	}
	return upload, nil
}

func Store(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, upload Uploaded, sessionID, threadID string) (Reference, error) {
	if err := checkPDFPageCount(upload.MediaType, upload.PDFPageCount); err != nil {
		return Reference{}, err
	}
	reference := Reference{AttachmentID: NewAttachmentID(), MediaType: upload.MediaType, SizeBytes: upload.SizeBytes}
	if _, err := tx.Exec(ctx, `INSERT INTO session_attachments (workspace_id,attachment_id,session_id,session_thread_id,media_type,size_bytes,content_sha256,pdf_page_count)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`, string(ws), reference.AttachmentID, sessionID, threadID, upload.MediaType, upload.SizeBytes, upload.ContentSHA256, upload.PDFPageCount); err != nil {
		return Reference{}, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM session_attachment_uploads WHERE workspace_id=$1 AND upload_id=$2`, string(ws), upload.UploadID); err != nil {
		return Reference{}, err
	}
	return reference, nil
}

type Located struct {
	MediaType    string
	PDFPageCount *int32
	key          string
}

func Locate(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, attachmentID string, lifetime time.Duration) (Located, bool, error) {
	var located Located
	var hash, objectID string
	err := tx.QueryRow(ctx, `SELECT a.media_type, a.content_sha256, a.pdf_page_count, COALESCE(o.object_id, '') FROM session_attachments a
		LEFT JOIN session_attachment_objects o ON o.workspace_id=a.workspace_id AND o.content_sha256=a.content_sha256 AND o.released_at IS NULL
		WHERE a.workspace_id=$1 AND a.attachment_id=$2 AND a.session_id=$3 AND a.created_at + make_interval(secs => $4) > clock_timestamp()`,
		string(ws), attachmentID, sessionID, lifetime.Seconds()).Scan(&located.MediaType, &hash, &located.PDFPageCount, &objectID)
	if errors.Is(err, sql.ErrNoRows) {
		return Located{}, false, nil
	}
	if err != nil {
		return Located{}, false, err
	}
	if objectID == "" {
		return Located{}, false, fmt.Errorf("imagestore: the live attachment %s names content that no object holds", attachmentID)
	}
	located.key = blobKey(string(ws), hash, objectID)
	return located, true, nil
}

func (l Located) Read(ctx context.Context, blobs blob.BlobStore) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	reader, err := blobs.Get(ctx, l.key)
	if err != nil {
		return nil, err
	}
	defer func() { _ = reader.Close() }()
	return io.ReadAll(reader)
}

func (l Located) SameObject(other Located) bool { return l.key == other.key }

func Resolve(ctx context.Context, tx *dbconnect.Tx, blobs blob.BlobStore, ws workspace.ID, sessionID, attachmentID string, lifetime time.Duration) (attachment Attachment, found bool, err error) {
	located, found, err := Locate(ctx, tx, ws, sessionID, attachmentID, lifetime)
	if err != nil || !found {
		return Attachment{}, false, err
	}
	wait := time.NewTimer(readSlotWait)
	defer wait.Stop()
	select {
	case readsInsideATransaction <- struct{}{}:
		defer func() { <-readsInsideATransaction }()
	case <-wait.C:
		return Attachment{}, false, ErrStoreBusy
	case <-ctx.Done():
		return Attachment{}, false, ctx.Err()
	}
	data, err := located.Read(ctx, blobs)
	var notFound *blob.NotFoundError
	if errors.As(err, &notFound) {
		again, live, liveErr := Locate(ctx, tx, ws, sessionID, attachmentID, lifetime)
		if liveErr != nil {
			return Attachment{}, false, liveErr
		}
		if live && again.SameObject(located) {
			return Attachment{}, false, fmt.Errorf("imagestore: the content of live attachment %s is missing: %w", attachmentID, err)
		}
		return Attachment{}, false, nil
	}
	if err != nil {
		return Attachment{}, false, err
	}
	return Attachment{MediaType: located.MediaType, PDFPageCount: located.PDFPageCount, Data: data}, true, nil
}

type CollectResult struct {
	Deleted, Failed int
	FirstFailure    error
}

func CollectExpired(ctx context.Context, client *dbconnect.Client, blobs blob.BlobStore, lifetime incharge.Limit, limit int) (CollectResult, error) {
	type content struct{ workspaceID, hash string }
	expired := map[content][]string{}
	var order []content
	err := client.WithTx(ctx, "imagestore.collect_expired", nil, func(tx *dbconnect.Tx) error {
		past, err := lifetime.Tx(ctx, tx)
		if err != nil {
			return err
		}
		if past <= 0 {
			return errors.New("imagestore: the attachment lifetime is not set")
		}
		if _, err := tx.Exec(ctx, "SELECT set_config('tetral.attachment_gc', 'true', true)"); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT workspace_id, content_sha256, attachment_id FROM session_attachments
			WHERE created_at + make_interval(secs => $1) <= clock_timestamp() ORDER BY created_at LIMIT $2`, past.Seconds(), limit)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var c content
			var attachmentID string
			if err := rows.Scan(&c.workspaceID, &c.hash, &attachmentID); err != nil {
				return err
			}
			if _, seen := expired[c]; !seen {
				order = append(order, c)
			}
			expired[c] = append(expired[c], attachmentID)
		}
		return rows.Err()
	})
	if err != nil {
		return CollectResult{}, err
	}
	var result CollectResult
	for _, c := range order {
		var deleted int64
		err := client.WithWorkspaceTx(ctx, c.workspaceID, "imagestore.release_expired", func(tx *dbconnect.Tx) error {
			if _, err := lifetime.Tx(ctx, tx); err != nil {
				return err
			}
			if err := lockContent(ctx, tx, c.workspaceID, c.hash); err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, `DELETE FROM session_attachments WHERE workspace_id=$1 AND attachment_id=ANY($2)`, c.workspaceID, expired[c])
			if err != nil {
				return err
			}
			if deleted, err = tag.RowsAffected(); err != nil {
				return err
			}
			return releaseObject(ctx, tx, c.workspaceID, c.hash)
		})
		if ctx.Err() != nil {
			return result, ctx.Err()
		}
		if err != nil {
			result.Failed++
			if result.FirstFailure == nil {
				result.FirstFailure = err
			}
			continue
		}
		result.Deleted += int(deleted)
	}
	failed, firstFailure, err := releaseDueUploads(ctx, client, limit)
	result.Failed += failed
	if result.FirstFailure == nil {
		result.FirstFailure = firstFailure
	}
	if err != nil {
		return result, err
	}
	failed, firstFailure, err = DeleteReleasedObjects(ctx, client, blobs, limit)
	result.Failed += failed
	if result.FirstFailure == nil {
		result.FirstFailure = firstFailure
	}
	return result, err
}

func DeleteReleasedObjects(ctx context.Context, client *dbconnect.Client, blobs blob.BlobStore, limit int) (int, error, error) {
	type released struct{ workspaceID, objectID, hash string }
	var all []released
	err := client.WithTx(ctx, "imagestore.released_objects", nil, func(tx *dbconnect.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT set_config('tetral.attachment_gc', 'true', true)"); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT workspace_id, object_id, content_sha256 FROM session_attachment_objects
			WHERE released_at IS NOT NULL ORDER BY released_at LIMIT $1`, limit)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var r released
			if err := rows.Scan(&r.workspaceID, &r.objectID, &r.hash); err != nil {
				return err
			}
			all = append(all, r)
		}
		return rows.Err()
	})
	if err != nil {
		return 0, nil, err
	}
	failed := 0
	var firstFailure error
	for _, r := range all {
		err := deleteReleasedObject(ctx, client, blobs, r.workspaceID, r.hash, r.objectID)
		if ctx.Err() != nil {
			return failed, firstFailure, ctx.Err()
		}
		if err != nil {
			failed++
			if firstFailure == nil {
				firstFailure = err
			}
		}
	}
	return failed, firstFailure, nil
}

type workspaceDatabase interface {
	WithWorkspaceTx(ctx context.Context, workspaceID, operation string, body func(*dbconnect.Tx) error) error
}

func deleteReleasedObject(ctx context.Context, client workspaceDatabase, blobs blob.BlobStore, workspaceID, contentSHA256, objectID string) error {
	if blobs == nil {
		return errors.New("imagestore: blob store is unavailable")
	}
	err := blobs.Delete(ctx, blobKey(workspaceID, contentSHA256, objectID))
	var notFound *blob.NotFoundError
	if err != nil && !errors.As(err, &notFound) {
		return err
	}
	return client.WithWorkspaceTx(ctx, workspaceID, "imagestore.forget_object", func(tx *dbconnect.Tx) error {
		_, err := tx.Exec(ctx, `DELETE FROM session_attachment_objects WHERE workspace_id=$1 AND object_id=$2 AND released_at IS NOT NULL`, workspaceID, objectID)
		return err
	})
}

func releaseDueUploads(ctx context.Context, client *dbconnect.Client, limit int) (int, error, error) {
	type due struct{ workspaceID, uploadID, hash string }
	var dues []due
	err := client.WithTx(ctx, "imagestore.due_uploads", nil, func(tx *dbconnect.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT set_config('tetral.attachment_gc', 'true', true)"); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT workspace_id, upload_id, content_sha256 FROM session_attachment_uploads
			WHERE check_after <= clock_timestamp() ORDER BY check_after LIMIT $1`, limit)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var d due
			if err := rows.Scan(&d.workspaceID, &d.uploadID, &d.hash); err != nil {
				return err
			}
			dues = append(dues, d)
		}
		return rows.Err()
	})
	if err != nil {
		return 0, nil, err
	}
	failed := 0
	var firstFailure error
	for _, d := range dues {
		err := client.WithWorkspaceTx(ctx, d.workspaceID, "imagestore.release_upload", func(tx *dbconnect.Tx) error {
			if err := lockContent(ctx, tx, d.workspaceID, d.hash); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `DELETE FROM session_attachment_uploads WHERE workspace_id=$1 AND upload_id=$2`, d.workspaceID, d.uploadID); err != nil {
				return err
			}
			return releaseObject(ctx, tx, d.workspaceID, d.hash)
		})
		if ctx.Err() != nil {
			return failed, firstFailure, ctx.Err()
		}
		if err != nil {
			failed++
			if firstFailure == nil {
				firstFailure = err
			}
		}
	}
	return failed, firstFailure, nil
}

type SessionDeletionDatabase interface {
	WithWorkspaceTx(ctx context.Context, workspaceID, operation string, body func(*dbconnect.Tx) error) error
	WithWorkspaceReadOnlyTx(ctx context.Context, workspaceID, operation string, body func(*dbconnect.Tx) error) error
}

func DeleteSession(ctx context.Context, client SessionDeletionDatabase, blobs blob.BlobStore, ws workspace.ID, sessionID string) error {
	var hashes []string
	err := client.WithWorkspaceReadOnlyTx(ctx, string(ws), "imagestore.session_contents", func(tx *dbconnect.Tx) error {
		rows, err := tx.Query(ctx, `SELECT DISTINCT content_sha256 FROM session_attachments WHERE workspace_id=$1 AND session_id=$2`, string(ws), sessionID)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var hash string
			if err := rows.Scan(&hash); err != nil {
				return err
			}
			hashes = append(hashes, hash)
		}
		return rows.Err()
	})
	if err != nil {
		return err
	}
	for _, hash := range hashes {
		if err := client.WithWorkspaceTx(ctx, string(ws), "imagestore.delete_session_content", func(tx *dbconnect.Tx) error {
			if err := lockContent(ctx, tx, string(ws), hash); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `DELETE FROM session_attachments WHERE workspace_id=$1 AND session_id=$2 AND content_sha256=$3`, string(ws), sessionID, hash); err != nil {
				return err
			}
			return releaseObject(ctx, tx, string(ws), hash)
		}); err != nil {
			return err
		}
	}
	return deleteReleasedOf(ctx, client, blobs, string(ws))
}

func deleteReleasedOf(ctx context.Context, client workspaceDatabase, blobs blob.BlobStore, workspaceID string) error {
	type released struct{ objectID, hash string }
	var all []released
	if err := client.WithWorkspaceTx(ctx, workspaceID, "imagestore.released_objects_of_workspace", func(tx *dbconnect.Tx) error {
		rows, err := tx.Query(ctx, `SELECT object_id, content_sha256 FROM session_attachment_objects WHERE workspace_id=$1 AND released_at IS NOT NULL ORDER BY released_at`, workspaceID)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var r released
			if err := rows.Scan(&r.objectID, &r.hash); err != nil {
				return err
			}
			all = append(all, r)
		}
		return rows.Err()
	}); err != nil {
		return err
	}
	for _, r := range all {
		if err := deleteReleasedObject(ctx, client, blobs, workspaceID, r.hash, r.objectID); err != nil {
			return err
		}
	}
	return nil
}

func lockContent(ctx context.Context, tx *dbconnect.Tx, workspaceID, contentSHA256 string) error {
	_, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1, $2)", contentLockCategory, contentLockResource(workspaceID, contentSHA256))
	return err
}

func releaseObject(ctx context.Context, tx *dbconnect.Tx, workspaceID, contentSHA256 string) error {
	_, err := tx.Exec(ctx, `UPDATE session_attachment_objects SET released_at = clock_timestamp()
		WHERE workspace_id=$1 AND content_sha256=$2 AND released_at IS NULL
		  AND NOT EXISTS (SELECT 1 FROM session_attachments WHERE workspace_id=$1 AND content_sha256=$2)
		  AND NOT EXISTS (SELECT 1 FROM session_attachment_uploads WHERE workspace_id=$1 AND content_sha256=$2)`, workspaceID, contentSHA256)
	return err
}
