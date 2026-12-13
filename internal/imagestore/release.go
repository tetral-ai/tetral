package imagestore

import (
	"context"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func Release(ctx context.Context, client *dbconnect.Client, blobs blob.BlobStore, ws workspace.ID, upload Uploaded) error {
	if err := client.WithWorkspaceTx(ctx, string(ws), "imagestore.release", func(tx *dbconnect.Tx) error {
		if err := lockContent(ctx, tx, string(ws), upload.ContentSHA256); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM session_attachment_uploads WHERE workspace_id=$1 AND upload_id=$2`, string(ws), upload.UploadID); err != nil {
			return err
		}
		return releaseObject(ctx, tx, string(ws), upload.ContentSHA256)
	}); err != nil {
		return err
	}
	return deleteReleasedOf(ctx, client, blobs, string(ws))
}
