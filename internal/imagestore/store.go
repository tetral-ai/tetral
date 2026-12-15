package imagestore

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"time"
)

type Reference struct {
	AttachmentID string `json:"attachment_id"`
	MediaType    string `json:"media_type"`
	SizeBytes    int64  `json:"size_bytes"`
}

type Uploaded struct {
	UploadID      string
	ContentSHA256 string
	MediaType     string
	SizeBytes     int64
	PDFPageCount  *int32
}

type Attachment struct {
	MediaType    string
	Data         []byte
	PDFPageCount *int32
}

const MediaTypePDF = "application/pdf"

func checkPDFPageCount(mediaType string, pages *int32) error {
	if mediaType != MediaTypePDF {
		if pages != nil {
			return fmt.Errorf("imagestore: an attachment of %s carries a PDF page count", mediaType)
		}
		return nil
	}
	if pages == nil {
		return errors.New("imagestore: a PDF attachment carries no page count")
	}
	if *pages < 0 {
		return fmt.Errorf("imagestore: a PDF attachment carries the page count %d", *pages)
	}
	return nil
}

var mediaTypes = map[string]bool{
	"image/jpeg":      true,
	"image/png":       true,
	"image/gif":       true,
	"image/webp":      true,
	"application/pdf": true,
	"text/plain":      true,
}

func contentHash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func blobKey(workspaceID, contentSHA256, objectID string) string {
	return "attachments/" + workspaceID + "/" + contentSHA256 + "/" + objectID
}

const (
	readTimeout  = 30 * time.Second
	readSlotWait = 5 * time.Second
)

var readsInsideATransaction = make(chan struct{}, 4)

var ErrStoreBusy = errors.New("imagestore: the attachment store is busy")

const contentLockCategory int32 = 0x6174_6368

func contentLockResource(workspaceID, contentSHA256 string) int32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(workspaceID))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(contentSHA256))
	return int32(h.Sum32()) //nolint:gosec
}
