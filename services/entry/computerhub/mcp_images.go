package computerhub

import (
	"context"
	"net/http"

	"github.com/tetral-ai/tetral/internal/imagestore"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/workspace"
)

var storedMCPImageTypes = map[string]bool{"image/png": true, "image/jpeg": true, "image/gif": true, "image/webp": true}

func (h *clientHandler) uploadMCPImages(ctx context.Context, ws workspace.ID, report protocol.ReceivedToolStatus) ([]*imagestore.Uploaded, error) {
	binaries, err := report.McpBinaries()
	if err != nil {
		return nil, err
	}
	uploads := make([]*imagestore.Uploaded, len(binaries))
	for i, binary := range binaries {
		if !binary.Image || !storedMCPImageTypes[binary.MimeType] || http.DetectContentType(binary.Data) != binary.MimeType {
			continue
		}
		uploaded, err := imagestore.Upload(ctx, h.Database, h.Blobs, ws, binary.MimeType, binary.Data, nil)
		if err != nil {
			return uploads, err
		}
		uploads[i] = &uploaded
	}
	return uploads, nil
}
