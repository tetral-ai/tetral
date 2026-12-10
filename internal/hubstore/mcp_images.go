package hubstore

import (
	"context"
	"errors"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/imagestore"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func storeMCPImages(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, report protocol.ReceivedToolStatus, uploads []*imagestore.Uploaded, record runtimecontrol.Dispatch) (protocol.ReceivedToolStatus, error) {
	binaries, err := report.McpBinaries()
	if err != nil {
		return protocol.ReceivedToolStatus{}, err
	}
	if len(uploads) != len(binaries) {
		return protocol.ReceivedToolStatus{}, errors.New("hubstore: the uploaded MCP images do not match the result's binary content")
	}
	references := make([]protocol.Optional[protocol.McpImageReference], len(uploads))
	for i, upload := range uploads {
		if upload == nil {
			continue
		}
		stored, err := imagestore.Store(ctx, tx, ws, *upload, record.SessionID, record.SessionThreadID)
		if err != nil {
			return protocol.ReceivedToolStatus{}, err
		}
		references[i] = protocol.Some(protocol.McpImageReference{AttachmentRef: stored.AttachmentID, SizeBytes: stored.SizeBytes})
	}
	return report.WithMcpImages(references)
}
