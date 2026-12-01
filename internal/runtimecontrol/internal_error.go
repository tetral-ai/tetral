package runtimecontrol

import (
	"context"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/workload"
)

func RecordInternalErrorTx(ctx context.Context, tx *dbconnect.Tx, code string, cause error, workspaceID, sessionID, threadID string, fields ...any) {
	recorded := context.WithoutCancel(ctx)
	tx.AfterCommit(func() {
		workload.RecordInternalError(recorded, code, cause, workspaceID, sessionID, threadID, fields...)
	})
}
