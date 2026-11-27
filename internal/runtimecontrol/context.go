package runtimecontrol

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func OpenRunIDTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *bridgev1.RuntimeScope,
) (*string, error) {
	runID, err := ThreadRunIDTx(ctx, tx, scope)
	if err != nil || runID == "" {
		return nil, err
	}
	return &runID, nil
}

func Sha256Hex(value string) string {
	digest := sha256.Sum256([]byte(value))
	return hex.EncodeToString(digest[:])
}
