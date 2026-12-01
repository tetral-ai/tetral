package runtimecontrol

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func OpenRunIDTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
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
