package runtimecontrol

import (
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	toolCallIdentityConstraint = "idx_session_events_model_tool_call_unique"
	toolCallRowConstraint      = "session_tool_calls_model_call_key"
	toolResultConstraint       = "idx_session_events_tool_result_unique"
	eventIdentityConstraint    = "session_events_pkey"
)

func ToolRelationInsertError(err error) error {
	var pgError *pgconn.PgError
	if !errors.As(err, &pgError) || pgError.Code != "23505" {
		return err
	}
	switch pgError.ConstraintName {
	case toolCallIdentityConstraint, toolCallRowConstraint:
		return status.Error(codes.AlreadyExists, "model tool call id already has a durable declaration")
	case eventIdentityConstraint:
		return status.Error(codes.AlreadyExists, "event identity conflict")
	case toolResultConstraint:
		return status.Error(codes.Internal, "Tool Use already has a durable result")
	default:
		return err
	}
}
