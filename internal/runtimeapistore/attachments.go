package runtimeapistore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
	"unicode/utf8"

	"github.com/tetral-ai/tetral/internal/imagestore"
	"github.com/tetral-ai/tetral/internal/incharge"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workspace"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/workload"
)

func (s *PostgreSQLStore) ResolveAttachment(ctx context.Context, request *agentcontrollerv1.ResolveAttachmentRequest) (*agentcontrollerv1.ResolveAttachmentResponse, error) {
	if id := request.GetAttachmentId(); id == "" || len(id) > 1024 || !utf8.ValidString(id) {
		return nil, status.Error(codes.InvalidArgument, "invalid attachment resolve request")
	}
	if err := validateRuntimeScope(request.GetScope()); err != nil {
		return nil, err
	}
	if s == nil || s.AttachmentBlobStore == nil {
		return nil, status.Error(codes.Unavailable, "attachment blob store is unavailable")
	}
	scope := request.GetScope()
	unavailable := &agentcontrollerv1.ResolveAttachmentResponse{Outcome: &agentcontrollerv1.ResolveAttachmentResponse_Unavailable{Unavailable: &agentcontrollerv1.AttachmentUnavailable{}}}
	locate := func() (located imagestore.Located, found bool, err error) {
		err = s.withScopeReadOnlyTx(ctx, scope, "runtimeapi.resolve_attachment", func(tx *dbconnect.Tx) error {
			if err := verifyAttachmentResolverScopeReadOnlyTx(ctx, tx, scope); err != nil {
				return err
			}
			var err error
			located, found, err = imagestore.Locate(ctx, tx, workspace.ID(scope.GetWorkspaceId()), scope.GetSessionId(), request.GetAttachmentId(), s.attachmentLifetime())
			return err
		})
		return located, found, err
	}
	located, found, err := locate()
	if err != nil {
		return nil, err
	}
	if !found {
		return unavailable, nil
	}
	data, err := located.Read(ctx, s.AttachmentBlobStore)
	var absent *blob.NotFoundError
	if errors.As(err, &absent) {
		again, live, liveErr := locate()
		if liveErr != nil {
			return nil, liveErr
		}
		if live && again.SameObject(located) {
			return nil, fmt.Errorf("the content of live attachment %s is missing: %w", request.GetAttachmentId(), err)
		}
		return unavailable, nil
	}
	if err != nil {
		return nil, err
	}
	attachment := imagestore.Attachment{MediaType: located.MediaType, PDFPageCount: located.PDFPageCount, Data: data}
	resolved := &agentcontrollerv1.ResolvedAttachment{MediaType: attachment.MediaType, Data: attachment.Data}
	if attachment.MediaType == imagestore.MediaTypePDF {
		if attachment.PDFPageCount == nil || *attachment.PDFPageCount < 0 {
			return nil, status.Error(codes.Internal, "a stored PDF attachment has no valid page count")
		}
		resolved.PdfPageCount = attachment.PDFPageCount
	}
	return &agentcontrollerv1.ResolveAttachmentResponse{Outcome: &agentcontrollerv1.ResolveAttachmentResponse_Resolved{Resolved: resolved}}, nil
}

func (s *PostgreSQLStore) attachmentLifetime() time.Duration {
	if s.AttachmentLifetime > 0 {
		return s.AttachmentLifetime
	}
	return DefaultAttachmentLifetime
}

func StartAttachmentGC(ctx context.Context, store *PostgreSQLStore, logger *slog.Logger, interval time.Duration, limit int, lifetime incharge.Limit) func() {
	if store == nil || store.AttachmentBlobStore == nil || interval <= 0 {
		return func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				result, err := imagestore.CollectExpired(ctx, store.Client, store.AttachmentBlobStore, lifetime, limit)
				if ctx.Err() != nil {
					return
				}
				logAttachmentGC(logger, result, err)
			}
		}
	}()
	return func() { cancel(); <-done }
}

func logAttachmentGC(logger *slog.Logger, result imagestore.CollectResult, err error) {
	if logger == nil {
		return
	}
	attrs := []any{
		slog.String("operation", "attachment.gc"),
		slog.String("event.kind", "attachment.gc"),
		slog.String("component", runtimecontrol.AgentControllerName),
		slog.Int("attachment.deleted", result.Deleted),
		slog.Int("attachment.failed", result.Failed),
	}
	switch {
	case err != nil:
		workload.WriteFailure(context.Background(), logger, "runtimeapi.attachment.gc_failed", "scan_failed", workload.CauseOf(err), append(attrs,
			slog.Bool("retryable", true),
			slog.Bool("terminal", false),
		)...)
	case result.Failed > 0:
		workload.WriteFailure(context.Background(), logger, "runtimeapi.attachment.gc_partial", "delete_failed", workload.CauseOf(result.FirstFailure), append(attrs,
			slog.Bool("retryable", true),
			slog.Bool("terminal", false),
		)...)
	default:
		logger.Info("runtimeapi.attachment.gc_completed", attrs...)
	}
}

func verifyAttachmentResolverScopeReadOnlyTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
) error {
	err := verifyRuntimeScopeReadOnlyTx(ctx, tx, scope)
	if status.Code(err) == codes.FailedPrecondition {
		return status.Error(codes.InvalidArgument, "attachment resolver scope is invalid")
	}
	return err
}
