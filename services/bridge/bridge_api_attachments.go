package agentruntimebridge

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"path"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/tetral-ai/tetral/internal/imagestore"
	"github.com/tetral-ai/tetral/internal/internalgrpc"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workspace"

	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/workload"
)

// This file owns the Bridge attachments protocol-family boundary.

func (s *PostgreSQLBridgeAPIStore) ResolveTransientAttachment(ctx context.Context, request *bridgev1.ResolveTransientAttachmentRequest) (*bridgev1.ResolveTransientAttachmentResponse, error) {
	if err := validateResolveTransientAttachmentRequest(request); err != nil {
		return nil, err
	}
	if s == nil || s.AttachmentBlobStore == nil {
		return nil, status.Error(codes.Unavailable, "transient attachment blob store is unavailable")
	}
	var row transientAttachmentIndexRow
	var unavailable bool
	err := s.withScopeReadOnlyTx(ctx, request.GetScope(), "agentruntimebridge.resolve_transient_attachment", func(tx *dbconnect.Tx) error {
		if err := verifyAttachmentResolverScopeReadOnlyTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		loaded, err := readTransientAttachmentIndexTx(ctx, tx, request)
		if err != nil {
			return err
		}
		if loaded.Status != "active" {
			unavailable = true
			return nil
		}
		now := s.now()
		if loaded.ExpiresAt.Before(now) || loaded.ExpiresAt.Equal(now) {
			unavailable = true
			return nil
		}
		row = loaded
		return nil
	})
	if err != nil {
		return nil, err
	}
	if unavailable {
		return &bridgev1.ResolveTransientAttachmentResponse{
			Outcome: &bridgev1.ResolveTransientAttachmentResponse_Unavailable{
				Unavailable: &bridgev1.TransientAttachmentUnavailable{},
			},
		}, nil
	}
	expectedPointer := transientAttachmentBlobPointer(request.GetScope(), request.GetAttachmentRef())
	if row.BlobPointer != expectedPointer {
		return nil, status.Error(codes.Internal, "transient attachment blob integrity check failed")
	}
	objectMetadata, err := s.AttachmentBlobStore.HeadObject(ctx, row.BlobPointer)
	if err != nil {
		return nil, internalgrpc.StatusWithCause(codes.Unavailable, "transient attachment blob metadata read failed", err)
	}
	if objectMetadata.SizeBytes != row.SizeBytes {
		return nil, status.Error(codes.Internal, "transient attachment blob integrity check failed")
	}
	rc, err := s.AttachmentBlobStore.Get(ctx, row.BlobPointer)
	if err != nil {
		return nil, internalgrpc.StatusWithCause(codes.Unavailable, "transient attachment blob read failed", err)
	}
	defer func() { _ = rc.Close() }()
	data, err := io.ReadAll(io.LimitReader(rc, transientAttachmentMaxBytes+1))
	if err != nil {
		return nil, internalgrpc.StatusWithCause(codes.Unavailable, "transient attachment blob read failed", err)
	}
	if len(data) > transientAttachmentMaxBytes {
		return nil, status.Error(codes.Internal, "transient attachment blob exceeds size limit")
	}
	if int64(len(data)) != row.SizeBytes || transientAttachmentDigest(data) != row.Digest {
		return nil, status.Error(codes.Internal, "transient attachment blob integrity check failed")
	}
	return &bridgev1.ResolveTransientAttachmentResponse{
		Outcome: &bridgev1.ResolveTransientAttachmentResponse_Resolved{
			Resolved: &bridgev1.ResolvedTransientAttachment{
				AttachmentRef: row.AttachmentRef,
				Mime:          row.Mime,
				Filename:      row.Filename,
				SourcePath:    row.SourcePath,
				PageRange:     row.PageRange,
				Detail:        row.Detail,
				Data:          data,
			},
		},
	}, nil
}

// ResolveAttachment returns an image store attachment's media type and bytes
// while it is live and belongs to the scope's Session, and the same
// unavailable outcome for an unknown ID, another Session's attachment and an
// expired one.
func (s *PostgreSQLBridgeAPIStore) ResolveAttachment(ctx context.Context, request *bridgev1.ResolveAttachmentRequest) (*bridgev1.ResolveAttachmentResponse, error) {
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
	var attachment imagestore.Attachment
	var found bool
	err := s.withScopeReadOnlyTx(ctx, scope, "agentruntimebridge.resolve_attachment", func(tx *dbconnect.Tx) error {
		if err := verifyAttachmentResolverScopeReadOnlyTx(ctx, tx, scope); err != nil {
			return err
		}
		var err error
		attachment, found, err = imagestore.Resolve(ctx, tx, s.AttachmentBlobStore, workspace.ID(scope.GetWorkspaceId()), scope.GetSessionId(), request.GetAttachmentId(), s.attachmentLifetime())
		return err
	})
	if err != nil {
		return nil, err
	}
	if !found {
		return &bridgev1.ResolveAttachmentResponse{Outcome: &bridgev1.ResolveAttachmentResponse_Unavailable{Unavailable: &bridgev1.AttachmentUnavailable{}}}, nil
	}
	return &bridgev1.ResolveAttachmentResponse{Outcome: &bridgev1.ResolveAttachmentResponse_Resolved{
		Resolved: &bridgev1.ResolvedAttachment{MediaType: attachment.MediaType, Data: attachment.Data},
	}}, nil
}

// attachmentLifetime is how long an image store attachment stays live.
func (s *PostgreSQLBridgeAPIStore) attachmentLifetime() time.Duration {
	if s.AttachmentLifetime > 0 {
		return s.AttachmentLifetime
	}
	return DefaultAttachmentLifetime
}

// StartAttachmentGC deletes, every interval, at most limit image store
// attachments past their lifetime and the blobs no row names any more, and
// returns the owning process's stop-and-join operation.
func StartAttachmentGC(ctx context.Context, store *PostgreSQLBridgeAPIStore, logger *slog.Logger, interval time.Duration, limit int) func() {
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
				result, err := imagestore.CollectExpired(ctx, store.Client, store.AttachmentBlobStore, store.attachmentLifetime(), limit)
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
		slog.String("component", ServiceNameBridgeAPI),
		slog.Int("attachment.deleted", result.Deleted),
		slog.Int("attachment.failed", result.Failed),
	}
	switch {
	case err != nil:
		workload.WriteFailure(context.Background(), logger, "bridge.attachment.gc_failed", "scan_failed", workload.CauseOf(err), append(attrs,
			slog.Bool("retryable", true),
			slog.Bool("terminal", false),
		)...)
	case result.Failed > 0:
		workload.WriteFailure(context.Background(), logger, "bridge.attachment.gc_partial", "delete_failed", workload.CauseOf(result.FirstFailure), append(attrs,
			slog.Bool("retryable", true),
			slog.Bool("terminal", false),
		)...)
	default:
		logger.Info("bridge.attachment.gc_completed", attrs...)
	}
}

func verifyAttachmentResolverScopeReadOnlyTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *bridgev1.RuntimeScope,
) error {
	err := verifyRuntimeScopeReadOnlyTx(ctx, tx, scope)
	if status.Code(err) == codes.FailedPrecondition {
		return status.Error(codes.InvalidArgument, "attachment resolver scope is invalid")
	}
	return err
}

func (r *TransientAttachmentGCResult) failed(err error) {
	r.Failed++
	if r.FirstFailure == nil {
		r.FirstFailure = err
	}
}

// ReconcileTransientAttachments is the business GC for transient media. The
// object bucket's lifecycle rule is only a safety net. Uploading and staged
// media remain protected while their source execution is unconsumed. GC
// deletes are ordered: the index row leaves its readable state and commits
// before its Blob is deleted, so a resolver cannot serve bytes after custody
// is released.
func (s *PostgreSQLBridgeAPIStore) ReconcileTransientAttachments(ctx context.Context, limit int) (TransientAttachmentGCResult, error) {
	if s == nil || s.AttachmentBlobStore == nil {
		return TransientAttachmentGCResult{}, status.Error(codes.FailedPrecondition, "transient attachment blob store is unavailable")
	}
	if limit <= 0 {
		limit = 100
	}
	now := s.now()
	rows, err := s.markTransientAttachmentsForDeletion(ctx, limit, now)
	if err != nil {
		return TransientAttachmentGCResult{}, err
	}
	result := TransientAttachmentGCResult{Marked: len(rows)}
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		if err := s.AttachmentBlobStore.Delete(ctx, row.BlobPointer); err != nil {
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				return result, err
			}
			var notFound *blob.NotFoundError
			if !errors.As(err, &notFound) {
				result.failed(err)
				continue
			}
		}
		if err := s.markTransientAttachmentDeleted(ctx, row, s.now()); err != nil {
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				return result, err
			}
			result.failed(err)
			continue
		}
		result.Deleted++
	}
	return result, nil
}

func (s *PostgreSQLBridgeAPIStore) markTransientAttachmentsForDeletion(ctx context.Context, limit int, now time.Time) ([]transientAttachmentGCRow, error) {
	var out []transientAttachmentGCRow
	err := s.Client.WithTx(ctx, "agentruntimebridge.transient_attachment_gc_mark", nil, func(tx *dbconnect.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT set_config('tetral.transient_attachment_gc', 'true', true)"); err != nil {
			return err
		}
		rows, err := tx.Query(ctx,
			`WITH candidates AS (
				SELECT workspace_id, attachment_ref, blob_pointer, status
				  FROM session_transient_attachments
				 WHERE status = 'deleting'
				    OR status = 'consumed'
				    OR (status IN ('uploading', 'staged', 'active') AND expires_at <= $1)
				 ORDER BY storage_sequence
				 LIMIT $2
				 FOR UPDATE SKIP LOCKED
			)
			UPDATE session_transient_attachments AS a
			   SET status = 'deleting',
			       updated_at = $1
			  FROM candidates
			 WHERE a.workspace_id = candidates.workspace_id
			   AND a.attachment_ref = candidates.attachment_ref
			RETURNING a.workspace_id, a.attachment_ref, a.blob_pointer, candidates.status`,
			now,
			limit,
		)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var row transientAttachmentGCRow
			if err := rows.Scan(&row.WorkspaceID, &row.AttachmentRef, &row.BlobPointer, &row.PreviousStatus); err != nil {
				return err
			}
			out = append(out, row)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *PostgreSQLBridgeAPIStore) markTransientAttachmentDeleted(ctx context.Context, row transientAttachmentGCRow, now time.Time) error {
	// This settles one already-identified row and holds its workspace, so it runs
	// under ordinary workspace isolation. The cross-workspace sweep policy stays
	// closed here: opening it on a path the tool runner also reaches would switch
	// off the database-side isolation backstop for this table on the hot path.
	return s.Client.WithWorkspaceTx(ctx, row.WorkspaceID, "agentruntimebridge.transient_attachment_deleted", func(tx *dbconnect.Tx) error {
		_, err := tx.Exec(ctx,
			`UPDATE session_transient_attachments
			    SET status = 'deleted',
			        updated_at = $3
			  WHERE workspace_id = $1
			    AND attachment_ref = $2
			    AND status = 'deleting'`,
			row.WorkspaceID,
			row.AttachmentRef,
			now,
		)
		return err
	})
}

// StartTransientAttachmentGC returns the owning process's stop-and-join operation.
func StartTransientAttachmentGC(ctx context.Context, store *PostgreSQLBridgeAPIStore, logger *slog.Logger, interval time.Duration, limit int) func() {
	if store == nil || interval <= 0 {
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
				result, err := store.ReconcileTransientAttachments(ctx, limit)
				if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
					// Planned stop is quiet, while failures already observed before
					// cancellation keep their own partial-failure disposition.
					if result.Failed > 0 {
						logTransientAttachmentGC(logger, result, nil)
					}
					return
				}
				logTransientAttachmentGC(logger, result, err)
			}
		}
	}()
	return func() { cancel(); <-done }
}

func logTransientAttachmentGC(logger *slog.Logger, result TransientAttachmentGCResult, err error) {
	if logger == nil {
		return
	}
	attrs := []any{
		slog.String("operation", "transient_attachment.gc"),
		slog.String("event.kind", "transient_attachment.gc"),
		slog.String("component", ServiceNameBridgeAPI),
		slog.Int("attachment.marked", result.Marked),
		slog.Int("attachment.deleted", result.Deleted),
		slog.Int("attachment.failed", result.Failed),
	}
	if err != nil {
		workload.WriteFailure(context.Background(), logger, "bridge.transient_attachment.gc_failed", "scan_failed", workload.CauseOf(err), append(attrs,
			slog.Bool("retryable", true),
			slog.Bool("terminal", false),
		)...)
		return
	}
	if result.Failed > 0 {
		workload.WriteFailure(context.Background(), logger, "bridge.transient_attachment.gc_partial", "delete_failed", workload.CauseOf(result.FirstFailure), append(attrs,
			slog.Bool("retryable", true),
			slog.Bool("terminal", false),
		)...)
		return
	}
	logger.Info("bridge.transient_attachment.gc_completed", attrs...)
}

type transientAttachmentCreate struct {
	Scope                *bridgev1.RuntimeScope
	SourceToolUseEventID string
	Data                 []byte
	Mime                 string
	Filename             string
	SourcePath           string
	PageRange            string
	Detail               string
}

type uploadedTransientAttachment struct {
	Create      transientAttachmentCreate
	Attachment  *bridgev1.TransientAttachmentRef
	BlobPointer string
}

func validateTransientAttachmentCreate(create transientAttachmentCreate) error {
	if create.SourceToolUseEventID == "" || len(create.Data) == 0 || create.Filename == "" {
		return status.Error(codes.InvalidArgument, "invalid transient attachment")
	}
	if err := validateRuntimeScope(create.Scope); err != nil {
		return err
	}
	if len(create.Data) > transientAttachmentMaxBytes {
		return status.Error(codes.InvalidArgument, "transient attachment exceeds size limit")
	}
	if !validTransientAttachmentMime(create.Mime) {
		return status.Error(codes.InvalidArgument, "transient attachment mime is not supported")
	}
	for _, value := range []string{create.SourceToolUseEventID, create.Mime, create.Filename, create.SourcePath, create.PageRange, create.Detail} {
		if len(value) > 1024 || !utf8.ValidString(value) {
			return status.Error(codes.InvalidArgument, "transient attachment metadata is invalid")
		}
	}
	return nil
}

func validateResolveTransientAttachmentRequest(request *bridgev1.ResolveTransientAttachmentRequest) error {
	if request.GetAttachmentRef() == "" {
		return status.Error(codes.InvalidArgument, "invalid transient attachment resolve request")
	}
	if err := validateRuntimeScope(request.GetScope()); err != nil {
		return err
	}
	if len(request.GetAttachmentRef()) > 1024 || !utf8.ValidString(request.GetAttachmentRef()) {
		return status.Error(codes.InvalidArgument, "transient attachment resolve metadata is invalid")
	}
	return nil
}

type normalizedTransientAttachmentSet struct {
	Refs          []string
	CanonicalJSON string
}

func normalizeConsumedAttachmentRefs(refs []string) (normalizedTransientAttachmentSet, error) {
	if len(refs) == 0 {
		return normalizedTransientAttachmentSet{CanonicalJSON: "[]"}, nil
	}
	if len(refs) > MaxProviderRequestAttachments {
		return normalizedTransientAttachmentSet{}, status.Error(codes.InvalidArgument, "too many consumed transient attachments")
	}
	seen := make(map[string]struct{}, len(refs))
	out := make([]string, 0, len(refs))
	for _, ref := range refs {
		if ref == "" || len(ref) > 1024 || !utf8.ValidString(ref) {
			return normalizedTransientAttachmentSet{}, status.Error(codes.InvalidArgument, "consumed transient attachment ref is invalid")
		}
		if _, ok := seen[ref]; ok {
			return normalizedTransientAttachmentSet{}, status.Error(codes.InvalidArgument, "duplicate consumed transient attachment ref")
		}
		seen[ref] = struct{}{}
		out = append(out, ref)
	}
	body, err := json.Marshal(out)
	if err != nil {
		return normalizedTransientAttachmentSet{}, err
	}
	return normalizedTransientAttachmentSet{Refs: out, CanonicalJSON: string(body)}, nil
}

func validTransientAttachmentMime(mime string) bool {
	switch mime {
	case "application/pdf", "image/png", "image/jpeg", "image/gif", "image/webp":
		return true
	default:
		return false
	}
}

func newTransientAttachmentRef(create transientAttachmentCreate) (*bridgev1.TransientAttachmentRef, error) {
	var randomBytes [16]byte
	if _, err := rand.Read(randomBytes[:]); err != nil {
		return nil, err
	}
	return &bridgev1.TransientAttachmentRef{
		AttachmentRef: "att_" + base64.RawURLEncoding.EncodeToString(randomBytes[:]),
		Mime:          create.Mime,
		Filename:      create.Filename,
		SourcePath:    create.SourcePath,
		PageRange:     create.PageRange,
		Detail:        create.Detail,
	}, nil
}

func (s *PostgreSQLBridgeAPIStore) uploadTransientAttachment(ctx context.Context, create transientAttachmentCreate) (*uploadedTransientAttachment, error) {
	if err := validateTransientAttachmentCreate(create); err != nil {
		return nil, err
	}
	if s == nil || s.AttachmentBlobStore == nil {
		return nil, status.Error(codes.FailedPrecondition, "transient attachment blob store is unavailable")
	}
	attachment, err := newTransientAttachmentRef(create)
	if err != nil {
		return nil, status.Error(codes.Internal, "transient attachment ref generation failed")
	}
	blobPointer := transientAttachmentBlobPointer(create.Scope, attachment.GetAttachmentRef())
	if err := s.AttachmentBlobStore.Put(ctx, blobPointer, bytes.NewReader(create.Data), int64(len(create.Data))); err != nil {
		return nil, status.Error(codes.Unavailable, "transient attachment upload failed")
	}
	return &uploadedTransientAttachment{Create: create, Attachment: attachment, BlobPointer: blobPointer}, nil
}

func insertTransientAttachmentTx(ctx context.Context, tx *dbconnect.Tx, create transientAttachmentCreate, attachment *bridgev1.TransientAttachmentRef, blobPointer string, now time.Time) error {
	metadataJSON, err := transientAttachmentMetadataJSON(create)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO session_transient_attachments (
			workspace_id, attachment_ref, session_id, session_thread_id,
			source_tool_use_event_id, blob_pointer, mime, metadata_json,
			status, expires_at, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'active', $9, $10, $10)`,
		create.Scope.GetWorkspaceId(), attachment.GetAttachmentRef(), create.Scope.GetSessionId(),
		create.Scope.GetSessionThreadId(), create.SourceToolUseEventID, blobPointer, create.Mime, metadataJSON,
		now.Add(defaultTransientAttachmentTTL), now)
	return err
}

func insertStagedTransientAttachmentTx(ctx context.Context, tx *dbconnect.Tx, create transientAttachmentCreate, attachment *bridgev1.TransientAttachmentRef, blobPointer string, now time.Time) error {
	metadataJSON, err := transientAttachmentMetadataJSON(create)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO session_transient_attachments (
			workspace_id, attachment_ref, session_id, session_thread_id,
			source_tool_use_event_id, blob_pointer, mime, metadata_json,
			status, expires_at, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'staged', $9, $10, $10)`,
		create.Scope.GetWorkspaceId(), attachment.GetAttachmentRef(), create.Scope.GetSessionId(),
		create.Scope.GetSessionThreadId(), create.SourceToolUseEventID, blobPointer, create.Mime, metadataJSON,
		now.Add(defaultTransientAttachmentTTL), now)
	return err
}

func transientAttachmentBlobPointer(scope *bridgev1.RuntimeScope, attachmentRef string) string {
	return path.Join("transient-attachments", scope.GetWorkspaceId(), scope.GetSessionId(), attachmentRef)
}

type transientAttachmentMetadata struct {
	Filename   string `json:"filename"`
	SourcePath string `json:"source_path"`
	PageRange  string `json:"page_range"`
	Detail     string `json:"detail"`
	SizeBytes  int64  `json:"size_bytes"`
	Digest     string `json:"sha256"`
}

type transientAttachmentIndexRow struct {
	AttachmentRef string
	Mime          string
	Filename      string
	SourcePath    string
	PageRange     string
	Detail        string
	BlobPointer   string
	Status        string
	ExpiresAt     time.Time
	SizeBytes     int64
	Digest        string
}

func transientAttachmentMetadataJSON(create transientAttachmentCreate) (string, error) {
	body, err := json.Marshal(transientAttachmentMetadata{
		Filename:   create.Filename,
		SourcePath: create.SourcePath,
		PageRange:  create.PageRange,
		Detail:     create.Detail,
		SizeBytes:  int64(len(create.Data)),
		Digest:     transientAttachmentDigest(create.Data),
	})
	if err != nil {
		return "", err
	}
	return string(body), nil
}

func readTransientAttachmentIndexTx(ctx context.Context, tx *dbconnect.Tx, request *bridgev1.ResolveTransientAttachmentRequest) (transientAttachmentIndexRow, error) {
	row := tx.QueryRow(ctx,
		`SELECT attachment.blob_pointer, attachment.mime, attachment.metadata_json,
		        attachment.status, attachment.expires_at
		   FROM session_transient_attachments AS attachment
		   JOIN session_runtime_tool_results AS source_tool
		     ON source_tool.workspace_id = attachment.workspace_id
		    AND source_tool.session_id = attachment.session_id
		    AND source_tool.session_thread_id = attachment.session_thread_id
		    AND source_tool.tool_use_event_id = attachment.source_tool_use_event_id
		  WHERE attachment.workspace_id = $1
		    AND attachment.attachment_ref = $2
		    AND attachment.session_id = $3
		    AND attachment.session_thread_id = $4`,
		request.GetScope().GetWorkspaceId(),
		request.GetAttachmentRef(),
		request.GetScope().GetSessionId(),
		request.GetScope().GetSessionThreadId(),
	)
	var blobPointer string
	var mime string
	var metadataJSON string
	var statusValue string
	var expiresAtRaw string
	if err := row.Scan(&blobPointer, &mime, &metadataJSON, &statusValue, &expiresAtRaw); dbconnect.IsNoRows(err) {
		return transientAttachmentIndexRow{}, status.Error(codes.InvalidArgument, "transient attachment not found")
	} else if err != nil {
		return transientAttachmentIndexRow{}, err
	}
	var metadata transientAttachmentMetadata
	if err := json.Unmarshal([]byte(runtimecontrol.DefaultString(metadataJSON, "{}")), &metadata); err != nil {
		return transientAttachmentIndexRow{}, err
	}
	if metadata.SizeBytes <= 0 || metadata.SizeBytes > transientAttachmentMaxBytes || len(metadata.Digest) != sha256.Size*2 {
		return transientAttachmentIndexRow{}, status.Error(codes.Internal, "transient attachment blob metadata is invalid")
	}
	if _, err := hex.DecodeString(metadata.Digest); err != nil {
		return transientAttachmentIndexRow{}, status.Error(codes.Internal, "transient attachment blob metadata is invalid")
	}
	expiresAt, err := time.Parse(time.RFC3339Nano, expiresAtRaw)
	if err != nil {
		return transientAttachmentIndexRow{}, status.Error(codes.Internal, "transient attachment expiry is invalid")
	}
	return transientAttachmentIndexRow{
		AttachmentRef: request.GetAttachmentRef(),
		Mime:          mime,
		Filename:      metadata.Filename,
		SourcePath:    metadata.SourcePath,
		PageRange:     metadata.PageRange,
		Detail:        metadata.Detail,
		BlobPointer:   blobPointer,
		Status:        statusValue,
		ExpiresAt:     expiresAt,
		SizeBytes:     metadata.SizeBytes,
		Digest:        metadata.Digest,
	}, nil
}

func transientAttachmentDigest(data []byte) string {
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}

// validateTransientAttachmentsForConsumptionTx returns the subset of the
// snapshotted refs still in status 'active' (the consumable set). Its caller in
// WriteRequestEnd consumes that set IFF the request-end commits settled model
// output — the durable predicate is exactly IsError == false (the completed and
// waiting_external dispositions, success being structurally exclusive with
// reschedule on the wire). Failed, interrupted, and rescheduled ends consume
// nothing, so user media re-derives and rides the next attempt or turn. This
// durable gate and the Runtime's hot ride disposition express ONE act and must
// change together; if they diverge, a live Runtime and a cold re-derivation disagree
// about the same ride (media silently spent, or double-ridden).
func validateTransientAttachmentsForConsumptionTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *bridgev1.RuntimeScope,
	refs []string,
) ([]string, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	if len(refs) > MaxProviderRequestAttachments {
		return nil, status.Error(codes.InvalidArgument, "too many consumed transient attachments")
	}
	placeholders := make([]string, 0, len(refs))
	args := []any{
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		scope.GetSessionThreadId(),
	}
	for i, ref := range refs {
		placeholders = append(placeholders, "$"+strconv.Itoa(i+4))
		args = append(args, ref)
	}
	rows, err := tx.Query(ctx,
		`SELECT attachment_ref, status
		   FROM session_transient_attachments
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND session_thread_id = $3
		    AND attachment_ref IN (`+strings.Join(placeholders, ",")+`)
		  FOR UPDATE`,
		args...,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	found := make(map[string]struct{}, len(refs))
	active := make([]string, 0, len(refs))
	for rows.Next() {
		var ref, attachmentStatus string
		if err := rows.Scan(&ref, &attachmentStatus); err != nil {
			return nil, err
		}
		found[ref] = struct{}{}
		if attachmentStatus == "active" {
			active = append(active, ref)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for _, ref := range refs {
		if _, ok := found[ref]; !ok {
			return nil, status.Error(codes.FailedPrecondition, "transient attachment cannot be consumed")
		}
	}
	return active, nil
}

// markTransientAttachmentsConsumedTx is Bridge's conversation-side transition
// site for the transient attachment status machine. Bridge owns activation and
// consumption:
//
//	status      meaning                                     transitions
//	uploading   bytes being written through blob APIs        -> staged | deleting
//	staged      committed by a tool, not yet model-visible    -> active | deleting
//	active      resolvable by the Gateway; may be consumed    -> consumed | deleting
//	consumed    spent by a settled-output request-end        (GC-eligible)
//	expired     TTL passed before consumption                (never written)
//	deleting    GC has claimed the row                       -> deleted
//	deleted     blob released                                 (terminal)
//	failed      write failed                                  (never written)
//
// The GC sweep reclaims deleting and consumed rows, plus expired uploading,
// staged, or active rows.
//
// The UPDATE flips 'active' -> 'consumed' ONLY (WHERE status = 'active'). A ref
// the caller already validated as present but in ANY non-active in-scope status
// (including uploading) settles as a status-preserving no-op, so a GC that raced
// ahead of a still-in-flight request can never roll back the request-end
// transaction; consumed-marking is bookkeeping, never a liveness gate on the
// settlement.
func markTransientAttachmentsConsumedTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *bridgev1.RuntimeScope,
	active []string,
	now time.Time,
) error {
	if len(active) == 0 {
		return nil
	}
	activePlaceholders := make([]string, 0, len(active))
	updateArgs := []any{
		now,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		scope.GetSessionThreadId(),
	}
	for index, ref := range active {
		activePlaceholders = append(activePlaceholders, "$"+strconv.Itoa(index+5))
		updateArgs = append(updateArgs, ref)
	}
	_, err := tx.Exec(ctx,
		`UPDATE session_transient_attachments
		    SET status = 'consumed', updated_at = $1
		  WHERE workspace_id = $2
		    AND session_id = $3
		    AND session_thread_id = $4
		    AND status = 'active'
		    AND attachment_ref IN (`+strings.Join(activePlaceholders, ",")+`)`,
		updateArgs...,
	)
	if err != nil {
		return err
	}
	return nil
}
