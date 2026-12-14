package computerhub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strconv"

	"github.com/tetral-ai/tetral/internal/hubstore"

	"github.com/go-chi/chi/v5"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/drive"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/workload"
)

const (
	routeDriveFiles   = "/v1/client/drives/{drive_id}/files"
	routeDriveChanges = "/v1/client/drives/{drive_id}/changes"
	routeDriveContent = "/v1/client/drives/{drive_id}/content/{sha256}"
	routeDriveCommits = "/v1/client/drives/{drive_id}/commits"
)

func (h *clientHandler) checkTransfer(ctx context.Context, id hubstore.ClientIdentity, request hubstore.TransferRequest) (computer.Binding, error) {
	var binding computer.Binding
	binding, err := h.store().CheckTransfer(ctx, id, request)
	return binding, err
}

func firstFailure(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func writeTransferFailure(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, drive.ErrDriveNotFound):
		writeClientAnswer(w, hubstore.ErrorAnswer(protocol.ErrorDriveAccessDenied, "the drive no longer exists"))
	case errors.Is(err, drive.ErrCursorExpired):
		writeClientAnswer(w, hubstore.ErrorAnswer(protocol.ErrorDriveCursorExpired, "the cursor is older than the drive's oldest listed change"))
	case errors.Is(err, drive.ErrNotFound):
		writeClientAnswer(w, hubstore.ErrorAnswer(protocol.ErrorContentNotFound, "no kept version of this drive names this content"))
	default:
		writeClientFailure(w, r, err)
	}
}

func (h *clientHandler) listDriveFiles(w http.ResponseWriter, r *http.Request) {
	ctx, id := r.Context(), identityOf(r)
	params, paramsErr := protocol.DecodeDrivePathParams(map[string]string{"drive_id": chi.URLParam(r, "drive_id")})
	query, queryErr := protocol.DecodeListFilesQuery(r.URL.Query())
	if _, err := h.checkTransfer(ctx, id, hubstore.TransferRequest{DriveID: params.DriveID, ConnectionID: query.ConnectionID, BindingID: query.BindingID,
		Refusal: firstFailure(paramsErr, queryErr)}); err != nil {
		writeClientFailure(w, r, err)
		return
	}
	page, err := h.Drives.TransferFiles(ctx, id.Workspace, params.DriveID, query.AfterPath)
	if err != nil {
		writeTransferFailure(w, r, err)
		return
	}
	writeClientAnswer(w, hubstore.ClientAnswer{Status: http.StatusOK, Body: protocol.Encode(page)})
}

func (h *clientHandler) listDriveChanges(w http.ResponseWriter, r *http.Request) {
	ctx, id := r.Context(), identityOf(r)
	params, paramsErr := protocol.DecodeDrivePathParams(map[string]string{"drive_id": chi.URLParam(r, "drive_id")})
	query, queryErr := protocol.DecodeListChangesQuery(r.URL.Query())
	if _, err := h.checkTransfer(ctx, id, hubstore.TransferRequest{DriveID: params.DriveID, ConnectionID: query.ConnectionID, BindingID: query.BindingID,
		Refusal: firstFailure(paramsErr, queryErr)}); err != nil {
		writeClientFailure(w, r, err)
		return
	}
	page, err := h.Drives.TransferChanges(ctx, id.Workspace, params.DriveID, query.AfterSeq, query.AfterIndex)
	if err != nil {
		writeTransferFailure(w, r, err)
		return
	}
	writeClientAnswer(w, hubstore.ClientAnswer{Status: http.StatusOK, Body: protocol.Encode(page)})
}

type refusedTransfer struct {
	operation, driveID, connectionID, bindingID string
	failed                                      error
}

type transferAnswer struct {
	http.ResponseWriter
	status        int
	body          []byte
	quotesRequest bool
}

func (a *transferAnswer) WriteHeader(status int) {
	if a.status == 0 {
		a.status = status
	}
	a.ResponseWriter.WriteHeader(status)
}

func (a *transferAnswer) Write(p []byte) (int, error) {
	if a.status == 0 {
		a.status = http.StatusOK
	}
	if a.status >= http.StatusBadRequest {
		a.body = append(a.body, p...)
	}
	return a.ResponseWriter.Write(p)
}

func (h *clientHandler) logRefusal(ctx context.Context, refused *refusedTransfer, answer *transferAnswer) {
	var body struct {
		Code    protocol.ErrorCode `json:"code"`
		Message string             `json:"message"`
	}
	if answer.status < http.StatusBadRequest || answer.status >= http.StatusInternalServerError || json.Unmarshal(answer.body, &body) != nil {
		return
	}
	attrs := []any{slog.String("operation", refused.operation)}
	for _, field := range []struct{ name, value string }{{"drive.id", refused.driveID}, {"connection.id", refused.connectionID}, {"binding.id", refused.bindingID}} {
		if field.value != "" {
			attrs = append(attrs, slog.String(field.name, field.value))
		}
	}
	cause := body.Message
	if answer.quotesRequest {
		cause = "the request does not match its schema"
	}
	failure := errors.New(cause)
	if refused.failed != nil {
		failure = fmt.Errorf("%s: %w", cause, refused.failed)
	}
	workload.WriteFailure(ctx, h.logger, "drive.transfer_refused", string(body.Code), workload.CauseOf(failure), attrs...)
}

func contentParams(r *http.Request) (protocol.ContentPathParams, error) {
	return protocol.DecodeContentPathParams(map[string]string{"drive_id": chi.URLParam(r, "drive_id"), "sha256": chi.URLParam(r, "sha256")})
}

func (h *clientHandler) uploadDriveContent(w http.ResponseWriter, r *http.Request) {
	ctx, id := r.Context(), identityOf(r)
	params, paramsErr := contentParams(r)
	query, queryErr := protocol.DecodeCommonQuery(r.URL.Query())
	refused := &refusedTransfer{operation: "computer_hub.drive_upload"}
	answer := &transferAnswer{ResponseWriter: w}
	w = answer
	defer h.logRefusal(ctx, refused, answer)
	header := r.Header.Clone()
	if r.ContentLength >= 0 {
		header.Set("Content-Length", strconv.FormatInt(r.ContentLength, 10))
	}
	headers, headersErr := protocol.DecodeUploadContentRequestHeaders(header)
	if paramsErr == nil && queryErr == nil && headersErr == nil {
		refused.driveID, refused.connectionID, refused.bindingID = params.DriveID, query.ConnectionID, query.BindingID
	}
	if _, err := h.checkTransfer(ctx, id, hubstore.TransferRequest{DriveID: params.DriveID, ConnectionID: query.ConnectionID, BindingID: query.BindingID, Write: true,
		Refusal: firstFailure(paramsErr, queryErr, headersErr)}); err != nil {
		writeClientFailure(w, r, err)
		return
	}
	if err := protocol.CheckUploadLength(headers); err != nil {
		writeClientFailure(w, r, err)
		return
	}
	if retryAfter, stopped := httpapi.GrowthStopped(ctx); stopped {
		w.Header().Set("Retry-After", retryAfter)
		writeClientAnswer(w, hubstore.ErrorAnswer(protocol.ErrorRateLimited, "the server is short of disk space and takes no new content; retry after "+retryAfter+" seconds"))
		return
	}
	if err := h.Uploads.Take(ctx, id.Workspace, headers.ContentLength.Value); err != nil {
		var spent *drive.UploadRefusedError
		if !errors.As(err, &spent) {
			writeClientFailure(w, r, err)
			return
		}
		w.Header().Set("Retry-After", strconv.Itoa(spent.RetryAfterSeconds))
		writeClientAnswer(w, hubstore.ErrorAnswer(protocol.ErrorRateLimited, "the Workspace's upload budget is spent; retry after "+strconv.Itoa(spent.RetryAfterSeconds)+" seconds"))
		return
	}
	content, err := h.Drives.PutContent(ctx, id.Workspace, params.DriveID, r.Body, headers.ContentLength.Value, params.SHA256)
	switch {
	case errors.Is(err, drive.ErrContentHashMismatch):
		writeClientAnswer(w, hubstore.ErrorAnswer(protocol.ErrorContentHashMismatch, "the body's SHA-256 is not the URL's"))
		return
	case err != nil:
		writeTransferFailure(w, r, err)
		return
	}
	writeClientAnswer(w, hubstore.ClientAnswer{Status: http.StatusOK, Body: protocol.Encode(protocol.UploadContentResponse{ContentSHA256: content.SHA256, SizeBytes: content.SizeBytes})})
}

func (h *clientHandler) downloadDriveContent(w http.ResponseWriter, r *http.Request) {
	ctx, id := r.Context(), identityOf(r)
	params, paramsErr := contentParams(r)
	query, queryErr := protocol.DecodeCommonQuery(r.URL.Query())
	headers, headersErr := protocol.DecodeDownloadContentRequestHeaders(r.Header)
	if _, err := h.checkTransfer(ctx, id, hubstore.TransferRequest{DriveID: params.DriveID, ConnectionID: query.ConnectionID, BindingID: query.BindingID,
		Refusal: firstFailure(paramsErr, queryErr, headersErr)}); err != nil {
		writeClientFailure(w, r, err)
		return
	}
	held, err := h.Drives.FindContent(ctx, id.Workspace, params.DriveID, params.SHA256)
	if err != nil {
		writeTransferFailure(w, r, err)
		return
	}
	first, last, status := int64(0), held.SizeBytes-1, http.StatusOK
	if headers.Range.Set {
		var ok bool
		if first, last, ok = headers.Range.Value.Answer(held.SizeBytes); !ok {
			writeClientAnswer(w, hubstore.ErrorAnswer(protocol.ErrorRangeNotSatisfiable, "the range selects no byte of the content"))
			return
		}
		status = http.StatusPartialContent
		w.Header().Set("Content-Range", "bytes "+strconv.FormatInt(first, 10)+"-"+strconv.FormatInt(last, 10)+"/"+strconv.FormatInt(held.SizeBytes, 10))
	}
	body, err := h.Drives.OpenRange(ctx, held, first, last-first+1)
	if err != nil {
		writeTransferFailure(w, r, err)
		return
	}
	defer func() { _ = body.Close() }()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(last-first+1, 10))
	w.WriteHeader(status)
	_, _ = io.Copy(w, body)
}

func (h *clientHandler) commitDriveChanges(w http.ResponseWriter, r *http.Request) {
	ctx, id := r.Context(), identityOf(r)
	params, paramsErr := protocol.DecodeDrivePathParams(map[string]string{"drive_id": chi.URLParam(r, "drive_id")})
	refused := &refusedTransfer{operation: "computer_hub.drive_commit"}
	answer := &transferAnswer{ResponseWriter: w}
	w = answer
	defer h.logRefusal(ctx, refused, answer)
	var body []byte
	if r.ContentLength <= protocol.CommitRequestMaxJSONBytes {
		var err error
		if body, err = io.ReadAll(io.LimitReader(r.Body, protocol.CommitRequestMaxJSONBytes+1)); err != nil {
			refused.failed = err
			writeClientAnswer(w, hubstore.ErrorAnswer(protocol.ErrorInvalidMessage, "the request body could not be read"))
			return
		}
	}
	var refusal error
	request, bodyErr := protocol.DecodeCommitRequest(body)
	if r.ContentLength > protocol.CommitRequestMaxJSONBytes || len(body) > protocol.CommitRequestMaxJSONBytes {
		refusal = hubstore.Refuse(protocol.ErrorRequestTooLarge, "the commit body exceeds 16 MiB")
	} else {
		refusal = firstFailure(paramsErr, bodyErr)
	}
	if refusal == nil {
		refused.driveID, refused.connectionID, refused.bindingID = params.DriveID, request.ConnectionID, request.BindingID
	}
	binding, err := h.checkTransfer(ctx, id, hubstore.TransferRequest{DriveID: params.DriveID, ConnectionID: request.ConnectionID, BindingID: request.BindingID, Write: true, Refusal: refusal})
	if err == nil {
		err = protocol.CheckCommitChanges(request)
	}
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	if _, stopped := httpapi.GrowthStopped(ctx); stopped && slices.ContainsFunc(request.Changes, writesAFile) {
		httpapi.RefuseGrowth(w, r)
		return
	}
	result, err := h.Drives.Commit(ctx, id.Workspace, params.DriveID, drive.Writer{Kind: drive.WriterSession, ID: binding.SessionID, ComputerID: binding.ComputerID},
		drive.ModeMachine, commitChanges(request.Changes))
	var missing *drive.ContentMissingError
	switch {
	case errors.As(err, &missing):
		writeClientAnswer(w, hubstore.ClientAnswer{Status: http.StatusConflict, Body: protocol.Encode(protocol.ErrorBody{Code: protocol.ErrorContentMissing,
			Message: "the drive does not hold the content of a write", MissingSHA256: protocol.Some(missing.MissingSHA256)})})
		return
	case err != nil:
		writeTransferFailure(w, r, err)
		return
	}
	writeClientAnswer(w, hubstore.ClientAnswer{Status: http.StatusOK, Body: protocol.Encode(commitResponse(result))})
}

func writesAFile(change protocol.CommitChange) bool {
	_, write := change.(protocol.WriteChange)
	return write
}

func commitChanges(changes []protocol.CommitChange) []drive.Change {
	mapped := make([]drive.Change, 0, len(changes))
	for _, change := range changes {
		switch change := change.(type) {
		case protocol.WriteChange:
			base := drive.Base{Kind: drive.BaseMustNotExist}
			if !change.BaseSHA256.Null {
				base = drive.Base{Kind: drive.BaseHash, SHA256: change.BaseSHA256.Value}
			}
			mapped = append(mapped, drive.Change{Path: change.Path, Base: base, ContentSHA256: change.ContentSHA256, Executable: change.Executable})
		case protocol.DeleteChange:
			mapped = append(mapped, drive.Change{Path: change.Path, Delete: true, Base: drive.Base{Kind: drive.BaseHash, SHA256: change.BaseSHA256}})
		}
	}
	return mapped
}

func commitResponse(result drive.CommitResult) protocol.CommitResponse {
	response := protocol.CommitResponse{Seq: protocol.Null[int64](), Results: make([]protocol.CommitResult, 0, len(result.Results))}
	if result.Seq != nil {
		response.Seq = protocol.Value(*result.Seq)
	}
	for _, outcome := range result.Results {
		if outcome.Accepted {
			version := protocol.Null[string]()
			if outcome.VersionID != nil {
				version = protocol.Value(*outcome.VersionID)
			}
			response.Results = append(response.Results, protocol.AcceptedResult{VersionID: version})
			continue
		}
		rejected := protocol.RejectedResult{Reason: string(outcome.Reason)}
		if outcome.Rule != "" {
			rejected.Rule = protocol.Some(outcome.Rule)
		}
		if current := outcome.Current; current != nil {
			content := protocol.Null[string]()
			if current.ContentSHA256 != nil {
				content = protocol.Value(*current.ContentSHA256)
			}
			rejected.Current = protocol.Some(protocol.CurrentVersion{VersionID: current.VersionID, ContentSHA256: content, SizeBytes: current.SizeBytes,
				Executable: current.Executable, Writer: driveWriter(current.Writer)})
		}
		response.Results = append(response.Results, rejected)
	}
	return response
}

func driveWriter(writer drive.Writer) protocol.DriveWriter {
	mapped := protocol.DriveWriter{Type: string(writer.Kind)}
	switch writer.Kind {
	case drive.WriterAPIKey:
		mapped.APIKeyID = writer.ID
	case drive.WriterUser:
		mapped.UserID = writer.ID
	case drive.WriterServiceAccount:
		mapped.ServiceAccountID = writer.ID
	case drive.WriterSession:
		mapped.SessionID, mapped.ComputerID = writer.ID, writer.ComputerID
	}
	return mapped
}
