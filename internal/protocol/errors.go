package protocol

import (
	"fmt"
	"net/http"
	"slices"
)

type ErrorCode string

const (
	ErrorInvalidMessage           ErrorCode = "invalid_message"
	ErrorContentHashMismatch      ErrorCode = "content_hash_mismatch"
	ErrorCredentialInvalid        ErrorCode = "credential_invalid" //nolint:gosec
	ErrorCredentialExpired        ErrorCode = "credential_expired" //nolint:gosec
	ErrorCredentialRevoked        ErrorCode = "credential_revoked" //nolint:gosec
	ErrorInstanceUnavailable      ErrorCode = "instance_unavailable"
	ErrorCLIUpgradeRequired       ErrorCode = "cli_upgrade_required"
	ErrorDriveAccessDenied        ErrorCode = "drive_access_denied"
	ErrorNotFound                 ErrorCode = "not_found"
	ErrorContentNotFound          ErrorCode = "content_not_found"
	ErrorConnectionConflict       ErrorCode = "connection_conflict"
	ErrorPreviousConnectionActive ErrorCode = "previous_connection_active"
	ErrorStaleConnection          ErrorCode = "stale_connection"
	ErrorStaleBinding             ErrorCode = "stale_binding"
	ErrorContentMissing           ErrorCode = "content_missing"
	ErrorMessageConflict          ErrorCode = "message_conflict"
	ErrorUnknownInstruction       ErrorCode = "unknown_instruction"
	ErrorDriveCursorExpired       ErrorCode = "drive_cursor_expired"
	ErrorRequestTooLarge          ErrorCode = "request_too_large"
	ErrorFileTooLarge             ErrorCode = "file_too_large"
	ErrorRangeNotSatisfiable      ErrorCode = "range_not_satisfiable"
	ErrorRateLimited              ErrorCode = "rate_limited"
)

var ClientErrors = map[ErrorCode]int{
	ErrorInvalidMessage:           http.StatusBadRequest,
	ErrorContentHashMismatch:      http.StatusBadRequest,
	ErrorCredentialInvalid:        http.StatusUnauthorized,
	ErrorCredentialExpired:        http.StatusUnauthorized,
	ErrorCredentialRevoked:        http.StatusUnauthorized,
	ErrorInstanceUnavailable:      http.StatusForbidden,
	ErrorCLIUpgradeRequired:       http.StatusForbidden,
	ErrorDriveAccessDenied:        http.StatusForbidden,
	ErrorNotFound:                 http.StatusNotFound,
	ErrorContentNotFound:          http.StatusNotFound,
	ErrorConnectionConflict:       http.StatusConflict,
	ErrorPreviousConnectionActive: http.StatusConflict,
	ErrorStaleConnection:          http.StatusConflict,
	ErrorStaleBinding:             http.StatusConflict,
	ErrorContentMissing:           http.StatusConflict,
	ErrorMessageConflict:          http.StatusConflict,
	ErrorUnknownInstruction:       http.StatusConflict,
	ErrorDriveCursorExpired:       http.StatusGone,
	ErrorRequestTooLarge:          http.StatusRequestEntityTooLarge,
	ErrorFileTooLarge:             http.StatusRequestEntityTooLarge,
	ErrorRangeNotSatisfiable:      http.StatusRequestedRangeNotSatisfiable,
	ErrorRateLimited:              http.StatusTooManyRequests,
}

func errorCodeNames() []string {
	names := make([]string, 0, len(ClientErrors))
	for code := range ClientErrors {
		names = append(names, string(code))
	}
	slices.Sort(names)
	return names
}

type ClientError struct {
	Status int
	Code   ErrorCode
}

var DriveTransferEndpoints = map[DriveTransferEndpoint][]ClientError{
	EndpointListFiles: transferErrors(),
	EndpointListChanges: append(transferErrors(),
		ClientError{http.StatusGone, ErrorDriveCursorExpired},
	),
	EndpointUploadContent: append(transferErrors(),
		ClientError{http.StatusBadRequest, ErrorContentHashMismatch},
		ClientError{http.StatusRequestEntityTooLarge, ErrorFileTooLarge},
		ClientError{http.StatusTooManyRequests, ErrorRateLimited},
	),
	EndpointCommit: append(transferErrors(),
		ClientError{http.StatusConflict, ErrorContentMissing},
		ClientError{http.StatusRequestEntityTooLarge, ErrorRequestTooLarge},
	),
	EndpointDownloadContent: append(transferErrors(),
		ClientError{http.StatusNotFound, ErrorContentNotFound},
		ClientError{http.StatusRequestedRangeNotSatisfiable, ErrorRangeNotSatisfiable},
	),
}

func transferErrors() []ClientError {
	return []ClientError{
		{http.StatusBadRequest, ErrorInvalidMessage},
		{http.StatusUnauthorized, ErrorCredentialExpired},
		{http.StatusUnauthorized, ErrorCredentialInvalid},
		{http.StatusUnauthorized, ErrorCredentialRevoked},
		{http.StatusForbidden, ErrorDriveAccessDenied},
		{http.StatusForbidden, ErrorInstanceUnavailable},
		{http.StatusConflict, ErrorStaleBinding},
		{http.StatusConflict, ErrorStaleConnection},
	}
}

type DecodeError struct {
	Pointer string
	Status  int
	Code    ErrorCode
	Reason  string
}

func (e *DecodeError) Error() string {
	return fmt.Sprintf("protocol: %s at %q", e.Reason, e.Pointer)
}

func invalid(ptr, reason string) *DecodeError {
	return &DecodeError{Pointer: ptr, Status: http.StatusBadRequest, Code: ErrorInvalidMessage, Reason: reason}
}

func tooManyValues() *DecodeError {
	return invalid("", "report over 524,288 JSON values")
}

func tooLarge(ptr, reason string) *DecodeError {
	return &DecodeError{Pointer: ptr, Status: http.StatusRequestEntityTooLarge, Code: ErrorRequestTooLarge, Reason: reason}
}
