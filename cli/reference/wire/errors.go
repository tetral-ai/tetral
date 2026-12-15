package wire

import (
	"slices"
	"strings"
)

type ErrorCode string

var errorStatus = map[ErrorCode]int{
	"invalid_message":            400,
	"content_hash_mismatch":      400,
	"credential_invalid":         401,
	"credential_expired":         401,
	"credential_revoked":         401,
	"instance_unavailable":       403,
	"cli_upgrade_required":       403,
	"drive_access_denied":        403,
	"not_found":                  404,
	"content_not_found":          404,
	"connection_conflict":        409,
	"previous_connection_active": 409,
	"stale_connection":           409,
	"stale_binding":              409,
	"content_missing":            409,
	"message_conflict":           409,
	"unknown_instruction":        409,
	"drive_cursor_expired":       410,
	"request_too_large":          413,
	"file_too_large":             413,
	"range_not_satisfiable":      416,
	"rate_limited":               429,
}

func (code ErrorCode) Status() int { return errorStatus[code] }

func (code *ErrorCode) check() error {
	_, known := errorStatus[*code]
	return want(known, "a code of the client error table")
}

const MissingContentMax = CommitMaxChanges

type ErrorBody struct {
	Code          ErrorCode     `json:"code"`
	Message       string        `json:"message"`
	RetryAfterMs  Opt[int64]    `json:"retry_after_ms,omitzero" wire:"min=0,max=45000"`
	MissingSha256 Opt[[]Sha256] `json:"missing_sha256,omitzero" wire:"min=1,max=10000,unique"`
}

func (ErrorBody) MaxBytes() int { return MessageMaxBytes }

func (body *ErrorBody) check() error {
	if err := want(body.RetryAfterMs.Set == (body.Code == "previous_connection_active"),
		"retry_after_ms exactly with previous_connection_active"); err != nil {
		return err
	}
	if err := want(body.MissingSha256.Set == (body.Code == "content_missing"),
		"missing_sha256 exactly with content_missing"); err != nil {
		return err
	}
	return rule(!strings.Contains(body.Message, ConnectionKeyPrefix), "error message holds a connection key")
}

func DecodeClientError(status int, input []byte) (ErrorBody, error) {
	body, err := Decode[ErrorBody](input)
	if err != nil {
		return body, err
	}
	if err := rule(body.Code.Status() == status, "error code not sent with this status"); err != nil {
		return body, classify(err)
	}
	return body, nil
}

type driveTransferErrorBody struct{ ErrorBody }

func (driveTransferErrorBody) MaxBytes() int { return CommitResponseMaxJSONBytes }

func DecodeDriveTransferError(endpoint DriveTransferEndpoint, status int, input []byte) (ErrorBody, error) {
	body, err := Decode[driveTransferErrorBody](input)
	if err != nil {
		return body.ErrorBody, err
	}
	sent := body.Code.Status() == status && slices.Contains(endpoint.Spec().Errors, body.Code)
	if err := rule(sent, "error code not sent by this endpoint with this status"); err != nil {
		return body.ErrorBody, classify(err)
	}
	return body.ErrorBody, nil
}

type DriveTransferEndpoint string

const (
	ListFiles       DriveTransferEndpoint = "list_files"
	ListChanges     DriveTransferEndpoint = "list_changes"
	UploadContent   DriveTransferEndpoint = "upload_content"
	Commit          DriveTransferEndpoint = "commit"
	DownloadContent DriveTransferEndpoint = "download_content"
)

var DriveTransferEndpoints = []DriveTransferEndpoint{ListFiles, ListChanges, UploadContent, Commit, DownloadContent}

type EndpointSpec struct {
	Method string
	Path   string
	Errors []ErrorCode
}

var accessErrors = []ErrorCode{"invalid_message", "credential_expired", "credential_invalid", "credential_revoked",
	"drive_access_denied", "instance_unavailable", "stale_binding", "stale_connection"}

func (endpoint DriveTransferEndpoint) Spec() EndpointSpec {
	with := func(codes ...ErrorCode) []ErrorCode { return append(slices.Clone(accessErrors), codes...) }
	switch endpoint {
	case ListFiles:
		return EndpointSpec{"GET", "/v1/client/drives/{drive_id}/files", with()}
	case ListChanges:
		return EndpointSpec{"GET", "/v1/client/drives/{drive_id}/changes", with("drive_cursor_expired")}
	case UploadContent:
		return EndpointSpec{"PUT", "/v1/client/drives/{drive_id}/content/{sha256}",
			with("content_hash_mismatch", "file_too_large", "rate_limited")}
	case Commit:
		return EndpointSpec{"POST", "/v1/client/drives/{drive_id}/commits", with("content_missing", "request_too_large")}
	case DownloadContent:
		return EndpointSpec{"GET", "/v1/client/drives/{drive_id}/content/{sha256}",
			with("content_not_found", "range_not_satisfiable")}
	}
	return EndpointSpec{}
}
