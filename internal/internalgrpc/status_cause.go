package internalgrpc

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func StatusWithCause(code codes.Code, message string, cause error) error {
	return &statusWithCause{status: status.New(code, message), cause: cause}
}

type statusWithCause struct {
	status *status.Status
	cause  error
}

func (e *statusWithCause) Error() string { return e.status.Err().Error() }

func (e *statusWithCause) GRPCStatus() *status.Status { return e.status }

func (e *statusWithCause) RecordedCause() error { return e.cause }
