package instance

import (
	"context"
	"log/slog"
)

const AuditEvent = "instance_credential_audit"

const (
	AuditIssue    = "issue"
	AuditRevoke   = "revoke"
	AuditFetch    = "fetch"
	AuditActivate = "activate"
)

type Actor struct {
	CredentialKind string
	CredentialID   string
}

func AuditCredentialOperation(ctx context.Context, logger *slog.Logger, actor Actor, instanceID, credentialID, operation string) {
	logger.InfoContext(ctx, AuditEvent,
		slog.String("actor.credential.kind", actor.CredentialKind),
		slog.String("actor.credential.id", actor.CredentialID),
		slog.String("instance.id", instanceID),
		slog.String("credential.id", credentialID),
		slog.String("operation", operation),
	)
}
