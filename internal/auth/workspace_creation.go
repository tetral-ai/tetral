package auth

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"unicode"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/workspace"
)

var (
	ErrWorkspaceExists  = errors.New("the workspace already exists")
	ErrWorkspaceMissing = errors.New("the workspace does not exist")
)

func CreateWorkspaceKey(ctx context.Context, db *sql.DB, workspaceName, name string) (*CreateAPIKeyResult, error) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" || runeCount(trimmed) > keyMetadataNameMaxRunes {
		return nil, &ValidationError{Message: "the key's name is empty or too long"}
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	if err := setAuthWorkspace(ctx, tx, workspace.ID(workspaceName)); err != nil {
		return nil, err
	}
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workspaces WHERE id=$1)`, workspaceName).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, ErrWorkspaceMissing
	}
	return issueIndependentKey(ctx, tx, workspace.ID(workspaceName), trimmed)
}

func ValidWorkspaceName(name string) error {
	switch {
	case name == "":
		return &ValidationError{Message: "the workspace name is empty"}
	case len(name) > workspace.MaxWorkspaceIDBytes:
		return &ValidationError{Message: "the workspace name is longer than 128 bytes"}
	case strings.ContainsRune(name, '/') || strings.IndexFunc(name, func(r rune) bool { return unicode.IsSpace(r) || !unicode.IsPrint(r) }) >= 0:
		return &ValidationError{Message: "the workspace name holds a slash, a space or an unprintable character"}
	}
	return nil
}

func CreateWorkspaceWithKey(ctx context.Context, db *sql.DB, name string) (string, error) {
	if err := ValidWorkspaceName(name); err != nil {
		return "", err
	}
	raw, err := GenerateAPIKey()
	if err != nil {
		return "", err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback() }()
	if err := setAuthWorkspace(ctx, tx, workspace.ID(name)); err != nil {
		return "", err
	}
	created, err := tx.ExecContext(ctx, `INSERT INTO workspaces (id, type, name, created_at) VALUES ($1, 'workspace', $1, clock_timestamp()) ON CONFLICT (id) DO NOTHING`, name)
	if err != nil {
		return "", err
	}
	if rows, err := created.RowsAffected(); err != nil {
		return "", err
	} else if rows == 0 {
		return "", ErrWorkspaceExists
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO api_keys(id,workspace_id,name,key_prefix,key_digest,key_kind,authority_kind,created_at) VALUES($1,$2,'first',$3,$4,'standard','independent_key',clock_timestamp())`,
		id.New("ak_"), name, KeyPrefixFor(raw), DigestAPIKey(raw)); err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return raw, nil
}
