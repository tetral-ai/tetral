package workspace

import (
	"context"
	"errors"
)

type ID string

const MaxWorkspaceIDBytes = 128

func (i ID) String() string { return string(i) }

const DefaultID ID = "default"

type Workspace struct {
	ID        ID     `json:"id"`
	Type      string `json:"type"`
	Name      string `json:"name"`
	CreatedAt string `json:"created_at"`
}

var ErrNoWorkspaceInContext = errors.New("workspace: request context carries no authenticated workspace")

type contextKey struct{}

func WithContext(ctx context.Context, ws Workspace) context.Context {
	return context.WithValue(ctx, contextKey{}, ws)
}

func FromContext(ctx context.Context) (Workspace, bool) {
	ws, ok := ctx.Value(contextKey{}).(Workspace)
	return ws, ok
}

func IDFromContext(ctx context.Context) (ID, bool) {
	ws, ok := FromContext(ctx)
	if !ok {
		return "", false
	}
	return ws.ID, true
}

func MustIDFromContext(ctx context.Context) (ID, error) {
	id, ok := IDFromContext(ctx)
	if !ok {
		return "", ErrNoWorkspaceInContext
	}
	return id, nil
}
