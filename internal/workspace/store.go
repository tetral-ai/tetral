package workspace

import (
	"context"
	"database/sql"
	"fmt"
)

// Store reads workspace metadata from the `workspaces` system table.
// This stage has no public workspace lifecycle API, so the store is
// intentionally read-only. The `workspaces` table itself is RLS-free
// because it is the workspace catalog, not a workspace-owned table. The
// separate Seeder is the only production exception: it creates the initial
// deployment-owned row without granting write capability to serving stores.
type Store struct {
	db *sql.DB
}

// NewStore constructs a Store backed by the given *sql.DB. The DB must already
// be initialized through storage.MigrateSchema, but workspace rows
// are deployment/bootstrap data created through Seeder, not schema
// initialization.
func NewStore(db *sql.DB) *Store {
	return &Store{db: db}
}

// Get returns the workspace with the given ID. Returns
// NotFoundError when the row does not exist.
func (s *Store) Get(ctx context.Context, id ID) (*Workspace, error) {
	var ws Workspace
	err := s.db.QueryRowContext(ctx,
		`SELECT id, type, name, created_at FROM workspaces WHERE id = $1`,
		string(id),
	).Scan(&ws.ID, &ws.Type, &ws.Name, &ws.CreatedAt)
	if err == sql.ErrNoRows {
		return nil, &NotFoundError{Message: fmt.Sprintf("workspace %s not found", id)}
	}
	if err != nil {
		return nil, err
	}
	return &ws, nil
}

// NotFoundError is returned by Store.Get when the requested workspace
// does not exist. Mapped to HTTP 404 by the centralized writeError.
type NotFoundError struct {
	Message string
}

func (e *NotFoundError) Error() string { return e.Message }
