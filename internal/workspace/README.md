# internal/workspace

This package owns the workspace identity that flows through Engine after
authentication. The workspace is the isolation unit of every business
resource: each handler reads its workspace from the request context, and
PostgreSQL row-level security enforces the same boundary.

- The authentication middleware attaches the workspace (`WithContext`);
  handlers and stores read it with `FromContext` or `IDFromContext`. A client
  never supplies a workspace ID: it always comes from credential resolution.
- Without an attached workspace, callers fail closed
  (`ErrNoWorkspaceInContext`): no row is read or written, and nothing defaults
  to a seeded workspace.
- `MaxWorkspaceIDBytes` bounds a workspace ID at queue accept boundaries. Rows
  are deployment-owned, so it is a transport fuse, not an ID format or a
  workspace policy.
- `DefaultID` is a test fixture. Production schema initialization never
  creates it, and bootstrap must name an existing workspace row.
- `CreatedAt` is UTC RFC 3339 text, as on every other Engine timestamp.
