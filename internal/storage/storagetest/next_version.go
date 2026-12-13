package storagetest

import "github.com/tetral-ai/tetral/internal/storage"

const NextVersionBarrierLock int64 = 7090020

func SimulatedNextVersion() storage.SchemaMigration {
	return storage.SchemaMigration{Statements: []string{
		`SELECT pg_advisory_xact_lock(7090020)`,
		`CREATE TABLE session_notes (
			workspace_id TEXT NOT NULL,
			id TEXT NOT NULL,
			session_id TEXT NOT NULL,
			body TEXT NOT NULL,
			CONSTRAINT session_notes_pkey PRIMARY KEY (workspace_id, id),
			CONSTRAINT session_notes_session_fk FOREIGN KEY (workspace_id, session_id) REFERENCES sessions (workspace_id, id) ON DELETE CASCADE
		)`,
		`ALTER TABLE session_notes ENABLE ROW LEVEL SECURITY`,
		`ALTER TABLE session_notes FORCE ROW LEVEL SECURITY`,
		`CREATE POLICY workspace_isolation ON session_notes
			USING (workspace_id = current_setting('tetral.workspace_id', true))
			WITH CHECK (workspace_id = current_setting('tetral.workspace_id', true))`,
		`ALTER TABLE sessions ADD COLUMN note_count BIGINT`,
		`ALTER TABLE sessions ADD CONSTRAINT sessions_note_count_shape CHECK (note_count IS NULL OR note_count >= 0)`,
		`CREATE TABLE release_marks (name TEXT NOT NULL, CONSTRAINT release_marks_pkey PRIMARY KEY (name))`,
	}}
}
