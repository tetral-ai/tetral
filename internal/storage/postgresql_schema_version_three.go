package storage

const alterPostgreSQLSessionsModelEfforts = `ALTER TABLE sessions
	ADD COLUMN model_efforts_json TEXT,
	ADD COLUMN needs_model_efforts BOOLEAN NOT NULL DEFAULT FALSE,
	ADD CONSTRAINT sessions_needs_model_efforts_key UNIQUE (workspace_id, id, needs_model_efforts),
	ADD CONSTRAINT sessions_model_efforts_shape CHECK (NOT needs_model_efforts OR model_efforts_json IS NOT NULL)`

const alterPostgreSQLSessionRuntimeBindingsModelEfforts = `ALTER TABLE session_runtime_bindings
	ADD COLUMN sends_model_efforts BOOLEAN NOT NULL DEFAULT FALSE,
	ADD CONSTRAINT session_runtime_bindings_sends_model_efforts_fk
		FOREIGN KEY (workspace_id, session_id, sends_model_efforts)
		REFERENCES sessions(workspace_id, id, needs_model_efforts) ON UPDATE CASCADE ON DELETE CASCADE`

const alterPostgreSQLSessionThreadsBackgroundSummary = `ALTER TABLE session_threads
	ADD COLUMN background_summary_binding_id TEXT`

func postgresqlVersionThreeSteps() []postgresqlSchemaStep {
	return []postgresqlSchemaStep{
		{"add_sessions_model_efforts", alterPostgreSQLSessionsModelEfforts},
		{"add_session_runtime_bindings_model_efforts", alterPostgreSQLSessionRuntimeBindingsModelEfforts},
		{"add_session_threads_background_summary", alterPostgreSQLSessionThreadsBackgroundSummary},
	}
}
