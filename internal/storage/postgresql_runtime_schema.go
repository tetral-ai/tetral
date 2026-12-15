package storage

const createPostgreSQLRuntimeIdentitiesTable = `CREATE TABLE runtime_identities (
 runtime_id TEXT NOT NULL CHECK (runtime_id <> ''),
 next_registration_order BIGINT NOT NULL DEFAULT 0 CHECK (next_registration_order >= 0),
 last_promoted_order BIGINT NOT NULL DEFAULT 0 CHECK (last_promoted_order >= 0 AND last_promoted_order <= next_registration_order),
 PRIMARY KEY (runtime_id)
)`

const createPostgreSQLRuntimeProcessesTable = `CREATE TABLE runtime_processes (
 runtime_id TEXT NOT NULL,
 runtime_process_id TEXT NOT NULL CHECK (runtime_process_id <> ''),
 registration_order BIGINT NOT NULL CHECK (registration_order > 0),
 registration_receipt TEXT NOT NULL CHECK (registration_receipt <> ''),
 address TEXT NOT NULL CHECK (address <> ''),
 capacity INTEGER NOT NULL CHECK (capacity > 0),
 phase TEXT NOT NULL DEFAULT 'starting' CHECK (phase IN ('starting', 'accepting', 'draining')),
 is_current BOOLEAN NOT NULL DEFAULT FALSE,
 registered_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 retired_at TIMESTAMPTZ,
 PRIMARY KEY (runtime_id, runtime_process_id),
 UNIQUE (runtime_id, registration_order),
 FOREIGN KEY (runtime_id) REFERENCES runtime_identities(runtime_id),
 CHECK (NOT is_current OR (phase IN ('accepting', 'draining') AND retired_at IS NULL))
)`

const createPostgreSQLRuntimeProcessesCurrentIndex = `CREATE UNIQUE INDEX idx_runtime_processes_current ON runtime_processes(runtime_id) WHERE is_current`

const createPostgreSQLRuntimeProcessLivenessTable = `CREATE TABLE public.runtime_process_liveness (
 runtime_id TEXT NOT NULL,
 runtime_process_id TEXT NOT NULL,
 reported_at TIMESTAMPTZ,
 PRIMARY KEY (runtime_id, runtime_process_id),
 FOREIGN KEY (runtime_id, runtime_process_id)
   REFERENCES public.runtime_processes(runtime_id, runtime_process_id)
   ON DELETE CASCADE
)`

const createPostgreSQLSessionRuntimeHandoffsTable = `CREATE TABLE session_runtime_handoffs (
 workspace_id TEXT NOT NULL,
 session_id TEXT NOT NULL,
 handoff_id TEXT NOT NULL CHECK (handoff_id <> ''),
 operation_id TEXT NOT NULL CHECK (operation_id <> ''),
 operation_digest TEXT NOT NULL CHECK (length(operation_digest) = 64),
 binding_id TEXT NOT NULL CHECK (binding_id <> ''),
 binding_generation BIGINT NOT NULL CHECK (binding_generation > 0),
 runtime_id TEXT NOT NULL,
 runtime_process_id TEXT NOT NULL,
 committed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY (workspace_id, session_id, handoff_id),
 UNIQUE (workspace_id, session_id, operation_id),
 UNIQUE (workspace_id, session_id, binding_id, binding_generation),
 FOREIGN KEY (workspace_id, session_id) REFERENCES sessions(workspace_id, id) ON DELETE CASCADE,
 FOREIGN KEY (runtime_id, runtime_process_id) REFERENCES runtime_processes(runtime_id, runtime_process_id)
)`

const createPostgreSQLSessionRuntimeHandoffThreadsTable = `CREATE TABLE session_runtime_handoff_threads (
 workspace_id TEXT NOT NULL,
 session_id TEXT NOT NULL,
 handoff_id TEXT NOT NULL,
 session_thread_id TEXT NOT NULL,
 disposition TEXT NOT NULL CHECK (disposition IN ('idle', 'recover')),
 recovery_id TEXT,
 PRIMARY KEY (workspace_id, session_id, handoff_id, session_thread_id),
 FOREIGN KEY (workspace_id, session_id, handoff_id) REFERENCES session_runtime_handoffs(workspace_id, session_id, handoff_id) ON DELETE CASCADE,
 FOREIGN KEY (workspace_id, session_id, session_thread_id) REFERENCES session_threads(workspace_id, session_id, id) ON DELETE CASCADE,
 CHECK ((disposition = 'idle' AND recovery_id IS NULL) OR (disposition = 'recover' AND recovery_id IS NOT NULL AND recovery_id <> ''))
)`

const createPostgreSQLRuntimeProcessBindingsFunction = `CREATE FUNCTION public.tetral_runtime_process_bindings(text, text)
RETURNS TABLE(workspace_id text, session_id text)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog
AS $$ BEGIN
 PERFORM pg_catalog.set_config('tetral.runtime_retirement','true',true);
 RETURN QUERY SELECT b.workspace_id, b.session_id FROM public.session_runtime_bindings b
  WHERE b.runtime_id = $1 AND b.runtime_process_id = $2
  ORDER BY b.workspace_id, b.session_id;
 PERFORM pg_catalog.set_config('tetral.runtime_retirement','',true);
END $$`

const createPostgreSQLRuntimeProcessBindingsPolicy = `CREATE POLICY runtime_retirement ON session_runtime_bindings FOR SELECT USING (current_setting('tetral.runtime_retirement', true) = 'true')`

const revokePostgreSQLRuntimeProcessBindingsPublic = `REVOKE ALL ON FUNCTION public.tetral_runtime_process_bindings(text, text) FROM PUBLIC`

const createPostgreSQLSessionToolDispatchesTable = `CREATE TABLE session_tool_dispatches (
 workspace_id TEXT NOT NULL,
 session_id TEXT NOT NULL,
 message_id TEXT NOT NULL CHECK(message_id ~ '^msg_[0-9a-f]{16}$'),
 type TEXT NOT NULL CHECK(type IN ('tool.execute','tool.stdin','tool.cancel','mcp.call')),
 session_thread_id TEXT NOT NULL,
 tool_use_event_id TEXT NOT NULL CHECK(char_length(tool_use_event_id)>=1),
 task_id TEXT NOT NULL CHECK(task_id ~ '^task_[0-9a-f]{16}$'),
 computer_id TEXT NOT NULL,
 instance_id TEXT,
 connection_id TEXT,
 binding_id TEXT,
 request_id TEXT,
 payload_json TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('waiting_instance','waiting_preparation','ready','reported','ended')),
 last_write_seq BIGINT CHECK(last_write_seq>=0),
 trace_context TEXT CHECK(trace_context ~ '^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$'),
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(message_id),
 FOREIGN KEY(workspace_id,session_id,session_thread_id) REFERENCES session_threads(workspace_id,session_id,id) ON DELETE CASCADE,
 FOREIGN KEY(workspace_id,session_id,computer_id) REFERENCES computers(workspace_id,session_id,id) ON DELETE CASCADE,
 CHECK((type='tool.execute')=(last_write_seq IS NOT NULL)),
 CHECK(state<>'waiting_instance' OR (type IN ('tool.execute','mcp.call') AND request_id IS NOT NULL)),
 CHECK(state<>'waiting_preparation' OR (type IN ('tool.execute','mcp.call') AND instance_id IS NOT NULL AND connection_id IS NOT NULL)),
 CHECK(state NOT IN ('ready','reported') OR (instance_id IS NOT NULL AND connection_id IS NOT NULL AND binding_id IS NOT NULL))
)`

const createPostgreSQLSessionToolReportsTable = `CREATE TABLE session_tool_reports (
 workspace_id TEXT NOT NULL,
 connection_id TEXT NOT NULL,
 message_id TEXT NOT NULL CHECK(char_length(message_id)>=1),
 request_message_id TEXT NOT NULL,
 session_id TEXT NOT NULL,
 binding_id TEXT NOT NULL,
 tool_use_event_id TEXT NOT NULL,
 task_id TEXT NOT NULL,
 kind TEXT NOT NULL CHECK(kind IN ('execution','control')),
 phase TEXT CHECK(phase IN ('running','terminal','rejected')),
 report_seq BIGINT CHECK(report_seq>0),
 body_json TEXT NOT NULL,
 created_at TIMESTAMPTZ NOT NULL,
 PRIMARY KEY(workspace_id,connection_id,message_id),
 FOREIGN KEY(workspace_id,connection_id) REFERENCES instance_connections(workspace_id,id),
 FOREIGN KEY(request_message_id) REFERENCES session_tool_dispatches(message_id) ON DELETE CASCADE,
 CHECK((kind='execution')=(phase IS NOT NULL)),
 CHECK(COALESCE(phase IN ('running','terminal'),FALSE)=(report_seq IS NOT NULL))
)`

func postgresqlToolDispatchTableSteps() []postgresqlSchemaStep {
	return []postgresqlSchemaStep{
		{"create_session_tool_dispatches", createPostgreSQLSessionToolDispatchesTable},
		{"index_session_tool_dispatches_connection_state", `CREATE INDEX idx_session_tool_dispatches_connection_state ON session_tool_dispatches(workspace_id,connection_id,state)`},
		{"index_session_tool_dispatches_request", `CREATE INDEX idx_session_tool_dispatches_request ON session_tool_dispatches(workspace_id,request_id)`},
		{"index_session_tool_dispatches_task", `CREATE INDEX idx_session_tool_dispatches_task ON session_tool_dispatches(workspace_id,session_id,task_id)`},
		{"create_session_tool_reports", createPostgreSQLSessionToolReportsTable},
		{"index_session_tool_reports_request", `CREATE INDEX idx_session_tool_reports_request ON session_tool_reports(request_message_id)`},
	}
}
