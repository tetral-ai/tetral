package storage

const createPostgreSQLInstancesTable = `CREATE TABLE instances (
 storage_sequence BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
 workspace_id TEXT NOT NULL REFERENCES workspaces(id),
 id TEXT NOT NULL,
 kind TEXT NOT NULL CHECK(kind IN ('user','cloud')),
 name TEXT CHECK(char_length(name) BETWEEN 1 AND 256),
 registration_state TEXT NOT NULL CHECK(registration_state IN ('active','deregistered')),
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 deregistered_at TIMESTAMPTZ,
 cli_version TEXT CHECK(char_length(cli_version)>=1),
 last_credential_reuse_credential_id TEXT,
 last_credential_reuse_at TIMESTAMPTZ,
 computer_id TEXT,
 session_id TEXT,
 unused BOOLEAN NOT NULL DEFAULT false,
 PRIMARY KEY(id),
 UNIQUE(workspace_id,id),
 CHECK((kind='user')=(name IS NOT NULL)),
 CHECK((kind='cloud')=(computer_id IS NOT NULL)),
 CHECK((computer_id IS NULL)=(session_id IS NULL)),
 CHECK(kind='cloud' OR NOT unused),
 CHECK((registration_state='deregistered')=(deregistered_at IS NOT NULL)),
 CHECK((last_credential_reuse_credential_id IS NULL)=(last_credential_reuse_at IS NULL))
)`

const createPostgreSQLInstanceCredentialsTable = `CREATE TABLE instance_credentials (
 storage_sequence BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
 workspace_id TEXT NOT NULL,
 instance_id TEXT NOT NULL,
 id TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('pending','active','revoked')),
 key_digest BYTEA UNIQUE CHECK(octet_length(key_digest)=32),
 issued_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 expires_at TIMESTAMPTZ NOT NULL,
 revoked_at TIMESTAMPTZ,
 revocation_cause TEXT CHECK(revocation_cause IN ('delete','deregistration','pending_activation','new_claim_returned','request_ended')),
 delivery TEXT NOT NULL CHECK(delivery IN ('response','stream','claim')),
 renewal_connection_id TEXT,
 replaces_credential_id TEXT,
 fetched_at TIMESTAMPTZ,
 used_at TIMESTAMPTZ,
 PRIMARY KEY(id),
 UNIQUE(workspace_id,id),
 FOREIGN KEY(workspace_id,instance_id) REFERENCES instances(workspace_id,id),
 FOREIGN KEY(workspace_id,replaces_credential_id) REFERENCES instance_credentials(workspace_id,id),
 CHECK(expires_at>issued_at),
 CHECK((state='revoked')=(revoked_at IS NOT NULL)),
 CHECK((revoked_at IS NULL)=(revocation_cause IS NULL)),
 CHECK((delivery='stream')=(renewal_connection_id IS NOT NULL)),
 CHECK((delivery='stream')=(replaces_credential_id IS NOT NULL)),
 CHECK(delivery='stream' OR fetched_at IS NULL),
 CHECK((key_digest IS NULL)=(delivery='stream' AND fetched_at IS NULL))
)`

const createPostgreSQLInstanceIdempotencyRecordsTable = `CREATE TABLE instance_idempotency_records (
 storage_sequence BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
 workspace_id TEXT NOT NULL,
 principal_credential_id TEXT NOT NULL CHECK(char_length(principal_credential_id) BETWEEN 1 AND 256),
 route TEXT NOT NULL CHECK(char_length(route) BETWEEN 1 AND 512),
 idempotency_key BYTEA NOT NULL CHECK(octet_length(idempotency_key) BETWEEN 1 AND 255),
 fingerprint BYTEA NOT NULL CHECK(octet_length(fingerprint)=32),
 instance_id TEXT NOT NULL,
 credential_id TEXT NOT NULL,
 status INTEGER NOT NULL CHECK(status IN (201,202)),
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(workspace_id,principal_credential_id,route,idempotency_key),
 FOREIGN KEY(workspace_id,instance_id) REFERENCES instances(workspace_id,id),
 FOREIGN KEY(workspace_id,credential_id) REFERENCES instance_credentials(workspace_id,id)
)`

const createPostgreSQLInstanceConnectionsTable = `CREATE TABLE instance_connections (
 storage_sequence BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
 workspace_id TEXT NOT NULL,
 instance_id TEXT NOT NULL,
 id TEXT NOT NULL CHECK(id ~ '^conn_[0-9a-f]{32}$'),
 credential_id TEXT NOT NULL,
 hub_replica TEXT NOT NULL CHECK(char_length(hub_replica) BETWEEN 1 AND 253),
 connected_at TIMESTAMPTZ NOT NULL,
 lease_expires_at TIMESTAMPTZ NOT NULL,
 stream_count INTEGER NOT NULL CHECK(stream_count>=1),
 ready_message_id TEXT,
 ready_fingerprint BYTEA CHECK(octet_length(ready_fingerprint)=32),
 ready_accepted_at TIMESTAMPTZ,
 ready_valid_for_ms INTEGER CHECK(ready_valid_for_ms BETWEEN 1 AND 45000),
 os TEXT CHECK(os IN ('linux','macos')),
 arch TEXT CHECK(arch IN ('x86_64','aarch64')),
 cli_version TEXT CHECK(char_length(cli_version)>=1),
 capabilities JSONB CHECK(jsonb_typeof(capabilities)='object'),
 ready_refused_code TEXT CHECK(ready_refused_code IN ('cli_upgrade_required')),
 ready_refused_message TEXT,
 last_heartbeat_message_id TEXT,
 last_heartbeat_fingerprint BYTEA CHECK(octet_length(last_heartbeat_fingerprint)=32),
 last_heartbeat_seq BIGINT CHECK(last_heartbeat_seq>0),
 last_heartbeat_at TIMESTAMPTZ,
 last_heartbeat_valid_for_ms INTEGER CHECK(last_heartbeat_valid_for_ms BETWEEN 1 AND 45000),
 ended_at TIMESTAMPTZ,
 end_cause TEXT CHECK(end_cause IN ('lease_expired','revoked','deregistered','disconnected')),
 last_issue_seq BIGINT NOT NULL DEFAULT 0 CHECK(last_issue_seq>=0),
 first_session_report_at TIMESTAMPTZ,
 PRIMARY KEY(id),
 UNIQUE(workspace_id,id),
 FOREIGN KEY(workspace_id,instance_id) REFERENCES instances(workspace_id,id),
 FOREIGN KEY(workspace_id,credential_id) REFERENCES instance_credentials(workspace_id,id),
 CHECK((ready_message_id IS NULL)=(ready_fingerprint IS NULL)),
 CHECK((ready_accepted_at IS NULL)=(ready_valid_for_ms IS NULL)),
 CHECK((ready_accepted_at IS NULL)=(os IS NULL) AND (os IS NULL)=(arch IS NULL) AND (arch IS NULL)=(cli_version IS NULL) AND (cli_version IS NULL)=(capabilities IS NULL)),
 CHECK((ready_refused_code IS NULL)=(ready_refused_message IS NULL)),
 CHECK(ready_accepted_at IS NULL OR ready_refused_code IS NULL),
 CHECK((ready_message_id IS NULL)=(ready_accepted_at IS NULL AND ready_refused_code IS NULL)),
 CHECK((last_heartbeat_message_id IS NULL)=(last_heartbeat_fingerprint IS NULL) AND (last_heartbeat_fingerprint IS NULL)=(last_heartbeat_seq IS NULL)
   AND (last_heartbeat_seq IS NULL)=(last_heartbeat_at IS NULL) AND (last_heartbeat_at IS NULL)=(last_heartbeat_valid_for_ms IS NULL)),
 CHECK(last_heartbeat_seq IS NULL OR ready_accepted_at IS NOT NULL),
 CHECK((ended_at IS NULL)=(end_cause IS NULL))
)`

const createPostgreSQLConnectionUpstreamMessagesTable = `CREATE TABLE connection_upstream_messages (
 storage_sequence BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
 workspace_id TEXT NOT NULL,
 connection_id TEXT NOT NULL,
 message_digest BYTEA NOT NULL CHECK(octet_length(message_digest)=32),
 message_id TEXT NOT NULL CHECK(char_length(message_id)>=1),
 route TEXT NOT NULL CHECK(char_length(route) BETWEEN 1 AND 128),
 fingerprint BYTEA NOT NULL CHECK(octet_length(fingerprint)=32),
 status INTEGER NOT NULL CHECK(status BETWEEN 200 AND 599),
 body BYTEA NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(workspace_id,connection_id,message_digest),
 FOREIGN KEY(workspace_id,connection_id) REFERENCES instance_connections(workspace_id,id)
)`

const createPostgreSQLConnectionInstructionsTable = `CREATE TABLE connection_instructions (
 storage_sequence BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
 workspace_id TEXT NOT NULL,
 connection_id TEXT NOT NULL,
 message_id TEXT NOT NULL CHECK(char_length(message_id)>=1),
 issue_seq BIGINT NOT NULL CHECK(issue_seq>0),
 type TEXT NOT NULL CHECK(type IN ('session.prepare','session.close','session.drives','tool.execute','tool.stdin','tool.cancel','mcp.call')),
 envelope BYTEA NOT NULL,
 trace_context TEXT CHECK(trace_context ~ '^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$'),
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 first_written_at TIMESTAMPTZ,
 reported_at TIMESTAMPTZ,
 PRIMARY KEY(message_id),
 UNIQUE(workspace_id,connection_id,issue_seq),
 FOREIGN KEY(workspace_id,connection_id) REFERENCES instance_connections(workspace_id,id)
)`

const createPostgreSQLConnectionProtocolErrorsTable = `CREATE TABLE connection_protocol_errors (
 storage_sequence BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
 workspace_id TEXT NOT NULL,
 connection_id TEXT NOT NULL,
 message_id TEXT NOT NULL CHECK(char_length(message_id)>=1),
 code TEXT NOT NULL CHECK(code IN ('message_conflict','invalid_message')),
 message BYTEA NOT NULL,
 request_message_id TEXT CHECK(char_length(request_message_id)>=1),
 created_at TIMESTAMPTZ NOT NULL,
 PRIMARY KEY(storage_sequence),
 FOREIGN KEY(workspace_id,connection_id) REFERENCES instance_connections(workspace_id,id)
)`

const createPostgreSQLInstanceMCPToolListsTable = `CREATE TABLE instance_mcp_tool_lists (
 workspace_id TEXT NOT NULL,
 instance_id TEXT NOT NULL,
 server TEXT NOT NULL CHECK(char_length(server)>=1),
 connection_id TEXT NOT NULL,
 seq BIGINT NOT NULL CHECK(seq>0),
 server_info_json TEXT NOT NULL,
 tools_json TEXT NOT NULL,
 error_json TEXT NOT NULL,
 reported_at TIMESTAMPTZ NOT NULL,
 PRIMARY KEY(workspace_id,instance_id,server),
 FOREIGN KEY(workspace_id,instance_id) REFERENCES instances(workspace_id,id)
)`

const createPostgreSQLAuthLookupConnectionKey = `CREATE FUNCTION public.tetral_auth_lookup_connection_key(bytea)
RETURNS TABLE(workspace_id text,instance_id text,credential_id text)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog
AS $$ BEGIN
 PERFORM pg_catalog.set_config('tetral.auth_lookup','true',true);
 RETURN QUERY SELECT c.workspace_id,c.instance_id,c.id FROM public.instance_credentials c WHERE c.key_digest=$1;
 PERFORM pg_catalog.set_config('tetral.auth_lookup','',true);
END $$`

const createPostgreSQLComputerHubInstructionPressure = `CREATE FUNCTION public.tetral_computer_hub_instruction_pressure()
RETURNS TABLE(in_progress bigint,queued bigint,oldest_queued_seconds double precision)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog
AS $$ BEGIN
 PERFORM pg_catalog.set_config('tetral.instruction_pressure','true',true);
 RETURN QUERY SELECT count(*) FILTER (WHERE i.first_written_at IS NOT NULL),
   count(*) FILTER (WHERE i.first_written_at IS NULL),
   COALESCE(GREATEST(0,EXTRACT(EPOCH FROM pg_catalog.clock_timestamp()-min(i.created_at) FILTER (WHERE i.first_written_at IS NULL)))::double precision,0)
  FROM public.instance_connections c JOIN public.connection_instructions i ON i.workspace_id=c.workspace_id AND i.connection_id=c.id
  WHERE c.ended_at IS NULL AND i.reported_at IS NULL;
 PERFORM pg_catalog.set_config('tetral.instruction_pressure','',true);
END $$`

func instructionPressurePolicy(table string) string {
	return `CREATE POLICY instruction_pressure ON ` + table + ` FOR SELECT USING (current_setting('tetral.instruction_pressure', true) = 'true' AND current_user = (SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = 'public.` + table + `'::regclass))`
}

const postgresqlInstanceCredentialsAuthLookupPredicate = `current_setting('tetral.auth_lookup', true) = 'true' AND current_user = (SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = 'public.instance_credentials'::regclass)`

func postgresqlInstanceTableSteps() []postgresqlSchemaStep {
	return []postgresqlSchemaStep{
		{"create_instances", createPostgreSQLInstancesTable},
		{"create_instance_credentials", createPostgreSQLInstanceCredentialsTable},
		{"create_instance_idempotency_records", createPostgreSQLInstanceIdempotencyRecordsTable},
		{"create_instance_connections", createPostgreSQLInstanceConnectionsTable},
		{"create_connection_upstream_messages", createPostgreSQLConnectionUpstreamMessagesTable},
		{"create_connection_protocol_errors", createPostgreSQLConnectionProtocolErrorsTable},
		{"create_connection_instructions", createPostgreSQLConnectionInstructionsTable},
		{"create_instance_mcp_tool_lists", createPostgreSQLInstanceMCPToolListsTable},
		{"foreign_key_instance_credentials_renewal_connection", `ALTER TABLE instance_credentials ADD FOREIGN KEY(workspace_id,renewal_connection_id) REFERENCES instance_connections(workspace_id,id)`},
		{"index_instances_workspace_seq", `CREATE INDEX idx_instances_workspace_seq ON instances(workspace_id,storage_sequence)`},
		{"index_instance_credentials_instance_seq", `CREATE INDEX idx_instance_credentials_instance_seq ON instance_credentials(workspace_id,instance_id,storage_sequence)`},
		{"index_instance_connections_instance_seq", `CREATE INDEX idx_instance_connections_instance_seq ON instance_connections(workspace_id,instance_id,storage_sequence)`},
		{"index_instance_connections_unended", `CREATE UNIQUE INDEX idx_instance_connections_unended ON instance_connections(workspace_id,instance_id) WHERE ended_at IS NULL`},
		{"index_instance_connections_lease", `CREATE INDEX idx_instance_connections_lease ON instance_connections(lease_expires_at) WHERE ended_at IS NULL`},
		{"index_connection_protocol_errors_connection", `CREATE INDEX idx_connection_protocol_errors_connection ON connection_protocol_errors(workspace_id,connection_id,storage_sequence)`},
		{"index_connection_instructions_unreported", `CREATE INDEX idx_connection_instructions_unreported ON connection_instructions(workspace_id,connection_id,issue_seq) WHERE reported_at IS NULL`},
	}
}

func postgresqlInstanceFunctionSteps() []postgresqlSchemaStep {
	return []postgresqlSchemaStep{
		{"rls_policy_auth_lookup_instance_credentials", `CREATE POLICY auth_lookup ON instance_credentials FOR SELECT USING (` + postgresqlInstanceCredentialsAuthLookupPredicate + `)`},
		{"create_auth_lookup_connection_key", createPostgreSQLAuthLookupConnectionKey},
		{"revoke_auth_lookup_connection_key_public", `REVOKE ALL ON FUNCTION public.tetral_auth_lookup_connection_key(bytea) FROM PUBLIC`},
		{"rls_policy_instruction_pressure_instance_connections", instructionPressurePolicy("instance_connections")},
		{"rls_policy_instruction_pressure_connection_instructions", instructionPressurePolicy("connection_instructions")},
		{"create_computer_hub_instruction_pressure", createPostgreSQLComputerHubInstructionPressure},
		{"revoke_computer_hub_instruction_pressure_public", `REVOKE ALL ON FUNCTION public.tetral_computer_hub_instruction_pressure() FROM PUBLIC`},
	}
}
