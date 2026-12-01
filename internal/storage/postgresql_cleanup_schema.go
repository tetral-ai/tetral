package storage

const createPostgreSQLCleanupScheduleCursorTable = `CREATE TABLE cleanup_schedule_cursor (
 singleton BOOLEAN PRIMARY KEY CHECK (singleton),
 owner_generation BIGINT NOT NULL DEFAULT 0 CHECK (owner_generation >= 0),
 cycle_cutoff TIMESTAMPTZ NULL,
 after_cleanup_at TIMESTAMPTZ NULL,
 after_session_id TEXT NULL,
 CONSTRAINT cleanup_schedule_cursor_progress_shape CHECK (
  (cycle_cutoff IS NULL AND after_cleanup_at IS NULL AND after_session_id IS NULL)
  OR (cycle_cutoff IS NOT NULL AND after_cleanup_at IS NULL AND after_session_id IS NULL)
  OR (cycle_cutoff IS NOT NULL AND after_cleanup_at IS NOT NULL AND after_session_id IS NOT NULL AND after_session_id <> '')
 )
)`

const seedPostgreSQLCleanupScheduleCursor = `INSERT INTO cleanup_schedule_cursor (singleton, owner_generation, cycle_cutoff, after_cleanup_at, after_session_id) VALUES (true, 0, NULL, NULL, NULL)`

const createPostgreSQLRuntimeStatusCleanupGlobalDueIndex = `CREATE INDEX idx_session_runtime_status_cleanup_global_due ON session_runtime_status(cleanup_after, session_id) WHERE status = 'idle' AND cleanup_job_id IS NULL AND binding_id IS NOT NULL`

const createPostgreSQLCleanupDiscoveryPolicy = `CREATE POLICY cleanup_discovery ON session_runtime_status
 FOR SELECT
 USING (current_setting('tetral.cleanup_discovery', true) = 'true' AND current_user = (SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = 'public.session_runtime_status'::regclass))`

const cleanupDueSessionsSelect = `SELECT s.workspace_id, s.session_id, s.cleanup_after
   FROM public.session_runtime_status s
  WHERE s.status = 'idle' AND s.cleanup_job_id IS NULL AND s.binding_id IS NOT NULL
    AND s.cleanup_after <= $1`

const cleanupDueSessionsFirstPage = cleanupDueSessionsSelect + `
  ORDER BY s.cleanup_after, s.session_id
  LIMIT $4`

const cleanupDueSessionsNextPage = cleanupDueSessionsSelect + `
    AND (s.cleanup_after, s.session_id) > ($2, $3)
  ORDER BY s.cleanup_after, s.session_id
  LIMIT $4`

const createPostgreSQLCleanupDueSessionsFunction = `CREATE FUNCTION public.tetral_cleanup_due_sessions(timestamptz, timestamptz, text, integer)
RETURNS TABLE(workspace_id text, session_id text, cleanup_after timestamptz)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog
AS $$ BEGIN
 PERFORM pg_catalog.set_config('tetral.cleanup_discovery','true',true);
 IF $1 IS NULL OR $1 > pg_catalog.clock_timestamp() THEN
  RAISE EXCEPTION 'invalid cleanup cycle cutoff' USING ERRCODE='22023';
 END IF;
 IF ($2 IS NULL) <> ($3 IS NULL) OR $3 = '' THEN
  RAISE EXCEPTION 'invalid cleanup discovery position' USING ERRCODE='22023';
 END IF;
 IF $4 IS NULL OR $4 < 1 OR $4 > 100 THEN
  RAISE EXCEPTION 'invalid cleanup discovery limit' USING ERRCODE='22023';
 END IF;
 IF $2 IS NULL THEN
  RETURN QUERY ` + cleanupDueSessionsFirstPage + `;
 ELSE
  RETURN QUERY ` + cleanupDueSessionsNextPage + `;
 END IF;
 PERFORM pg_catalog.set_config('tetral.cleanup_discovery','',true);
END $$`

const createPostgreSQLCleanupDriveDiscoveryPolicy = `CREATE POLICY cleanup_drive_discovery ON drives
 FOR SELECT
 USING (current_setting('tetral.cleanup_drive_discovery', true) = 'true' AND current_user = (SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = 'public.drives'::regclass))`

const createPostgreSQLCleanupDrivePageFunction = `CREATE FUNCTION public.tetral_cleanup_drive_page(text, text, integer)
RETURNS TABLE(workspace_id text, drive_id text)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog
AS $$ BEGIN
 PERFORM pg_catalog.set_config('tetral.cleanup_drive_discovery','true',true);
 IF ($1 IS NULL) <> ($2 IS NULL) OR $1 = '' OR $2 = '' THEN
  RAISE EXCEPTION 'invalid cleanup drive position' USING ERRCODE='22023';
 END IF;
 IF $3 IS NULL OR $3 < 1 OR $3 > 100 THEN
  RAISE EXCEPTION 'invalid cleanup drive limit' USING ERRCODE='22023';
 END IF;
 IF $1 IS NULL THEN
  RETURN QUERY SELECT d.workspace_id, d.drive_id FROM public.drives d
   ORDER BY d.workspace_id, d.drive_id LIMIT $3;
 ELSE
  RETURN QUERY SELECT d.workspace_id, d.drive_id FROM public.drives d
   WHERE (d.workspace_id, d.drive_id) > ($1, $2)
   ORDER BY d.workspace_id, d.drive_id LIMIT $3;
 END IF;
 PERFORM pg_catalog.set_config('tetral.cleanup_drive_discovery','',true);
END $$`

const createPostgreSQLCleanupDueBlobDiscoveryPolicy = `CREATE POLICY cleanup_due_blob_discovery ON drive_blob_cleanup
 FOR SELECT
 USING (current_setting('tetral.cleanup_due_blob_discovery', true) = 'true' AND current_user = (SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = 'public.drive_blob_cleanup'::regclass))`

const createPostgreSQLCleanupDueBlobWorkspacesFunction = `CREATE FUNCTION public.tetral_cleanup_due_blob_workspaces(text, integer)
RETURNS TABLE(workspace_id text)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog
AS $$ BEGIN
 PERFORM pg_catalog.set_config('tetral.cleanup_due_blob_discovery','true',true);
 IF $1 = '' THEN
  RAISE EXCEPTION 'invalid cleanup blob position' USING ERRCODE='22023';
 END IF;
 IF $2 IS NULL OR $2 < 1 OR $2 > 100 THEN
  RAISE EXCEPTION 'invalid cleanup blob limit' USING ERRCODE='22023';
 END IF;
 IF $1 IS NULL THEN
  RETURN QUERY SELECT DISTINCT c.workspace_id FROM public.drive_blob_cleanup c
   WHERE c.delete_after <= pg_catalog.clock_timestamp() ORDER BY c.workspace_id LIMIT $2;
 ELSE
  RETURN QUERY SELECT DISTINCT c.workspace_id FROM public.drive_blob_cleanup c
   WHERE c.workspace_id > $1 AND c.delete_after <= pg_catalog.clock_timestamp() ORDER BY c.workspace_id LIMIT $2;
 END IF;
 PERFORM pg_catalog.set_config('tetral.cleanup_due_blob_discovery','',true);
END $$`

const createPostgreSQLCleanupConnectionDiscoveryPolicy = `CREATE POLICY cleanup_connection_discovery ON instance_connections
 FOR SELECT
 USING (current_setting('tetral.cleanup_connection_discovery', true) = 'true' AND current_user = (SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = 'public.instance_connections'::regclass))`

const createPostgreSQLCleanupExpiredConnectionsFunction = `CREATE FUNCTION public.tetral_cleanup_expired_connections(timestamptz, integer)
RETURNS TABLE(workspace_id text, connection_id text)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog
AS $$ BEGIN
 PERFORM pg_catalog.set_config('tetral.cleanup_connection_discovery','true',true);
 RETURN QUERY SELECT c.workspace_id, c.id FROM public.instance_connections c
  WHERE c.ended_at IS NULL AND c.lease_expires_at < LEAST($1, pg_catalog.clock_timestamp())
  ORDER BY c.lease_expires_at, c.workspace_id, c.id
  LIMIT LEAST(GREATEST(COALESCE($2, 256), 1), 256);
 PERFORM pg_catalog.set_config('tetral.cleanup_connection_discovery','',true);
END $$`

const createPostgreSQLCleanupRequestDiscoveryPolicy = `CREATE POLICY cleanup_request_discovery ON computer_requests
 FOR SELECT
 USING (current_setting('tetral.cleanup_request_discovery', true) = 'true' AND current_user = (SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = 'public.computer_requests'::regclass))`

const createPostgreSQLCleanupDueRequestsFunction = `CREATE FUNCTION public.tetral_cleanup_due_requests(timestamptz, timestamptz, integer)
RETURNS TABLE(workspace_id text, request_id text)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog
AS $$ BEGIN
 PERFORM pg_catalog.set_config('tetral.cleanup_request_discovery','true',true);
 RETURN QUERY SELECT r.workspace_id, r.id FROM public.computer_requests r
  WHERE r.state IN ('pending','claimed')
    AND ((r.state = 'claimed' AND r.claimed_at < LEAST($1, pg_catalog.clock_timestamp()))
      OR (r.state = 'pending' AND r.pending_since < LEAST($2, pg_catalog.clock_timestamp())))
  ORDER BY CASE WHEN r.state = 'claimed' THEN r.claimed_at ELSE r.pending_since END, r.workspace_id, r.id
  LIMIT LEAST(GREATEST(COALESCE($3, 256), 1), 256);
 PERFORM pg_catalog.set_config('tetral.cleanup_request_discovery','',true);
END $$`

func postgresqlCleanupScheduleTableSteps() []postgresqlSchemaStep {
	return []postgresqlSchemaStep{
		{"create_cleanup_schedule_cursor", createPostgreSQLCleanupScheduleCursorTable},
		{"seed_cleanup_schedule_cursor", seedPostgreSQLCleanupScheduleCursor},
	}
}

func postgresqlCleanupDiscoverySteps() []postgresqlSchemaStep {
	return []postgresqlSchemaStep{
		{"rls_policy_cleanup_discovery_drop", "DROP POLICY IF EXISTS cleanup_discovery ON session_runtime_status"},
		{"rls_policy_cleanup_discovery", createPostgreSQLCleanupDiscoveryPolicy},
		{"create_cleanup_due_sessions", createPostgreSQLCleanupDueSessionsFunction},
		{"revoke_cleanup_due_sessions_public", `REVOKE ALL ON FUNCTION public.tetral_cleanup_due_sessions(timestamptz, timestamptz, text, integer) FROM PUBLIC`},
		{"rls_policy_cleanup_drive_discovery_drop", "DROP POLICY IF EXISTS cleanup_drive_discovery ON drives"},
		{"rls_policy_cleanup_drive_discovery", createPostgreSQLCleanupDriveDiscoveryPolicy},
		{"create_cleanup_drive_page", createPostgreSQLCleanupDrivePageFunction},
		{"revoke_cleanup_drive_page_public", `REVOKE ALL ON FUNCTION public.tetral_cleanup_drive_page(text, text, integer) FROM PUBLIC`},
		{"rls_policy_cleanup_due_blob_discovery_drop", "DROP POLICY IF EXISTS cleanup_due_blob_discovery ON drive_blob_cleanup"},
		{"rls_policy_cleanup_due_blob_discovery", createPostgreSQLCleanupDueBlobDiscoveryPolicy},
		{"create_cleanup_due_blob_workspaces", createPostgreSQLCleanupDueBlobWorkspacesFunction},
		{"revoke_cleanup_due_blob_workspaces_public", `REVOKE ALL ON FUNCTION public.tetral_cleanup_due_blob_workspaces(text, integer) FROM PUBLIC`},
		{"rls_policy_cleanup_connection_discovery_drop", "DROP POLICY IF EXISTS cleanup_connection_discovery ON instance_connections"},
		{"rls_policy_cleanup_connection_discovery", createPostgreSQLCleanupConnectionDiscoveryPolicy},
		{"create_cleanup_expired_connections", createPostgreSQLCleanupExpiredConnectionsFunction},
		{"revoke_cleanup_expired_connections_public", `REVOKE ALL ON FUNCTION public.tetral_cleanup_expired_connections(timestamptz, integer) FROM PUBLIC`},
		{"rls_policy_cleanup_request_discovery_drop", "DROP POLICY IF EXISTS cleanup_request_discovery ON computer_requests"},
		{"rls_policy_cleanup_request_discovery", createPostgreSQLCleanupRequestDiscoveryPolicy},
		{"create_cleanup_due_requests", createPostgreSQLCleanupDueRequestsFunction},
		{"revoke_cleanup_due_requests_public", `REVOKE ALL ON FUNCTION public.tetral_cleanup_due_requests(timestamptz, timestamptz, integer) FROM PUBLIC`},
	}
}
