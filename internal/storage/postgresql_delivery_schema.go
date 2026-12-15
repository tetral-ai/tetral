package storage

import (
	"strconv"

	"github.com/tetral-ai/tetral/internal/runtimeinput"
)

const deliveryDiscoveryPredicate = "current_setting('tetral.delivery_discovery', true) = 'true'"

var deliveryDiscoveryTables = []string{"session_runtime_inbox", "session_threads", "session_runtime_bindings", "sessions", "session_machine_messages"}

const (
	createPostgreSQLInboxOwedIndex   = `CREATE INDEX idx_session_runtime_inbox_owed ON session_runtime_inbox(workspace_id, session_id) WHERE status IN ('queued', 'delivering')`
	createPostgreSQLThreadsOwedIndex = `CREATE INDEX idx_session_threads_owed ON session_threads(workspace_id, session_id) WHERE recovery_id IS NOT NULL OR run_interrupted_by IS NOT NULL`
	createPostgreSQLDeleteOwedIndex  = `CREATE INDEX idx_sessions_delete_cleanup_owed ON sessions(workspace_id, id) WHERE lifecycle_state = 'deleted' AND delete_cleanup_id IS NOT NULL AND delete_cleanup_finished_at IS NULL`
)

var createPostgreSQLDeliveryDueSessionsFunction = `CREATE FUNCTION public.tetral_delivery_due_sessions(text, text, integer)
RETURNS TABLE(workspace_id text, session_id text, urgent boolean)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog
AS $$ BEGIN
 PERFORM pg_catalog.set_config('tetral.delivery_discovery','true',true);
 IF ($1 IS NULL) <> ($2 IS NULL) THEN
  RAISE EXCEPTION 'invalid delivery discovery position' USING ERRCODE='22023';
 END IF;
 IF $3 IS NULL OR $3 < 1 OR $3 > 256 THEN
  RAISE EXCEPTION 'invalid delivery discovery limit' USING ERRCODE='22023';
 END IF;
 RETURN QUERY SELECT d.workspace_id, d.session_id, EXISTS (
    SELECT 1 FROM public.session_runtime_inbox u
     WHERE u.workspace_id = d.workspace_id AND u.session_id = d.session_id
       AND u.status IN ('queued', 'delivering') AND u.input_kind = 'interrupt_control' AND NOT u.delivery_refused) FROM (
   SELECT i.workspace_id, i.session_id FROM public.session_runtime_inbox i
     JOIN public.sessions s ON s.workspace_id = i.workspace_id AND s.id = i.session_id
    WHERE i.status IN ('queued', 'delivering')
      AND NOT i.delivery_refused
      AND NOT (i.run_id IS NOT NULL AND i.input_kind <> 'interrupt_control' AND i.delivery_tries >= ` + strconv.Itoa(runtimeinput.MaxDeliveryTries) + `)
      AND s.lifecycle_state <> 'deleted' AND s.status <> 'terminated'
      AND (i.input_kind NOT IN ('machine_message', 'drive_sync')
           OR EXISTS (SELECT 1 FROM public.session_runtime_bindings b
                       WHERE b.workspace_id = i.workspace_id AND b.session_id = i.session_id)
           OR EXISTS (SELECT 1 FROM public.session_machine_messages m
                       WHERE m.workspace_id = i.workspace_id AND m.session_id = i.session_id
                         AND m.runtime_input_id = i.runtime_input_id AND m.change IN ('added', 'removed'))
           OR i.delivery_tries > 0)
   UNION
   SELECT t.workspace_id, t.session_id FROM public.session_threads t
     JOIN public.sessions s ON s.workspace_id = t.workspace_id AND s.id = t.session_id
    WHERE (t.recovery_id IS NOT NULL OR t.run_interrupted_by IS NOT NULL)
      AND s.lifecycle_state <> 'deleted' AND s.status <> 'terminated'
   UNION
   SELECT b.workspace_id, b.session_id FROM public.session_runtime_bindings b
     JOIN public.sessions s ON s.workspace_id = b.workspace_id AND s.id = b.session_id
    WHERE s.config_generation > b.config_generation
      AND s.lifecycle_state <> 'deleted' AND s.status <> 'terminated'
   UNION
   SELECT s.workspace_id, s.id FROM public.sessions s
    WHERE s.lifecycle_state = 'deleted' AND s.delete_cleanup_id IS NOT NULL AND s.delete_cleanup_finished_at IS NULL
  ) d
  WHERE $1 IS NULL OR (d.workspace_id, d.session_id) > ($1, $2)
  ORDER BY d.workspace_id, d.session_id
  LIMIT $3;
 PERFORM pg_catalog.set_config('tetral.delivery_discovery','',true);
END $$`

func postgresqlDeliveryIndexSteps() []postgresqlSchemaStep {
	return []postgresqlSchemaStep{
		{"index_session_runtime_inbox_owed", createPostgreSQLInboxOwedIndex},
		{"index_session_threads_owed", createPostgreSQLThreadsOwedIndex},
		{"index_sessions_delete_cleanup_owed", createPostgreSQLDeleteOwedIndex},
	}
}

func postgresqlDeliveryDiscoverySteps() []postgresqlSchemaStep {
	var steps []postgresqlSchemaStep
	for _, table := range deliveryDiscoveryTables {
		steps = append(steps,
			postgresqlSchemaStep{"rls_policy_delivery_discovery_drop_" + table, "DROP POLICY IF EXISTS delivery_discovery ON " + table},
			postgresqlSchemaStep{"rls_policy_delivery_discovery_" + table, "CREATE POLICY delivery_discovery ON " + table + " FOR SELECT USING (" + deliveryDiscoveryPredicate + ")"},
		)
	}
	return append(steps,
		postgresqlSchemaStep{"create_delivery_due_sessions", createPostgreSQLDeliveryDueSessionsFunction},
		postgresqlSchemaStep{"revoke_delivery_due_sessions_public", `REVOKE ALL ON FUNCTION public.tetral_delivery_due_sessions(text, text, integer) FROM PUBLIC`},
	)
}
