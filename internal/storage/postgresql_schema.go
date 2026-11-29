package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/tetral-ai/tetral/database"
)

const (
	createPostgreSQLSessionsTable = `CREATE TABLE IF NOT EXISTS sessions (
		storage_sequence BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
		workspace_id TEXT NOT NULL,
		id TEXT NOT NULL,
		main_thread_id TEXT,
		type TEXT NOT NULL,
		title TEXT,
		metadata_json TEXT NOT NULL DEFAULT '{}',
		status TEXT NOT NULL,
		lifecycle_state TEXT NOT NULL DEFAULT 'admitted',
		config_generation BIGINT NOT NULL DEFAULT 1,
		usage_json TEXT NOT NULL DEFAULT '{}',
		archived_at TIMESTAMPTZ,
		agent_id TEXT NOT NULL,
		agent_version_id TEXT NOT NULL,
		agent_version INTEGER NOT NULL,
		agent_config_hash TEXT NOT NULL DEFAULT '',
		vault_ids_json TEXT NOT NULL DEFAULT '[]',
		provider_access_json TEXT NOT NULL DEFAULT '{}',
		installed_tools_json TEXT NOT NULL DEFAULT '[]',
		delete_cleanup_id TEXT,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (workspace_id, id),
		UNIQUE (id),
		CONSTRAINT sessions_workspace_agent_fk
			FOREIGN KEY (workspace_id, agent_id) REFERENCES agents(workspace_id, id) ON DELETE RESTRICT,
		CONSTRAINT sessions_workspace_agent_version_fk
			FOREIGN KEY (workspace_id, agent_id, agent_version) REFERENCES agent_versions(workspace_id, agent_id, version) ON DELETE RESTRICT,
		CONSTRAINT sessions_workspace_agent_version_id_fk
			FOREIGN KEY (workspace_id, agent_id, agent_version, agent_version_id) REFERENCES agent_versions(workspace_id, agent_id, version, id) ON DELETE RESTRICT,
		CONSTRAINT sessions_status_shape CHECK (status IN ('idle', 'running', 'rescheduling', 'terminated')),
		CONSTRAINT sessions_lifecycle_state_shape CHECK (lifecycle_state IN ('admitted', 'active', 'archiving', 'archived', 'deleted')),
		CONSTRAINT sessions_config_generation_shape CHECK (config_generation > 0)
	)`

	createPostgreSQLSessionThreadsTable = `CREATE TABLE IF NOT EXISTS session_threads (
		storage_sequence BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
		workspace_id TEXT NOT NULL,
		id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		parent_thread_id TEXT,
		role TEXT NOT NULL DEFAULT 'main',
		visibility TEXT NOT NULL DEFAULT 'public',
		status TEXT NOT NULL,
		agent_type TEXT NOT NULL DEFAULT 'default',
		title TEXT,
		task_name TEXT,
		source_tool_use_event_id TEXT,
		is_trunk BOOLEAN NOT NULL DEFAULT FALSE,
		created_at TIMESTAMPTZ NOT NULL,
		last_active_at TIMESTAMPTZ NOT NULL,
		closed_at TIMESTAMPTZ,
		archived_at TIMESTAMPTZ,
		updated_at TIMESTAMPTZ NOT NULL,
		run_id TEXT,
		run_interrupted BOOLEAN NOT NULL DEFAULT FALSE,
		turn_error TEXT,
		turn_error_stop_reason TEXT,
		provider_attempts INTEGER NOT NULL DEFAULT 0,
		compaction_attempts INTEGER NOT NULL DEFAULT 0,
		retry_at TIMESTAMPTZ,
		stop_reason TEXT,
		stop_reason_event_ids TEXT[] NOT NULL DEFAULT '{}',
		PRIMARY KEY (workspace_id, session_id, id),
		UNIQUE (workspace_id, id),
		FOREIGN KEY (workspace_id, session_id) REFERENCES sessions(workspace_id, id) ON DELETE CASCADE,
		FOREIGN KEY (workspace_id, session_id, parent_thread_id) REFERENCES session_threads(workspace_id, session_id, id) ON DELETE CASCADE,
		CONSTRAINT session_threads_role_shape CHECK (role IN ('main', 'subagent', 'approval_reviewer')),
		CONSTRAINT session_threads_visibility_shape CHECK (visibility IN ('public', 'internal')),
		CONSTRAINT session_threads_status_shape CHECK (status IN ('running', 'idle', 'closed_for_runtime', 'rescheduling', 'terminated', 'failed')),
		CONSTRAINT session_threads_run_shape CHECK (
			((run_id IS NULL AND NOT run_interrupted) OR (run_id IS NOT NULL AND run_id <> ''))
			AND (status NOT IN ('terminated', 'failed') OR run_id IS NULL)
		),
		CONSTRAINT session_threads_turn_error_shape CHECK (
			(turn_error IS NULL AND turn_error_stop_reason IS NULL)
			OR (turn_error IS NOT NULL AND turn_error_stop_reason IN ('retries_exhausted', 'end_turn'))
		),
		CONSTRAINT session_threads_attempts_shape CHECK (provider_attempts >= 0 AND compaction_attempts >= 0),
		CONSTRAINT session_threads_retry_shape CHECK (retry_at IS NULL OR status = 'rescheduling'),
		CONSTRAINT session_threads_stop_reason_shape CHECK (
			(stop_reason IS NULL AND cardinality(stop_reason_event_ids) = 0)
			OR (stop_reason IN ('end_turn', 'retries_exhausted') AND cardinality(stop_reason_event_ids) = 0)
			OR (stop_reason = 'requires_action' AND cardinality(stop_reason_event_ids) > 0)
		),
		CONSTRAINT session_threads_subagent_task_name_shape CHECK (role <> 'subagent' OR (task_name IS NOT NULL AND task_name <> '')),
		CONSTRAINT session_threads_main_parent_shape CHECK (
			(role = 'main' AND parent_thread_id IS NULL)
			OR (role IN ('subagent', 'approval_reviewer') AND parent_thread_id IS NOT NULL)
		)
	)`

	createPostgreSQLSessionEventsTable = `CREATE TABLE IF NOT EXISTS session_events (
		workspace_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		session_thread_id TEXT,
		event_id TEXT NOT NULL,
		sequence BIGINT NOT NULL,
		revision BIGINT NOT NULL DEFAULT 1,
		type TEXT NOT NULL,
		payload_json TEXT NOT NULL,
		visibility TEXT NOT NULL DEFAULT 'public',
		session_visible BOOLEAN NOT NULL DEFAULT TRUE,
		latest_stream_position BIGINT NOT NULL DEFAULT 0,
		insert_stream_position BIGINT NOT NULL DEFAULT 0,
		runtime_write_id TEXT,
		model_request_id TEXT,
		model_tool_call_id TEXT,
		tool_use_event_id TEXT,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		processed_at TIMESTAMPTZ,
		delivery_status TEXT,
		PRIMARY KEY (event_id),
		UNIQUE (workspace_id, event_id),
		CONSTRAINT session_events_thread_sequence_key UNIQUE NULLS NOT DISTINCT (workspace_id, session_id, session_thread_id, sequence),
		CONSTRAINT session_events_attachment_scope_key UNIQUE (workspace_id, session_id, session_thread_id, event_id),
		FOREIGN KEY (workspace_id, session_id) REFERENCES sessions(workspace_id, id) ON DELETE CASCADE,
		FOREIGN KEY (workspace_id, session_id, session_thread_id) REFERENCES session_threads(workspace_id, session_id, id) ON DELETE CASCADE,
		CONSTRAINT session_events_tool_use_event_fkey
			FOREIGN KEY (workspace_id, session_id, session_thread_id, tool_use_event_id)
			REFERENCES session_events(workspace_id, session_id, session_thread_id, event_id) ON DELETE CASCADE,
		CONSTRAINT session_events_revision_shape CHECK (revision > 0),
		CONSTRAINT session_events_delivery_status_shape CHECK (
			delivery_status IS NULL
			OR (delivery_status = 'undelivered' AND type = 'user.message' AND processed_at IS NOT NULL)
		),
		CONSTRAINT session_events_visibility_shape CHECK (visibility IN ('public', 'internal')),
		CONSTRAINT session_events_latest_stream_position_shape CHECK (latest_stream_position >= 0),
		CONSTRAINT session_events_insert_stream_position_shape CHECK (insert_stream_position >= 0),
		CONSTRAINT session_events_tool_relation_shape CHECK (COALESCE(
			(type IN ('agent.tool_use', 'agent.mcp_tool_use')
				AND model_tool_call_id IS NOT NULL AND model_tool_call_id <> ''
				AND tool_use_event_id IS NULL
				AND session_thread_id IS NOT NULL
				AND model_request_id IS NOT NULL AND model_request_id <> '')
			OR (type = 'agent.tool_result'
				AND model_tool_call_id IS NULL
				AND tool_use_event_id IS NOT NULL AND tool_use_event_id <> ''
				AND session_thread_id IS NOT NULL
				AND model_request_id IS NOT NULL AND model_request_id <> '')
			OR (type = 'agent.mcp_tool_result'
				AND model_tool_call_id IS NULL
				AND tool_use_event_id IS NOT NULL AND tool_use_event_id <> ''
				AND session_thread_id IS NOT NULL
				AND model_request_id IS NOT NULL AND model_request_id <> '')
			OR (type NOT IN ('agent.tool_use', 'agent.mcp_tool_use', 'agent.tool_result', 'agent.mcp_tool_result')
				AND model_tool_call_id IS NULL
				AND tool_use_event_id IS NULL),
			FALSE)),
		CONSTRAINT session_events_tool_use_jsonb_storable CHECK (CASE WHEN type IN ('agent.tool_use','agent.mcp_tool_use')
			THEN payload_json::jsonb IS NOT NULL
			ELSE TRUE END)
	)`

	createPostgreSQLSessionEventStreamChangesTable = `CREATE TABLE IF NOT EXISTS session_event_stream_changes (
		workspace_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		stream_position BIGINT GENERATED ALWAYS AS IDENTITY,
		event_id TEXT NOT NULL,
		session_thread_id TEXT,
		revision BIGINT NOT NULL,
		visibility TEXT NOT NULL DEFAULT 'public',
		session_visible BOOLEAN NOT NULL,
		changed_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (workspace_id, session_id, stream_position),
		FOREIGN KEY (workspace_id, session_id) REFERENCES sessions(workspace_id, id) ON DELETE CASCADE,
		FOREIGN KEY (workspace_id, event_id) REFERENCES session_events(workspace_id, event_id) ON DELETE CASCADE,
		CONSTRAINT session_event_stream_changes_revision_shape CHECK (revision > 0),
		CONSTRAINT session_event_stream_changes_visibility_shape CHECK (visibility IN ('public', 'internal'))
	)`

	createPostgreSQLSessionMessagesTable = `CREATE TABLE IF NOT EXISTS session_messages (
		workspace_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		session_thread_id TEXT NOT NULL,
		message_id TEXT NOT NULL,
		sequence BIGINT NOT NULL,
		kind TEXT NOT NULL,
		source TEXT,
		input_key TEXT,
		notice_key TEXT,
		next_part_index BIGINT NOT NULL DEFAULT 0,
		reasoning_part_count INTEGER NOT NULL DEFAULT 0,
		reasoning_bytes BIGINT NOT NULL DEFAULT 0,
		model_request_id TEXT,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (workspace_id, message_id),
		UNIQUE (workspace_id, session_id, session_thread_id, sequence),
		CONSTRAINT session_messages_scope_key UNIQUE (workspace_id, session_id, session_thread_id, message_id),
		FOREIGN KEY (workspace_id, session_id, session_thread_id) REFERENCES session_threads(workspace_id, session_id, id) ON DELETE CASCADE,
		CONSTRAINT session_messages_model_request_fkey
			FOREIGN KEY (workspace_id, session_id, model_request_id) REFERENCES session_model_requests(workspace_id, session_id, model_request_id) ON DELETE CASCADE,
		CONSTRAINT session_messages_sequence_shape CHECK (sequence > 0),
		CONSTRAINT session_messages_kind_shape CHECK (kind IN ('user', 'assistant', 'runtime_notification', 'compaction')),
		CONSTRAINT session_messages_source_shape CHECK (
			(kind = 'user' AND source IN ('user', 'agent_message', 'tool_confirmation', 'approval_review'))
			OR (kind <> 'user' AND source IS NULL)
		),
		CONSTRAINT session_messages_input_key_shape CHECK (input_key IS NULL OR input_key <> ''),
		CONSTRAINT session_messages_notice_key_shape CHECK (notice_key IS NULL OR (notice_key <> '' AND kind = 'runtime_notification')),
		CONSTRAINT session_messages_model_request_id_shape CHECK (
			model_request_id IS NULL OR (kind = 'assistant' AND model_request_id <> '')
		),
		CONSTRAINT session_messages_parts_shape CHECK (
			next_part_index >= 0
			AND reasoning_part_count BETWEEN 0 AND 16
			AND reasoning_bytes BETWEEN 0 AND 2097152
			AND reasoning_part_count <= next_part_index
		)
	)`

	createPostgreSQLSessionMessagePartsTable = `CREATE TABLE IF NOT EXISTS session_message_parts (
		workspace_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		session_thread_id TEXT NOT NULL,
		message_id TEXT NOT NULL,
		part_index BIGINT NOT NULL CHECK (part_index >= 0),
		part_kind TEXT NOT NULL CHECK (part_kind IN ('text', 'reasoning', 'tool_call', 'tool_result', 'media')),
		model_tool_call_id TEXT,
		data_json TEXT NOT NULL,
		PRIMARY KEY (workspace_id, message_id, part_index),
		FOREIGN KEY (workspace_id, session_id, session_thread_id, message_id)
			REFERENCES session_messages(workspace_id, session_id, session_thread_id, message_id)
			ON DELETE CASCADE,
		CONSTRAINT session_message_parts_identity_shape CHECK (
			(part_kind IN ('tool_call', 'tool_result')
				AND model_tool_call_id IS NOT NULL AND model_tool_call_id <> '')
			OR (part_kind IN ('text', 'reasoning', 'media') AND model_tool_call_id IS NULL)
		)
	)`

	createPostgreSQLSessionModelRequestsTable = `CREATE TABLE IF NOT EXISTS session_model_requests (
		workspace_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		session_thread_id TEXT NOT NULL,
		model_request_id TEXT NOT NULL,
		request_kind TEXT NOT NULL,
		context_through_message_sequence BIGINT NOT NULL DEFAULT 0,
		start_event_id TEXT NOT NULL,
		start_sequence BIGINT NOT NULL,
		state TEXT NOT NULL,
		error_kind TEXT,
		run_id TEXT,
		input_total_tokens BIGINT NOT NULL DEFAULT 0,
		input_uncached_tokens BIGINT NOT NULL DEFAULT 0,
		input_cache_read_tokens BIGINT,
		input_cache_write_tokens BIGINT,
		output_total_tokens BIGINT NOT NULL DEFAULT 0,
		output_reasoning_tokens BIGINT,
		total_tokens BIGINT,
		provider_usage_json TEXT,
		started_at TIMESTAMPTZ NOT NULL,
		ended_at TIMESTAMPTZ,
		PRIMARY KEY (workspace_id, session_id, model_request_id),
		FOREIGN KEY (workspace_id, session_id, session_thread_id) REFERENCES session_threads(workspace_id, session_id, id) ON DELETE CASCADE,
		CONSTRAINT session_model_requests_kind_shape CHECK (request_kind IN ('agent_provider_request', 'compaction_summary', 'approval_reviewer')),
		CONSTRAINT session_model_requests_state_shape CHECK (
			(state = 'open' AND ended_at IS NULL AND error_kind IS NULL)
			OR (state = 'completed' AND ended_at IS NOT NULL AND error_kind IS NULL)
			OR (state = 'failed' AND ended_at IS NOT NULL AND error_kind IS NOT NULL AND error_kind <> '')
			OR (state = 'interrupted' AND ended_at IS NOT NULL)
		),
		CONSTRAINT session_model_requests_identity_shape CHECK (model_request_id <> '' AND start_event_id <> '' AND (run_id IS NULL OR run_id <> '')),
		CONSTRAINT session_model_requests_tokens_shape CHECK (
			input_total_tokens >= 0 AND input_uncached_tokens >= 0 AND output_total_tokens >= 0
			AND (input_cache_read_tokens IS NULL OR input_cache_read_tokens >= 0)
			AND (input_cache_write_tokens IS NULL OR input_cache_write_tokens >= 0)
			AND (output_reasoning_tokens IS NULL OR output_reasoning_tokens >= 0)
			AND (total_tokens IS NULL OR total_tokens >= 0)
		)
	)`

	createPostgreSQLSessionToolCallsTable = `CREATE TABLE IF NOT EXISTS session_tool_calls (
		workspace_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		session_thread_id TEXT NOT NULL,
		tool_use_event_id TEXT NOT NULL,
		model_request_id TEXT,
		model_tool_call_id TEXT NOT NULL,
		tool_name TEXT NOT NULL,
		route_capability TEXT NOT NULL,
		evaluated_permission TEXT NOT NULL,
		decision TEXT,
		deny_message TEXT,
		status TEXT NOT NULL,
		canonical_execution_input TEXT NOT NULL,
		provider_input TEXT,
		mcp_server_name TEXT,
		result_event_id TEXT,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (workspace_id, session_id, session_thread_id, tool_use_event_id),
		CONSTRAINT session_tool_calls_model_call_key UNIQUE (workspace_id, session_id, session_thread_id, model_tool_call_id),
		CONSTRAINT session_tool_calls_result_key UNIQUE (workspace_id, session_id, session_thread_id, result_event_id),
		FOREIGN KEY (workspace_id, session_id, session_thread_id) REFERENCES session_threads(workspace_id, session_id, id) ON DELETE CASCADE,
		CONSTRAINT session_tool_calls_model_request_fkey
			FOREIGN KEY (workspace_id, session_id, model_request_id) REFERENCES session_model_requests(workspace_id, session_id, model_request_id) ON DELETE CASCADE,
		CONSTRAINT session_tool_calls_decision_shape CHECK (decision IS NULL OR decision IN ('allow', 'deny')),
		CONSTRAINT session_tool_calls_permission_shape CHECK (evaluated_permission IN ('allow', 'ask', 'deny')),
		CONSTRAINT session_tool_calls_status_shape CHECK (
			(status = 'pending' AND decision IS NULL AND result_event_id IS NULL)
			OR (status = 'resolving' AND decision IS NOT NULL AND result_event_id IS NULL)
			OR (status = 'resolved' AND result_event_id IS NOT NULL)
			OR status = 'cancelled'
		),
		CONSTRAINT session_tool_calls_identity_shape CHECK (
			tool_use_event_id <> '' AND model_tool_call_id <> '' AND tool_name <> '' AND route_capability <> ''
			AND (result_event_id IS NULL OR result_event_id <> '')
		)
	)`

	createPostgreSQLSessionThreadContextPrefixesTable = `CREATE TABLE IF NOT EXISTS session_thread_context_prefixes (
		workspace_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		child_thread_id TEXT NOT NULL,
		parent_thread_id TEXT NOT NULL,
		parent_boundary_event_id TEXT NOT NULL,
		entries_json TEXT NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		consumed_by_checkpoint_message_id TEXT,
		PRIMARY KEY (workspace_id, session_id, child_thread_id),
		FOREIGN KEY (workspace_id, session_id, child_thread_id) REFERENCES session_threads(workspace_id, session_id, id) ON DELETE CASCADE,
		FOREIGN KEY (workspace_id, session_id, parent_thread_id) REFERENCES session_threads(workspace_id, session_id, id) ON DELETE CASCADE,
		FOREIGN KEY (workspace_id, consumed_by_checkpoint_message_id) REFERENCES session_messages(workspace_id, message_id) ON DELETE RESTRICT,
		CONSTRAINT session_thread_context_prefixes_identity_shape CHECK (
			child_thread_id <> '' AND parent_thread_id <> '' AND parent_boundary_event_id <> ''
		)
	)`

	createPostgreSQLSessionThreadPromptsTable = `CREATE TABLE IF NOT EXISTS session_thread_prompts (
		workspace_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		session_thread_id TEXT NOT NULL,
		prompt_version BIGINT NOT NULL,
		system_segments_json TEXT NOT NULL,
		tool_definitions_json TEXT NOT NULL,
		announced_state_json TEXT NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (workspace_id, session_id, session_thread_id),
		FOREIGN KEY (workspace_id, session_id, session_thread_id) REFERENCES session_threads(workspace_id, session_id, id) ON DELETE CASCADE,
		CONSTRAINT session_thread_prompts_version_shape CHECK (prompt_version > 0)
	)`

	createPostgreSQLSessionBackgroundTasksTable = `CREATE TABLE IF NOT EXISTS session_background_tasks (
		workspace_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		session_thread_id TEXT NOT NULL,
		task_id TEXT NOT NULL,
		source_tool_use_event_id TEXT NOT NULL,
		binding_id TEXT,
		computer_id TEXT,
		connection_id TEXT,
		dispatch_message_id TEXT,
		status TEXT NOT NULL,
		terminal_result_json TEXT,
		terminal_result_digest TEXT,
		terminal_event_id TEXT,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		terminal_at TIMESTAMPTZ,
		PRIMARY KEY (workspace_id, session_id, task_id),
		UNIQUE (workspace_id, session_id, source_tool_use_event_id),
		FOREIGN KEY (workspace_id, session_id, session_thread_id) REFERENCES session_threads(workspace_id, session_id, id) ON DELETE CASCADE,
		CONSTRAINT session_background_tasks_owner_shape CHECK (
			computer_id IS NOT NULL AND connection_id IS NOT NULL AND dispatch_message_id IS NOT NULL
		),
		CONSTRAINT session_background_tasks_status_shape CHECK (status IN ('running', 'completed', 'failed', 'cancelled', 'expired', 'unknown_outcome'))
	)`

	createPostgreSQLSessionRuntimeInboxTable = `CREATE TABLE IF NOT EXISTS session_runtime_inbox (
		workspace_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		session_thread_id TEXT NOT NULL,
		runtime_input_id TEXT NOT NULL,
		accept_order BIGINT GENERATED ALWAYS AS IDENTITY,
		input_kind TEXT NOT NULL,
		rejection_reason_code TEXT,
		event_ids_json TEXT NOT NULL DEFAULT '[]',
		content_json TEXT,
		run_id TEXT,
		mail_delivery_id TEXT,
		mail_source_thread_id TEXT,
		mail_cause TEXT,
		control_operation_id TEXT,
		control_action TEXT,
		control_disposition TEXT,
		control_source_tool_use_event_id TEXT,
		sequence_from BIGINT,
		sequence_to BIGINT,
		status TEXT NOT NULL,
		binding_id TEXT,
		binding_generation BIGINT,
		target_pod_uid TEXT,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		committed_at TIMESTAMPTZ,
		PRIMARY KEY (workspace_id, runtime_input_id),
		FOREIGN KEY (workspace_id, session_id, session_thread_id) REFERENCES session_threads(workspace_id, session_id, id) ON DELETE CASCADE,
		CONSTRAINT session_runtime_inbox_kind_shape CHECK (input_kind IN ('messages', 'interrupt_control', 'tool_confirmation', 'task_notification', 'agent_mail', 'approval_review', 'rejection', 'machine_message', 'drive_sync')),
		CONSTRAINT session_runtime_inbox_status_shape CHECK (status IN ('queued', 'delivering', 'accepted', 'parked', 'committed', 'cancelled', 'dead_lettered')),
		CONSTRAINT session_runtime_inbox_accept_order_key UNIQUE (workspace_id, session_id, accept_order),
		CONSTRAINT session_runtime_inbox_mail_delivery_key UNIQUE (workspace_id, session_id, mail_delivery_id),
		CONSTRAINT session_runtime_inbox_run_shape CHECK (
			(run_id IS NULL OR run_id <> '')
			AND (status NOT IN ('parked', 'dead_lettered') OR run_id IS NULL)
		),
		CONSTRAINT session_runtime_inbox_mail_shape CHECK (
			(input_kind = 'agent_mail' AND COALESCE(mail_delivery_id, '') <> '' AND COALESCE(mail_source_thread_id, '') <> ''
				AND COALESCE(mail_cause, '') IN ('spawn_agent', 'send_message', 'child_completion'))
			OR (input_kind <> 'agent_mail' AND mail_delivery_id IS NULL AND mail_source_thread_id IS NULL AND mail_cause IS NULL)
		),
		CONSTRAINT session_runtime_inbox_control_shape CHECK (
			(control_operation_id IS NULL AND control_action IS NULL AND control_disposition IS NULL AND control_source_tool_use_event_id IS NULL)
			OR (input_kind = 'interrupt_control' AND control_operation_id <> '' AND control_action IN ('interrupt', 'close')
				AND control_disposition IN ('pending_control', 'already_closed', 'preserved_failed', 'preserved_terminated')
				AND control_source_tool_use_event_id <> '')
		),
		CONSTRAINT session_runtime_inbox_sequence_shape CHECK (
			(sequence_from IS NULL AND sequence_to IS NULL)
			OR (sequence_from IS NOT NULL AND sequence_to IS NOT NULL AND sequence_from <= sequence_to)
		),
		CONSTRAINT session_runtime_inbox_binding_shape CHECK (
			(status = 'queued' AND binding_id IS NULL AND binding_generation IS NULL AND target_pod_uid IS NULL)
			OR (status = 'accepted' AND input_kind = 'machine_message'
				AND binding_id IS NULL AND binding_generation IS NULL AND target_pod_uid IS NULL)
			OR (status = 'parked' AND input_kind = 'task_notification'
				AND binding_id IS NULL AND binding_generation IS NULL AND target_pod_uid IS NULL)
			OR (status IN ('delivering', 'accepted', 'parked')
				AND binding_id IS NOT NULL AND binding_id <> ''
				AND binding_generation IS NOT NULL AND binding_generation > 0
				AND target_pod_uid IS NOT NULL AND target_pod_uid <> '')
			OR (status IN ('committed', 'cancelled', 'dead_lettered') AND (
				(binding_id IS NULL AND binding_generation IS NULL AND target_pod_uid IS NULL)
				OR (binding_id IS NOT NULL AND binding_id <> ''
					AND binding_generation IS NOT NULL AND binding_generation > 0
					AND target_pod_uid IS NOT NULL AND target_pod_uid <> '')
			))
		)
	)`

	createPostgreSQLSessionEventIdempotencyKeysTable = `CREATE TABLE IF NOT EXISTS session_event_idempotency_keys (
		workspace_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		idempotency_key_digest BYTEA NOT NULL,
		canonical_request_hash BYTEA NOT NULL,
		response_events_json TEXT NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (workspace_id, session_id, idempotency_key_digest),
		FOREIGN KEY (workspace_id, session_id) REFERENCES sessions(workspace_id, id) ON DELETE CASCADE
	)`

	createPostgreSQLSessionRuntimeBindingsTable = `CREATE TABLE IF NOT EXISTS session_runtime_bindings (
		workspace_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		binding_id TEXT NOT NULL,
		binding_generation BIGINT NOT NULL,
		agent_runtime_namespace TEXT NOT NULL,
		agent_runtime_pod_name TEXT NOT NULL,
		agent_runtime_pod_uid TEXT NOT NULL,
		agent_runtime_pod_ip TEXT NOT NULL,
		runtime_process_id TEXT NOT NULL CHECK (runtime_process_id <> ''),
		bound_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (workspace_id, session_id),
		FOREIGN KEY (agent_runtime_namespace, agent_runtime_pod_uid, runtime_process_id) REFERENCES runtime_processes(namespace, pod_uid, runtime_process_id),
		FOREIGN KEY (workspace_id, session_id) REFERENCES sessions(workspace_id, id) ON DELETE CASCADE,
		CONSTRAINT session_runtime_bindings_binding_id_shape CHECK (binding_id <> ''),
		CONSTRAINT session_runtime_bindings_generation_shape CHECK (
			binding_generation > 0 AND binding_generation <= 4294967295
		),
		CONSTRAINT session_runtime_bindings_identity_shape CHECK (
			agent_runtime_namespace <> ''
			AND agent_runtime_pod_name <> ''
			AND agent_runtime_pod_uid <> ''
			AND agent_runtime_pod_ip <> ''
		)
	)`

	createPostgreSQLSessionRuntimeBindingGenerationSequence = `CREATE SEQUENCE IF NOT EXISTS session_runtime_binding_generation_seq
		AS BIGINT
		MINVALUE 1
		MAXVALUE 4294967295
		START WITH 1
		NO CYCLE`

	createPostgreSQLSessionMachineMessagesTable = `CREATE TABLE IF NOT EXISTS session_machine_messages (
		workspace_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		runtime_input_id TEXT NOT NULL,
		computer_id TEXT NOT NULL,
		change TEXT NOT NULL CHECK (change IN ('added', 'removed', 'replaced')),
		payload_json TEXT NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (workspace_id, runtime_input_id),
		FOREIGN KEY (workspace_id, session_id, computer_id) REFERENCES computers(workspace_id, session_id, id) ON DELETE CASCADE
	)`

	createPostgreSQLSessionDriveSyncReportsTable = `CREATE TABLE IF NOT EXISTS session_drive_sync_reports (
		workspace_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		connection_id TEXT NOT NULL,
		message_id TEXT NOT NULL CHECK (char_length(message_id) >= 1),
		binding_id TEXT NOT NULL,
		computer_id TEXT NOT NULL,
		task_id TEXT,
		session_thread_id TEXT NOT NULL,
		runtime_input_id TEXT NOT NULL,
		drive_sync_json TEXT NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (workspace_id, connection_id, message_id),
		UNIQUE (workspace_id, runtime_input_id),
		FOREIGN KEY (workspace_id, connection_id) REFERENCES instance_connections(workspace_id, id),
		FOREIGN KEY (workspace_id, session_id, computer_id) REFERENCES computers(workspace_id, session_id, id) ON DELETE CASCADE
	)`

	createPostgreSQLSessionRuntimeStatusTable = `CREATE TABLE IF NOT EXISTS session_runtime_status (
		workspace_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		status TEXT NOT NULL,
		status_event_id TEXT,
		idle_since TIMESTAMPTZ,
		running_since TIMESTAMPTZ,
		active_seconds_total DOUBLE PRECISION NOT NULL DEFAULT 0,
		cleanup_after TIMESTAMPTZ,
		cleanup_enqueued_at TIMESTAMPTZ,
		cleanup_claimed_at TIMESTAMPTZ,
		cleanup_job_id TEXT,
		binding_id TEXT,
		binding_generation BIGINT,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (workspace_id, session_id),
		FOREIGN KEY (workspace_id, session_id) REFERENCES sessions(workspace_id, id) ON DELETE CASCADE,
		CONSTRAINT session_runtime_status_status_shape CHECK (status IN ('running', 'idle')),
		CONSTRAINT session_runtime_status_binding_generation_shape CHECK (binding_generation IS NULL OR binding_generation > 0),
		CONSTRAINT session_runtime_status_active_seconds_shape CHECK (active_seconds_total >= 0)
	)`

	createPostgreSQLSessionBridgeOperationsTable = `CREATE TABLE IF NOT EXISTS session_bridge_operations (
		workspace_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		session_thread_id TEXT NOT NULL,
		operation TEXT NOT NULL,
		idempotency_key TEXT NOT NULL,
		source_kind TEXT NOT NULL,
		request_hash TEXT NOT NULL,
		declaration_digest TEXT,
		receipt_json TEXT,
		ack_status TEXT NOT NULL,
		runtime_input_id TEXT,
		runtime_write_id TEXT,
		error_code TEXT,
		result_json TEXT NOT NULL DEFAULT '{}',
		stdin_write_seq BIGINT,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (workspace_id, session_id, session_thread_id, operation, source_kind, idempotency_key),
		FOREIGN KEY (workspace_id, session_id, session_thread_id) REFERENCES session_threads(workspace_id, session_id, id) ON DELETE CASCADE,
		CONSTRAINT session_bridge_operations_operation_shape CHECK (operation IN (
			'commit_inputs',
			'commit_task_notification_result',
			'write_event',
			'settle_tool_result',
			'write_request_end',
			'finish_idle',
			'create_child_thread',
			'deliver_inter_agent_mail',
			'resolve_child_thread',
			'list_child_threads',
			'close_child_control',
			'close_approval_reviewer',
			'mark_child_thread_active',
			'read_command_result',
			'send_command_input',
			'cancel_command',
			'create_transient_attachment',
			'commit_mcp_tool_result',
			'relinquish_mcp_tool_result',
			'commit_runtime_termination'
		)),
		CONSTRAINT session_bridge_operations_ack_shape CHECK (ack_status IN ('committed', 'rejected')),
		CONSTRAINT session_bridge_operations_key_shape CHECK (idempotency_key <> '' AND request_hash <> ''),
		CONSTRAINT session_bridge_operations_stdin_write_seq_shape CHECK (stdin_write_seq IS NULL OR stdin_write_seq > 0)
	)`

	createPostgreSQLSessionRuntimeToolResultsTable = `CREATE TABLE IF NOT EXISTS session_runtime_tool_results (
		workspace_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		session_thread_id TEXT NOT NULL,
		tool_use_event_id TEXT NOT NULL,
		tool_kind TEXT NOT NULL,
		normalized_input_hash TEXT NOT NULL,
		tool_name TEXT NOT NULL,
		input_json TEXT NOT NULL,
		ack_status TEXT NOT NULL,
		result_json TEXT,
		model_tool_call_id TEXT,
		execution_state TEXT,
		consumed_by_terminal_event_id TEXT,
		consumption_reason TEXT,
		task_id TEXT,
		mcp_claim_status TEXT,
		mcp_claim_id TEXT,
		mcp_claim_lease_expires_at TIMESTAMPTZ,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (workspace_id, session_id, session_thread_id, tool_use_event_id),
		FOREIGN KEY (workspace_id, session_id, session_thread_id) REFERENCES session_threads(workspace_id, session_id, id) ON DELETE CASCADE,
		CONSTRAINT session_runtime_tool_results_kind_shape CHECK (tool_kind IN ('mcp', 'machine_tool', 'machine_control')),
		CONSTRAINT session_runtime_tool_results_ack_shape CHECK (ack_status IN ('committed', 'rejected')),
		CONSTRAINT session_runtime_tool_results_execution_state_shape CHECK (
			execution_state IS NULL OR execution_state IN ('pending', 'terminal_unconsumed', 'consumed')
		),
		CONSTRAINT session_runtime_tool_results_execution_shape CHECK (
			(tool_kind IN ('machine_tool', 'machine_control')
				AND model_tool_call_id IS NOT NULL AND model_tool_call_id <> ''
				AND execution_state IN ('pending', 'terminal_unconsumed', 'consumed')
				AND task_id IS NOT NULL AND task_id <> ''
				AND ((execution_state = 'pending' AND result_json IS NULL)
					OR (execution_state <> 'pending' AND result_json IS NOT NULL))
				AND ((execution_state = 'consumed') = (consumed_by_terminal_event_id IS NOT NULL))
				AND ((execution_state = 'consumed') = (consumption_reason IS NOT NULL)))
			OR (tool_kind = 'mcp'
				AND result_json IS NOT NULL
				AND model_tool_call_id IS NULL
				AND execution_state IS NULL
				AND consumed_by_terminal_event_id IS NULL
				AND consumption_reason IS NULL
				AND task_id IS NULL)
		),
		CONSTRAINT session_runtime_tool_results_mcp_claim_status_shape CHECK (
			mcp_claim_status IS NULL OR mcp_claim_status IN ('stored', 'in_flight', 'consumed')
		),
		CONSTRAINT session_runtime_tool_results_mcp_claim_shape CHECK (
			(tool_kind <> 'mcp' AND mcp_claim_status IS NULL AND mcp_claim_id IS NULL AND mcp_claim_lease_expires_at IS NULL)
			OR (tool_kind = 'mcp' AND mcp_claim_status IS NOT NULL AND (
				(mcp_claim_status = 'stored' AND mcp_claim_id IS NULL AND mcp_claim_lease_expires_at IS NULL)
				OR (mcp_claim_status = 'consumed' AND mcp_claim_id IS NULL AND mcp_claim_lease_expires_at IS NULL)
				OR (mcp_claim_status = 'in_flight' AND mcp_claim_id IS NOT NULL AND mcp_claim_lease_expires_at IS NOT NULL)
			))
		),
		CONSTRAINT session_runtime_tool_results_input_shape CHECK (normalized_input_hash <> '' AND tool_name <> '' AND input_json <> '')
	)`

	createPostgreSQLSessionTransientAttachmentsTable = `CREATE TABLE IF NOT EXISTS session_transient_attachments (
		storage_sequence BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
		workspace_id TEXT NOT NULL,
		attachment_ref TEXT NOT NULL,
		session_id TEXT NOT NULL,
		session_thread_id TEXT NOT NULL,
		source_tool_use_event_id TEXT NOT NULL,
		blob_pointer TEXT NOT NULL,
		mime TEXT NOT NULL,
		metadata_json TEXT NOT NULL DEFAULT '{}',
		status TEXT NOT NULL,
		expires_at TIMESTAMPTZ NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (workspace_id, attachment_ref),
		FOREIGN KEY (workspace_id, session_id, session_thread_id) REFERENCES session_threads(workspace_id, session_id, id) ON DELETE CASCADE,
		CONSTRAINT session_transient_attachments_status_shape CHECK (status IN ('uploading', 'staged', 'active', 'consumed', 'expired', 'deleting', 'deleted', 'failed')),
		CONSTRAINT session_transient_attachments_mime_shape CHECK (mime IN ('application/pdf', 'image/png', 'image/jpeg', 'image/gif', 'image/webp'))
	)`

	createPostgreSQLSessionAttachmentsTable = `CREATE TABLE IF NOT EXISTS session_attachments (
		workspace_id TEXT NOT NULL,
		attachment_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		session_thread_id TEXT NOT NULL,
		media_type TEXT NOT NULL,
		size_bytes BIGINT NOT NULL,
		content_sha256 TEXT NOT NULL,
		created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
		PRIMARY KEY (workspace_id, attachment_id),
		FOREIGN KEY (workspace_id, session_id, session_thread_id) REFERENCES session_threads(workspace_id, session_id, id) ON DELETE CASCADE,
		CONSTRAINT session_attachments_media_type_shape CHECK (media_type IN ('image/jpeg', 'image/png', 'image/gif', 'image/webp', 'application/pdf', 'text/plain')),
		CONSTRAINT session_attachments_size_shape CHECK (size_bytes >= 0),
		CONSTRAINT session_attachments_content_shape CHECK (content_sha256 ~ '^[0-9a-f]{64}$')
	)`

	createPostgreSQLSessionAttachmentUploadsTable = `CREATE TABLE IF NOT EXISTS session_attachment_uploads (
		workspace_id TEXT NOT NULL,
		upload_id TEXT NOT NULL,
		content_sha256 TEXT NOT NULL,
		check_after TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (workspace_id, upload_id),
		CONSTRAINT session_attachment_uploads_content_shape CHECK (content_sha256 ~ '^[0-9a-f]{64}$')
	)`

	createPostgreSQLSessionProviderAuthTable = `CREATE TABLE IF NOT EXISTS session_provider_auth (
		workspace_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		provider_id TEXT NOT NULL,
		vault_id TEXT NOT NULL,
		credential_id TEXT NOT NULL,
		access_mode TEXT NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (workspace_id, session_id, provider_id),
		FOREIGN KEY (workspace_id, session_id) REFERENCES sessions(workspace_id, id) ON DELETE CASCADE,
		CONSTRAINT session_provider_auth_workspace_vault_credential_fkey
			FOREIGN KEY (workspace_id, vault_id, credential_id) REFERENCES credentials(workspace_id, vault_id, id) ON DELETE RESTRICT,
		CONSTRAINT session_provider_auth_provider_shape CHECK (provider_id <> ''),
		CONSTRAINT session_provider_auth_access_mode_shape CHECK (access_mode <> '')
	)`

	createPostgreSQLPlatformProviderKeysTable = `CREATE TABLE IF NOT EXISTS platform_provider_keys (
		key_id TEXT PRIMARY KEY,
		provider_id TEXT NOT NULL,
		encrypted_key BYTEA NOT NULL,
		weight INT NOT NULL DEFAULT 1,
		priority INT NOT NULL DEFAULT 0,
		cache_scope TEXT NOT NULL,
		status TEXT NOT NULL DEFAULT 'active',
		disabled_reason TEXT,
		updated_at TIMESTAMPTZ NOT NULL,
		CONSTRAINT platform_provider_keys_id_shape CHECK (key_id LIKE 'pfk\_%' ESCAPE '\'),
		CONSTRAINT platform_provider_keys_provider_shape CHECK (provider_id IN ('anthropic', 'openai', 'deepseek')),
		CONSTRAINT platform_provider_keys_encrypted_key_shape CHECK (octet_length(encrypted_key) > 0),
		CONSTRAINT platform_provider_keys_weight_shape CHECK (weight >= 0),
		CONSTRAINT platform_provider_keys_priority_shape CHECK (priority >= 0),
		CONSTRAINT platform_provider_keys_cache_scope_shape CHECK (cache_scope <> ''),
		CONSTRAINT platform_provider_keys_status_shape CHECK (status IN ('active', 'disabled'))
	)`

	commentPostgreSQLQueueJobsReadyAt = `COMMENT ON COLUMN queue_jobs.ready_at IS ` +
		`'The time available_at names, on the database clock: clock_timestamp() plus the same delay. ` +
		`Only the queue timing metrics read it; due checks read available_at.'`

	createPostgreSQLQueueJobsTable = `CREATE TABLE IF NOT EXISTS queue_jobs (
		id TEXT NOT NULL,
		workspace_id TEXT NOT NULL,
		kind TEXT NOT NULL,
		partition_key TEXT NOT NULL,
		queue_partition_sequence BIGINT NOT NULL,
		causal_session_id TEXT,
		delivery_scope TEXT NOT NULL DEFAULT 'partition',
		delivery_thread_id TEXT,
		control_class TEXT NOT NULL DEFAULT 'ordinary',
		dedupe_key TEXT,
		payload_version INTEGER NOT NULL DEFAULT 1,
		status TEXT NOT NULL,
		payload_json TEXT NOT NULL,
		priority INTEGER NOT NULL DEFAULT 0,
		negative_priority BIGINT GENERATED ALWAYS AS (-(priority::bigint)) STORED,
		lease_token TEXT,
		leased_by TEXT,
		leased_at TIMESTAMPTZ,
		leased_until TIMESTAMPTZ,
		lease_previous_attempt_count INTEGER,
		attempt_count INTEGER NOT NULL DEFAULT 0,
		defer_count INTEGER NOT NULL DEFAULT 0,
		max_attempts INTEGER NOT NULL DEFAULT 10,
		available_at TIMESTAMPTZ NOT NULL,
		ready_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		acknowledged_at TIMESTAMPTZ,
		cancelled_at TIMESTAMPTZ,
		dead_lettered_at TIMESTAMPTZ,
		last_error_kind TEXT,
		last_error_message TEXT,
		trace_context TEXT,
		PRIMARY KEY (id),
		UNIQUE (workspace_id, id),
		CONSTRAINT queue_jobs_kind_shape CHECK (kind IN ('runtime_input', 'runtime_recovery', 'runtime_config_update', 'cleanup_session', 'session_delete_cleanup')),
		CONSTRAINT queue_jobs_status_shape CHECK (status IN ('pending', 'leased', 'acknowledged', 'cancelled', 'dead_lettered')),
		CONSTRAINT queue_jobs_payload_version_shape CHECK (payload_version > 0),
		CONSTRAINT queue_jobs_partition_sequence_shape CHECK (queue_partition_sequence > 0),
		CONSTRAINT queue_jobs_delivery_scope_shape CHECK (delivery_scope IN ('partition', 'thread', 'session')),
		CONSTRAINT queue_jobs_control_class_shape CHECK (control_class IN ('ordinary', 'interrupt', 'agent_mail')),
		CONSTRAINT queue_jobs_delivery_authority_shape CHECK (
			(delivery_scope = 'partition' AND causal_session_id IS NULL AND delivery_thread_id IS NULL AND control_class = 'ordinary')
			OR (delivery_scope = 'thread' AND causal_session_id IS NOT NULL AND delivery_thread_id IS NOT NULL)
			OR (delivery_scope = 'session' AND causal_session_id IS NOT NULL AND delivery_thread_id IS NULL AND control_class = 'ordinary')
		),
		CONSTRAINT queue_jobs_attempt_count_shape CHECK (attempt_count >= 0),
		CONSTRAINT queue_jobs_defer_count_shape CHECK (defer_count >= 0),
		CONSTRAINT queue_jobs_max_attempts_shape CHECK (max_attempts >= 0),
		CONSTRAINT queue_jobs_lease_shape CHECK (
			(status = 'leased' AND lease_token IS NOT NULL AND leased_by IS NOT NULL AND leased_at IS NOT NULL AND leased_until IS NOT NULL)
			OR (status <> 'leased')
		),
		CONSTRAINT queue_jobs_lease_previous_attempt_count_shape CHECK (lease_previous_attempt_count >= 0),
		CONSTRAINT queue_jobs_lease_previous_attempt_custody_shape CHECK (
			lease_previous_attempt_count IS NULL
			OR (status = 'leased' AND kind IN ('runtime_input', 'runtime_recovery', 'runtime_config_update', 'cleanup_session', 'session_delete_cleanup'))
		)
	)`

	createPostgreSQLQueuePartitionCountersTable = `CREATE TABLE IF NOT EXISTS queue_partition_counters (
		workspace_id TEXT NOT NULL,
		partition_key TEXT NOT NULL,
		last_sequence BIGINT NOT NULL DEFAULT 0,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (workspace_id, partition_key),
		CONSTRAINT queue_partition_counters_partition_shape CHECK (partition_key <> ''),
		CONSTRAINT queue_partition_counters_sequence_shape CHECK (last_sequence >= 0)
	)`

	createPostgreSQLSessionResourcesTable = `CREATE TABLE IF NOT EXISTS session_resources (
		storage_sequence BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
		workspace_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		resource_id TEXT NOT NULL,
		type TEXT NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		detached_at TIMESTAMPTZ,
		PRIMARY KEY (workspace_id, session_id, resource_id),
		FOREIGN KEY (workspace_id, session_id) REFERENCES sessions(workspace_id, id) ON DELETE CASCADE,
		CONSTRAINT session_resources_type_shape CHECK (type = 'github_repository')
	)`

	createPostgreSQLSessionGitHubRepositoryResourcesTable = `CREATE TABLE IF NOT EXISTS session_github_repository_resources (
		workspace_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		resource_id TEXT NOT NULL,
		url TEXT NOT NULL,
		mount_path TEXT,
		checkout_type TEXT,
		checkout_ref TEXT,
		authorization_token_encrypted BYTEA NOT NULL,
		computer_id TEXT NOT NULL,
		path TEXT NOT NULL,
		PRIMARY KEY (workspace_id, session_id, resource_id),
		FOREIGN KEY (workspace_id, session_id, resource_id) REFERENCES session_resources(workspace_id, session_id, resource_id) ON DELETE CASCADE,
		CONSTRAINT session_github_repository_checkout_shape CHECK (
			(checkout_type IS NULL AND checkout_ref IS NULL)
			OR (checkout_type IS NOT NULL AND checkout_type IN ('branch', 'commit') AND checkout_ref IS NOT NULL AND checkout_ref <> '')
		),
		CONSTRAINT session_github_repository_authorization_token_required CHECK (
			authorization_token_encrypted IS NOT NULL
		),
		git_identity_name TEXT,
		git_identity_email TEXT,
		CONSTRAINT session_github_repository_git_identity_shape CHECK (
			(git_identity_name IS NULL AND git_identity_email IS NULL)
			OR (git_identity_name IS NOT NULL AND git_identity_name <> '' AND git_identity_email IS NOT NULL AND git_identity_email <> '')
		)
	)`

	createPostgreSQLAgentsTable = `CREATE TABLE IF NOT EXISTS agents (
		storage_sequence BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
		workspace_id TEXT NOT NULL,
		id TEXT NOT NULL,
		name TEXT NOT NULL,
		description TEXT,
		version INTEGER NOT NULL DEFAULT 1,
		archived_at TIMESTAMPTZ,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (id),
		UNIQUE (workspace_id, id)
	)`

	createPostgreSQLAgentVersionsTable = `CREATE TABLE IF NOT EXISTS agent_versions (
		workspace_id TEXT NOT NULL,
		id TEXT NOT NULL,
		agent_id TEXT NOT NULL,
		version INTEGER NOT NULL,
		config_json TEXT NOT NULL,
		config_hash TEXT NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (id),
		UNIQUE (agent_id, version),
		UNIQUE (workspace_id, agent_id, version),
		CONSTRAINT agent_versions_workspace_agent_version_id_key UNIQUE (workspace_id, agent_id, version, id),
		FOREIGN KEY (workspace_id, agent_id) REFERENCES agents(workspace_id, id)
	)`

	createPostgreSQLEnvironmentsTable = `CREATE TABLE IF NOT EXISTS environments (
		storage_sequence BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
		workspace_id TEXT NOT NULL,
		id TEXT NOT NULL,
		name TEXT NOT NULL,
		description TEXT NOT NULL DEFAULT '',
		config_json TEXT NOT NULL,
		current_generation BIGINT NOT NULL DEFAULT 1,
		metadata_json TEXT NOT NULL DEFAULT '{}',
		archived_at TIMESTAMPTZ,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (id),
		UNIQUE (workspace_id, id),
		UNIQUE (workspace_id, name),
		CONSTRAINT environments_current_generation_shape CHECK (current_generation > 0)
	)`

	//nolint:gosec // Schema credential identity constraint, not a secret value.
	//nolint:gosec // Schema credential auth type constraint, not a secret value.
	//nolint:gosec // Schema credential provider constraint, not a secret value.
	createPostgreSQLSessionsAgentVersionIDFunction = `CREATE OR REPLACE FUNCTION tetral_sessions_fill_agent_version_id()
RETURNS trigger AS $$
BEGIN
	IF NEW.agent_version_id IS NULL OR NEW.agent_version_id = '' THEN
		SELECT av.id
		  INTO NEW.agent_version_id
		  FROM agent_versions av
		 WHERE av.workspace_id = NEW.workspace_id
		   AND av.agent_id = NEW.agent_id
		   AND av.version = NEW.agent_version
		 LIMIT 1;
	END IF;
	RETURN NEW;
END;
$$ LANGUAGE plpgsql`
	createPostgreSQLSessionsAgentVersionIDTrigger = `DO $$
BEGIN
	IF NOT EXISTS (
		SELECT 1
		  FROM pg_trigger
		 WHERE tgname = 'sessions_fill_agent_version_id'
		   AND tgrelid = 'sessions'::regclass
	) THEN
		CREATE TRIGGER sessions_fill_agent_version_id
		BEFORE INSERT OR UPDATE OF agent_id, agent_version, agent_version_id
		ON sessions
		FOR EACH ROW
		EXECUTE FUNCTION tetral_sessions_fill_agent_version_id();
	END IF;
END $$`
	createPostgreSQLVaultsTable = `CREATE TABLE IF NOT EXISTS vaults (
		storage_sequence BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
		workspace_id TEXT NOT NULL,
		id TEXT NOT NULL,
		display_name TEXT NOT NULL,
		metadata_json TEXT NOT NULL DEFAULT '{}',
		archived_at TIMESTAMPTZ,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (id),
		UNIQUE (workspace_id, id)
	)`

	createPostgreSQLCredentialsTable = `CREATE TABLE IF NOT EXISTS credentials (
		storage_sequence BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
		workspace_id TEXT NOT NULL,
		id TEXT NOT NULL,
		vault_id TEXT NOT NULL,
		display_name TEXT NOT NULL DEFAULT '',
		metadata_json TEXT NOT NULL DEFAULT '{}',
		auth_type TEXT NOT NULL,
		auth_public_json TEXT NOT NULL DEFAULT '{}',
		provider_id TEXT,
		access_mode TEXT,
		mcp_server_url TEXT NOT NULL DEFAULT '',
		expires_at TEXT NOT NULL DEFAULT '',
		encrypted_auth BYTEA,
		archived_at TIMESTAMPTZ,
		revoked_at TIMESTAMPTZ,
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (workspace_id, vault_id, id),
		FOREIGN KEY (workspace_id, vault_id) REFERENCES vaults(workspace_id, id) ON DELETE CASCADE,
		CONSTRAINT credentials_auth_type_shape CHECK (auth_type IN ('mcp_oauth', 'static_bearer', 'provider_api_key', 'provider_oauth')),
		CONSTRAINT credentials_provider_shape CHECK (
			(auth_type IN ('provider_api_key', 'provider_oauth') AND provider_id IS NOT NULL AND access_mode IS NOT NULL)
			OR (auth_type IN ('mcp_oauth', 'static_bearer'))
		)
	)`

	createPostgreSQLWorkspacesTable = `CREATE TABLE IF NOT EXISTS workspaces (
		id TEXT PRIMARY KEY,
		type TEXT NOT NULL DEFAULT 'workspace',
		name TEXT NOT NULL,
		created_at TIMESTAMPTZ NOT NULL
	)`

	createPostgreSQLApiKeysTable = `CREATE TABLE IF NOT EXISTS api_keys (
		storage_sequence BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
		id TEXT NOT NULL,
		type TEXT NOT NULL DEFAULT 'api_key',
		workspace_id TEXT NOT NULL REFERENCES workspaces(id),
		name TEXT NOT NULL,
		key_prefix TEXT NOT NULL,
		key_digest BYTEA NOT NULL UNIQUE,
		key_kind TEXT NOT NULL CHECK (key_kind IN ('bootstrap','standard')),
		authority_kind TEXT NOT NULL CHECK(authority_kind IN ('independent_key','identity_grant')),
		federation_rule_id TEXT REFERENCES auth_federation_rules(id),
		identity_id TEXT REFERENCES auth_identities(id),
		grant_id TEXT,
		rule_revision BIGINT,
		identity_revision BIGINT,
		grant_revision BIGINT,
		role_version BIGINT,
		issuance_operations JSONB,
		parent_credential_id TEXT,
		expires_at TIMESTAMPTZ,
		FOREIGN KEY(workspace_id,grant_id) REFERENCES auth_workspace_grants(workspace_id,id),
		CHECK(((authority_kind='independent_key' AND federation_rule_id IS NULL AND identity_id IS NULL
		 AND grant_id IS NULL AND rule_revision IS NULL AND identity_revision IS NULL AND grant_revision IS NULL
		 AND role_version IS NULL AND issuance_operations IS NULL AND parent_credential_id IS NULL)
		 OR (authority_kind='identity_grant' AND federation_rule_id IS NOT NULL AND identity_id IS NOT NULL
		 AND grant_id IS NOT NULL AND rule_revision>0 AND identity_revision>0 AND grant_revision>0 AND role_version>0
		 AND jsonb_typeof(issuance_operations)='array' AND jsonb_array_length(issuance_operations)>0
		 AND parent_credential_id IS NOT NULL)) IS TRUE),
		created_at TIMESTAMPTZ NOT NULL,
		last_used_at TIMESTAMPTZ,
		revoked_at TIMESTAMPTZ,
		usage_generation BIGINT NOT NULL DEFAULT 1 CHECK (usage_generation > 0),
		PRIMARY KEY (id),
		UNIQUE (workspace_id, id)
	)`

	createPostgreSQLSessionsWorkspaceSeqIndex               = `CREATE INDEX IF NOT EXISTS idx_sessions_workspace_seq ON sessions(workspace_id, storage_sequence)`
	createPostgreSQLSessionsWorkspaceCreatedIndex           = `CREATE INDEX IF NOT EXISTS idx_sessions_workspace_created_id ON sessions(workspace_id, created_at, id)`
	createPostgreSQLSessionsWorkspaceAgentIndex             = `CREATE INDEX IF NOT EXISTS idx_sessions_workspace_agent ON sessions(workspace_id, agent_id, agent_version)`
	createPostgreSQLSessionThreadsPrimaryIndex              = `CREATE UNIQUE INDEX IF NOT EXISTS idx_session_threads_main_unique ON session_threads(workspace_id, session_id) WHERE role = 'main'`
	createPostgreSQLSessionThreadsParentIndex               = `CREATE INDEX IF NOT EXISTS idx_session_threads_parent ON session_threads(workspace_id, session_id, parent_thread_id)`
	createPostgreSQLSessionThreadsSubAgentTaskIndex         = `CREATE UNIQUE INDEX IF NOT EXISTS idx_session_threads_subagent_task_unique ON session_threads(workspace_id, session_id, parent_thread_id, task_name) WHERE role = 'subagent'`
	createPostgreSQLSessionThreadsReviewerTrunkIndex        = `CREATE UNIQUE INDEX IF NOT EXISTS idx_session_threads_reviewer_trunk_unique ON session_threads(workspace_id, session_id, parent_thread_id) WHERE role = 'approval_reviewer' AND is_trunk`
	createPostgreSQLSessionEventsSessionSequenceIndex       = `CREATE INDEX IF NOT EXISTS idx_session_events_session_sequence ON session_events(workspace_id, session_id, sequence)`
	createPostgreSQLSessionEventsInsertStreamPositionIndex  = `CREATE INDEX IF NOT EXISTS idx_session_events_insert_stream_position ON session_events(workspace_id, session_id, insert_stream_position)`
	createPostgreSQLSessionEventsThreadTypeSequenceIndex    = `CREATE INDEX IF NOT EXISTS idx_session_events_thread_type_sequence ON session_events(workspace_id, session_id, session_thread_id, type, sequence)`
	createPostgreSQLSessionEventsThreadRequestTypeIndex     = `CREATE INDEX IF NOT EXISTS idx_session_events_thread_request_type ON session_events(workspace_id, session_id, session_thread_id, model_request_id, type, sequence) WHERE model_request_id IS NOT NULL`
	createPostgreSQLSessionEventsThreadRunningIndex         = `CREATE INDEX IF NOT EXISTS idx_session_events_thread_running_sequence ON session_events(workspace_id, session_id, session_thread_id, sequence) WHERE type IN ('session.status_running', 'session.thread_status_running')`
	createPostgreSQLSessionEventsThreadCloseIndex           = `CREATE INDEX IF NOT EXISTS idx_session_events_thread_close_sequence ON session_events(workspace_id, session_id, session_thread_id, sequence) WHERE type IN ('session.status_idle', 'session.thread_status_idle', 'session.status_terminated', 'session.thread_status_terminated')`
	createPostgreSQLSessionEventsModelToolCallUniqueIndex   = `CREATE UNIQUE INDEX IF NOT EXISTS idx_session_events_model_tool_call_unique ON session_events(workspace_id, session_id, session_thread_id, model_tool_call_id) WHERE model_tool_call_id IS NOT NULL`
	createPostgreSQLSessionEventsToolResultUniqueIndex      = `CREATE UNIQUE INDEX IF NOT EXISTS idx_session_events_tool_result_unique ON session_events(workspace_id, session_id, session_thread_id, tool_use_event_id) WHERE tool_use_event_id IS NOT NULL`
	createPostgreSQLSessionMessagesKindSeqIndex             = `CREATE INDEX IF NOT EXISTS idx_session_messages_kind_seq ON session_messages(workspace_id, session_id, session_thread_id, kind, sequence)`
	createPostgreSQLSessionMessagesModelRequestIndex        = `CREATE UNIQUE INDEX IF NOT EXISTS idx_session_messages_model_request_unique ON session_messages(workspace_id, session_id, session_thread_id, model_request_id) WHERE model_request_id IS NOT NULL`
	createPostgreSQLSessionMessagesInputKeyIndex            = `CREATE UNIQUE INDEX IF NOT EXISTS idx_session_messages_input_key_unique ON session_messages(workspace_id, session_id, session_thread_id, input_key) WHERE input_key IS NOT NULL`
	createPostgreSQLSessionMessagesNoticeKeyIndex           = `CREATE UNIQUE INDEX IF NOT EXISTS idx_session_messages_notice_key_unique ON session_messages(workspace_id, session_id, session_thread_id, notice_key) WHERE notice_key IS NOT NULL`
	createPostgreSQLSessionModelRequestsThreadIndex         = `CREATE INDEX IF NOT EXISTS idx_session_model_requests_thread ON session_model_requests(workspace_id, session_id, session_thread_id, start_sequence)`
	createPostgreSQLSessionToolCallsStatusIndex             = `CREATE INDEX IF NOT EXISTS idx_session_tool_calls_status ON session_tool_calls(workspace_id, session_id, session_thread_id, status)`
	createPostgreSQLSessionMessagePartsToolIdentityIndex    = `CREATE UNIQUE INDEX IF NOT EXISTS idx_session_message_parts_tool_identity ON session_message_parts(workspace_id, message_id, part_kind, model_tool_call_id) WHERE model_tool_call_id IS NOT NULL`
	createPostgreSQLSessionRuntimeInboxControlIndex         = `CREATE INDEX IF NOT EXISTS session_runtime_inbox_control_lookup ON session_runtime_inbox(workspace_id, session_id, control_source_tool_use_event_id, control_operation_id) WHERE control_operation_id IS NOT NULL`
	createPostgreSQLSessionRuntimeInboxAttachmentIndex      = `CREATE INDEX IF NOT EXISTS session_runtime_inbox_attachment_authority_lookup ON session_runtime_inbox(workspace_id, session_id, session_thread_id, runtime_input_id) INCLUDE (input_kind, status)`
	createPostgreSQLBackgroundTasksStatusIndex              = `CREATE INDEX IF NOT EXISTS idx_session_background_tasks_status ON session_background_tasks(workspace_id, session_id, status, updated_at)`
	createPostgreSQLBridgeOperationsRuntimeWriteIndex       = `CREATE INDEX IF NOT EXISTS idx_session_bridge_operations_runtime_write ON session_bridge_operations(workspace_id, session_id, runtime_write_id) WHERE runtime_write_id IS NOT NULL`
	createPostgreSQLRuntimeToolResultsKindIndex             = `CREATE INDEX IF NOT EXISTS idx_session_runtime_tool_results_kind ON session_runtime_tool_results(workspace_id, session_id, tool_kind, updated_at)`
	createPostgreSQLSessionProviderAuthCredentialIndex      = `CREATE INDEX IF NOT EXISTS idx_session_provider_auth_credential ON session_provider_auth(workspace_id, vault_id, credential_id)`        //nolint:gosec // Credential id index name, not a secret value.
	createPostgreSQLPlatformProviderKeysProviderStatusIndex = `CREATE INDEX IF NOT EXISTS idx_platform_provider_keys_provider_status ON platform_provider_keys(provider_id, status, priority, key_id)` //nolint:gosec // Provider key-pool index name, not a secret value.
	createPostgreSQLQueueJobsActiveDedupeIndex              = `CREATE UNIQUE INDEX IF NOT EXISTS idx_queue_jobs_active_dedupe ON queue_jobs(workspace_id, dedupe_key) WHERE status IN ('pending', 'leased')`
	createPostgreSQLQueueJobsLeasedPartitionIndex           = `CREATE UNIQUE INDEX IF NOT EXISTS idx_queue_jobs_leased_partition ON queue_jobs(workspace_id, partition_key) WHERE status = 'leased' AND delivery_scope = 'partition'`
	createPostgreSQLQueueJobsLeasedThreadIndex              = `CREATE UNIQUE INDEX IF NOT EXISTS idx_queue_jobs_leased_thread ON queue_jobs(workspace_id, causal_session_id, delivery_thread_id) WHERE status = 'leased' AND delivery_scope = 'thread'`
	createPostgreSQLQueueJobsLeasedSessionIndex             = `CREATE UNIQUE INDEX IF NOT EXISTS idx_queue_jobs_leased_session ON queue_jobs(workspace_id, causal_session_id) WHERE status = 'leased' AND delivery_scope = 'session'`
	createPostgreSQLQueueJobsPartitionSequenceIndex         = `CREATE UNIQUE INDEX IF NOT EXISTS idx_queue_jobs_partition_sequence ON queue_jobs(workspace_id, partition_key, queue_partition_sequence)`
	createPostgreSQLQueueJobsAvailableIndex                 = `CREATE INDEX IF NOT EXISTS idx_queue_jobs_available ON queue_jobs(workspace_id, kind, status, causal_session_id, delivery_scope, delivery_thread_id, control_class, priority DESC, available_at, queue_partition_sequence) WHERE status = 'pending'`
	createPostgreSQLSessionResourcesSessionSeqIndex         = `CREATE INDEX IF NOT EXISTS idx_session_resources_session_seq ON session_resources(workspace_id, session_id, storage_sequence)`
	createPostgreSQLSessionResourcesTypeIndex               = `CREATE INDEX IF NOT EXISTS idx_session_resources_type ON session_resources(workspace_id, session_id, type, detached_at)`
	createPostgreSQLAgentsWorkspaceSeqIndex                 = `CREATE INDEX IF NOT EXISTS idx_agents_workspace_seq ON agents(workspace_id, storage_sequence)`
	createPostgreSQLEnvironmentsWorkspaceSeqIndex           = `CREATE INDEX IF NOT EXISTS idx_environments_workspace_seq ON environments(workspace_id, storage_sequence)`
	createPostgreSQLVaultsWorkspaceSeqIndex                 = `CREATE INDEX IF NOT EXISTS idx_vaults_workspace_seq ON vaults(workspace_id, storage_sequence)`
	createPostgreSQLCredentialsVaultSeqIndex                = `CREATE INDEX IF NOT EXISTS idx_credentials_vault_seq ON credentials(workspace_id, vault_id, storage_sequence)` //nolint:gosec // G101: schema DDL, not a secret
	createPostgreSQLApiKeysWorkspaceSeqIndex                = `CREATE INDEX IF NOT EXISTS idx_api_keys_workspace_seq ON api_keys(workspace_id, storage_sequence)`             //nolint:gosec // G101: schema DDL, not a secret
	createPostgreSQLCredentialsActiveMCPURLIndex            = `CREATE UNIQUE INDEX IF NOT EXISTS idx_credentials_active_mcp_url_unique ON credentials(workspace_id, vault_id, mcp_server_url) WHERE archived_at IS NULL AND mcp_server_url <> '' AND auth_type IN ('mcp_oauth', 'static_bearer')`

	createPostgreSQLApiKeysBootstrapUniqueIndex = `CREATE UNIQUE INDEX IF NOT EXISTS idx_api_keys_bootstrap_unique ON api_keys(workspace_id) WHERE key_kind = 'bootstrap'` //nolint:gosec // G101: schema DDL, not a secret

)

const (
	createPostgreSQLQueueJobsJobRunnerScanIndex = `CREATE INDEX IF NOT EXISTS idx_queue_job_runner_scan ON queue_jobs(workspace_id, negative_priority, available_at, partition_key, queue_partition_sequence, id) WHERE status = 'pending' AND kind IN ('runtime_input', 'runtime_recovery', 'runtime_config_update', 'cleanup_session', 'session_delete_cleanup')`
	createPostgreSQLQueueJobsJobRunnerDueIndex  = `CREATE INDEX IF NOT EXISTS idx_queue_job_runner_due ON queue_jobs(available_at, id) WHERE status = 'pending' AND kind IN ('runtime_input', 'runtime_recovery', 'runtime_config_update', 'cleanup_session', 'session_delete_cleanup')`
)

var postgresqlContract = mustLoadPostgreSQLContract()

func mustLoadPostgreSQLContract() database.PostgreSQL {
	contract, err := database.LoadPostgreSQL()
	if err != nil {
		panic(err)
	}
	return contract
}

type PostgreSQLSchemaError struct {
	Stage string
	cause error
}

func (e *PostgreSQLSchemaError) Error() string {
	return fmt.Sprintf("postgresql: schema initialization step %q failed", e.Stage)
}

type postgresqlSchemaStep struct {
	name string
	ddl  string
}

type postgresqlSchemaExecutor interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func executePostgreSQLSchemaSteps(ctx context.Context, executor postgresqlSchemaExecutor, steps []postgresqlSchemaStep) error {
	for _, step := range steps {
		if _, err := executor.ExecContext(ctx, step.ddl); err != nil {
			return &PostgreSQLSchemaError{Stage: step.name, cause: err}
		}
	}
	return nil
}

func postgresqlBaselineSteps() []postgresqlSchemaStep {
	steps := []postgresqlSchemaStep{
		{"create_workspaces", createPostgreSQLWorkspacesTable},
	}
	steps = append(steps, postgresqlAuthTableSteps()...)
	steps = append(steps, []postgresqlSchemaStep{
		{"create_environments", createPostgreSQLEnvironmentsTable},
		{"create_agents", createPostgreSQLAgentsTable},
		{"create_agent_versions", createPostgreSQLAgentVersionsTable},
		{"create_vaults", createPostgreSQLVaultsTable},
		{"create_credentials", createPostgreSQLCredentialsTable},
		{"create_api_keys", createPostgreSQLApiKeysTable},
		{"create_sessions", createPostgreSQLSessionsTable},
		{"create_session_threads", createPostgreSQLSessionThreadsTable},
		{"create_session_events", createPostgreSQLSessionEventsTable},
		{"create_session_event_stream_changes", createPostgreSQLSessionEventStreamChangesTable},
		{"create_session_event_idempotency_keys", createPostgreSQLSessionEventIdempotencyKeysTable},
		{"create_session_event_feed_retention", createPostgreSQLSessionEventFeedRetentionTable},
		{"create_session_model_requests", createPostgreSQLSessionModelRequestsTable},
		{"create_session_messages", createPostgreSQLSessionMessagesTable},
		{"create_session_message_parts", createPostgreSQLSessionMessagePartsTable},
		{"create_session_thread_context_prefixes", createPostgreSQLSessionThreadContextPrefixesTable},
		{"create_session_thread_prompts", createPostgreSQLSessionThreadPromptsTable},
		{"create_session_tool_calls", createPostgreSQLSessionToolCallsTable},
		{"create_session_background_tasks", createPostgreSQLSessionBackgroundTasksTable},
		{"create_session_runtime_inbox", createPostgreSQLSessionRuntimeInboxTable},
		{"create_session_runtime_binding_generation_sequence", createPostgreSQLSessionRuntimeBindingGenerationSequence},
		{"create_runtime_process_pods", createPostgreSQLRuntimeProcessPodsTable},
		{"create_runtime_processes", createPostgreSQLRuntimeProcessesTable},
		{"index_runtime_processes_current", createPostgreSQLRuntimeProcessesCurrentIndex},
		{"create_runtime_process_liveness", createPostgreSQLRuntimeProcessLivenessTable},
		{"create_runtime_process_lock", createPostgreSQLRuntimeProcessLockFunction},
		{"revoke_runtime_process_lock_public", revokePostgreSQLRuntimeProcessLockPublic},
		{"create_runtime_process_liveness_lock", createPostgreSQLRuntimeProcessLivenessLockFunction},
		{"revoke_runtime_process_liveness_lock_public", revokePostgreSQLRuntimeProcessLivenessLockPublic},
		{"create_session_runtime_bindings", createPostgreSQLSessionRuntimeBindingsTable},
		{"create_session_runtime_handoffs", createPostgreSQLSessionRuntimeHandoffsTable},
		{"create_session_runtime_handoff_threads", createPostgreSQLSessionRuntimeHandoffThreadsTable},
		{"create_session_runtime_status", createPostgreSQLSessionRuntimeStatusTable},
		{"create_session_bridge_operations", createPostgreSQLSessionBridgeOperationsTable},
		{"create_session_runtime_tool_results", createPostgreSQLSessionRuntimeToolResultsTable},
		{"create_session_transient_attachments", createPostgreSQLSessionTransientAttachmentsTable},
		{"create_session_attachments", createPostgreSQLSessionAttachmentsTable},
		{"index_session_attachments_content", "CREATE INDEX IF NOT EXISTS idx_session_attachments_content ON session_attachments(workspace_id, content_sha256)"},
		{"index_session_attachments_session", "CREATE INDEX IF NOT EXISTS idx_session_attachments_session ON session_attachments(workspace_id, session_id)"},
		{"index_session_attachments_created", "CREATE INDEX IF NOT EXISTS idx_session_attachments_created ON session_attachments(created_at)"},
		{"create_session_attachment_uploads", createPostgreSQLSessionAttachmentUploadsTable},
		{"index_session_attachment_uploads_content", "CREATE INDEX IF NOT EXISTS idx_session_attachment_uploads_content ON session_attachment_uploads(workspace_id, content_sha256)"},
		{"index_session_attachment_uploads_check_after", "CREATE INDEX IF NOT EXISTS idx_session_attachment_uploads_check_after ON session_attachment_uploads(check_after)"},
		{"create_session_resources", createPostgreSQLSessionResourcesTable},
		{"create_session_github_repository_resources", createPostgreSQLSessionGitHubRepositoryResourcesTable},
		{"create_session_provider_auth", createPostgreSQLSessionProviderAuthTable},
		{"create_platform_provider_keys", createPostgreSQLPlatformProviderKeysTable},
		{"create_queue_partition_counters", createPostgreSQLQueuePartitionCountersTable},
		{"create_queue_jobs", createPostgreSQLQueueJobsTable},
		{"comment_queue_jobs_ready_at", commentPostgreSQLQueueJobsReadyAt},
	}...)
	steps = append(steps, postgresqlInstanceTableSteps()...)
	steps = append(steps, postgresqlComputerTableSteps()...)
	steps = append(steps, postgresqlToolDispatchTableSteps()...)
	steps = append(steps, postgresqlDriveTableSteps()...)
	steps = append(steps, postgresqlCleanupScheduleTableSteps()...)
	steps = append(steps, []postgresqlSchemaStep{
		{"create_sessions_agent_version_id_function", createPostgreSQLSessionsAgentVersionIDFunction},
		{"create_sessions_agent_version_id_trigger", createPostgreSQLSessionsAgentVersionIDTrigger},

		{"index_sessions_workspace_seq", createPostgreSQLSessionsWorkspaceSeqIndex},
		{"index_sessions_workspace_created_id", createPostgreSQLSessionsWorkspaceCreatedIndex},
		{"index_sessions_workspace_agent", createPostgreSQLSessionsWorkspaceAgentIndex},
		{"index_session_threads_primary_unique", createPostgreSQLSessionThreadsPrimaryIndex},
		{"index_session_threads_parent", createPostgreSQLSessionThreadsParentIndex},
		{"index_session_threads_subagent_task_unique", createPostgreSQLSessionThreadsSubAgentTaskIndex},
		{"index_session_threads_reviewer_trunk_unique", createPostgreSQLSessionThreadsReviewerTrunkIndex},
		{"index_session_events_session_sequence", createPostgreSQLSessionEventsSessionSequenceIndex},
		{"index_session_events_insert_stream_position", createPostgreSQLSessionEventsInsertStreamPositionIndex},
		{"index_session_events_thread_type_sequence", createPostgreSQLSessionEventsThreadTypeSequenceIndex},
		{"index_session_events_thread_request_type", createPostgreSQLSessionEventsThreadRequestTypeIndex},
		{"index_session_events_thread_running_sequence", createPostgreSQLSessionEventsThreadRunningIndex},
		{"index_session_events_thread_close_sequence", createPostgreSQLSessionEventsThreadCloseIndex},
		{"index_session_events_model_tool_call_unique", createPostgreSQLSessionEventsModelToolCallUniqueIndex},
		{"index_session_events_tool_result_unique", createPostgreSQLSessionEventsToolResultUniqueIndex},
		{"index_session_messages_kind_seq", createPostgreSQLSessionMessagesKindSeqIndex},
		{"index_session_messages_model_request_unique", createPostgreSQLSessionMessagesModelRequestIndex},
		{"index_session_messages_input_key_unique", createPostgreSQLSessionMessagesInputKeyIndex},
		{"index_session_messages_notice_key_unique", createPostgreSQLSessionMessagesNoticeKeyIndex},
		{"index_session_model_requests_thread", createPostgreSQLSessionModelRequestsThreadIndex},
		{"index_session_tool_calls_status", createPostgreSQLSessionToolCallsStatusIndex},
		{"index_session_message_parts_tool_identity", createPostgreSQLSessionMessagePartsToolIdentityIndex},
		{"index_session_runtime_inbox_attachment_authority", createPostgreSQLSessionRuntimeInboxAttachmentIndex},
		{"index_session_runtime_inbox_control_lookup", createPostgreSQLSessionRuntimeInboxControlIndex},
		{"index_session_background_tasks_status", createPostgreSQLBackgroundTasksStatusIndex},
		{"index_session_runtime_status_cleanup_global_due", createPostgreSQLRuntimeStatusCleanupGlobalDueIndex},
		{"index_session_bridge_operations_runtime_write", createPostgreSQLBridgeOperationsRuntimeWriteIndex},
		{"index_session_runtime_tool_results_kind", createPostgreSQLRuntimeToolResultsKindIndex},
		{"index_session_provider_auth_credential", createPostgreSQLSessionProviderAuthCredentialIndex},
		{"index_platform_provider_keys_provider_status", createPostgreSQLPlatformProviderKeysProviderStatusIndex},
		{"index_queue_jobs_active_dedupe", createPostgreSQLQueueJobsActiveDedupeIndex},
		{"index_queue_jobs_leased_partition", createPostgreSQLQueueJobsLeasedPartitionIndex},
		{"index_queue_jobs_leased_thread", createPostgreSQLQueueJobsLeasedThreadIndex},
		{"index_queue_jobs_leased_session", createPostgreSQLQueueJobsLeasedSessionIndex},
		{"index_queue_jobs_partition_sequence", createPostgreSQLQueueJobsPartitionSequenceIndex},
		{"index_queue_jobs_available", createPostgreSQLQueueJobsAvailableIndex},
		{"index_queue_job_runner_scan", createPostgreSQLQueueJobsJobRunnerScanIndex},
		{"index_queue_job_runner_due", createPostgreSQLQueueJobsJobRunnerDueIndex},
		{"index_session_resources_session_seq", createPostgreSQLSessionResourcesSessionSeqIndex},
		{"index_session_resources_type", createPostgreSQLSessionResourcesTypeIndex},
		{"index_agents_workspace_seq", createPostgreSQLAgentsWorkspaceSeqIndex},
		{"index_environments_workspace_seq", createPostgreSQLEnvironmentsWorkspaceSeqIndex},
		{"index_vaults_workspace_seq", createPostgreSQLVaultsWorkspaceSeqIndex},
		{"index_credentials_vault_seq", createPostgreSQLCredentialsVaultSeqIndex},
		{"index_credentials_active_mcp_url_unique", createPostgreSQLCredentialsActiveMCPURLIndex},
		{"index_api_keys_workspace_seq", createPostgreSQLApiKeysWorkspaceSeqIndex},
		{"index_api_keys_bootstrap_unique", createPostgreSQLApiKeysBootstrapUniqueIndex},
	}...)
	steps = append(steps, postgresqlRetentionIndexSteps()...)

	for _, table := range postgresqlContract.WorkspaceTables {
		steps = append(steps,
			postgresqlSchemaStep{
				name: "rls_enable_" + table,
				ddl:  fmt.Sprintf("ALTER TABLE %s ENABLE ROW LEVEL SECURITY", quoteIdentifier(table)),
			},
			postgresqlSchemaStep{
				name: "rls_force_" + table,
				ddl:  fmt.Sprintf("ALTER TABLE %s FORCE ROW LEVEL SECURITY", quoteIdentifier(table)),
			},
			postgresqlSchemaStep{
				name: "rls_policy_workspace_isolation_" + table,
				ddl:  fmt.Sprintf("DROP POLICY IF EXISTS workspace_isolation ON %s", quoteIdentifier(table)),
			},
			postgresqlSchemaStep{
				name: "rls_policy_workspace_isolation_" + table,
				ddl: fmt.Sprintf(`CREATE POLICY workspace_isolation ON %s
				USING (workspace_id = current_setting('tetral.workspace_id', true))
				WITH CHECK (workspace_id = current_setting('tetral.workspace_id', true))`,
					quoteIdentifier(table)),
			},
		)
	}

	for _, table := range postgresqlContract.AppendOnlyWorkspaceTables {
		quoted := quoteIdentifier(table)
		steps = append(steps,
			postgresqlSchemaStep{name: "rls_enable_" + table, ddl: fmt.Sprintf("ALTER TABLE %s ENABLE ROW LEVEL SECURITY", quoted)},
			postgresqlSchemaStep{name: "rls_force_" + table, ddl: fmt.Sprintf("ALTER TABLE %s FORCE ROW LEVEL SECURITY", quoted)},
			postgresqlSchemaStep{name: "rls_policy_workspace_select_" + table + "_drop", ddl: fmt.Sprintf("DROP POLICY IF EXISTS workspace_select ON %s", quoted)},
			postgresqlSchemaStep{name: "rls_policy_workspace_insert_" + table + "_drop", ddl: fmt.Sprintf("DROP POLICY IF EXISTS workspace_insert ON %s", quoted)},
			postgresqlSchemaStep{name: "rls_policy_workspace_select_" + table, ddl: fmt.Sprintf(`CREATE POLICY workspace_select ON %s
		FOR SELECT
		USING (workspace_id = current_setting('tetral.workspace_id', true))`, quoted)},
			postgresqlSchemaStep{name: "rls_policy_workspace_insert_" + table, ddl: fmt.Sprintf(`CREATE POLICY workspace_insert ON %s
		FOR INSERT
		WITH CHECK (workspace_id = current_setting('tetral.workspace_id', true))`, quoted)},
		)
	}

	for _, table := range []string{"api_keys", "auth_workspace_grants", "auth_access_tokens"} {
		predicate := fmt.Sprintf("current_setting('tetral.auth_lookup', true) = 'true' AND current_user = (SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = 'public.%s'::regclass)", table)
		steps = append(steps,
			postgresqlSchemaStep{name: "rls_policy_auth_lookup_drop_" + table, ddl: "DROP POLICY IF EXISTS auth_lookup ON " + table},
			postgresqlSchemaStep{name: "rls_policy_auth_lookup_" + table, ddl: fmt.Sprintf("CREATE POLICY auth_lookup ON %s FOR ALL USING (%s) WITH CHECK (%s)", table, predicate, predicate)},
		)
	}
	steps = append(steps, postgresqlAuthFunctionSteps()...)
	steps = append(steps, postgresqlInstanceFunctionSteps()...)
	steps = append(steps, postgresqlComputerFunctionSteps()...)
	steps = append(steps, postgresqlJobRunnerDiscoverySteps()...)
	steps = append(steps, postgresqlCleanupDiscoverySteps()...)
	steps = append(steps, postgresqlRetentionMaintenanceSteps()...)

	steps = append(steps,
		postgresqlSchemaStep{
			name: "rls_policy_queue_maintenance_drop",
			ddl:  "DROP POLICY IF EXISTS queue_maintenance ON queue_jobs",
		},
		postgresqlSchemaStep{
			name: "rls_policy_queue_maintenance",
			ddl: `CREATE POLICY queue_maintenance ON queue_jobs
			USING (current_setting('tetral.queue_maintenance', true) = 'true')
			WITH CHECK (current_setting('tetral.queue_maintenance', true) = 'true')`,
		},
		postgresqlSchemaStep{
			name: "rls_policy_queue_counter_maintenance_drop",
			ddl:  "DROP POLICY IF EXISTS queue_maintenance ON queue_partition_counters",
		},
		postgresqlSchemaStep{
			name: "rls_policy_queue_counter_maintenance",
			ddl: `CREATE POLICY queue_maintenance ON queue_partition_counters
			USING (current_setting('tetral.queue_maintenance', true) = 'true')
			WITH CHECK (current_setting('tetral.queue_maintenance', true) = 'true')`,
		},
		postgresqlSchemaStep{
			name: "rls_policy_transient_attachment_gc_drop",
			ddl:  "DROP POLICY IF EXISTS transient_attachment_gc ON session_transient_attachments; DROP POLICY IF EXISTS transient_attachment_gc_select ON session_transient_attachments; DROP POLICY IF EXISTS transient_attachment_gc_update ON session_transient_attachments",
		},
		postgresqlSchemaStep{
			name: "rls_policy_transient_attachment_gc_select",
			ddl: `CREATE POLICY transient_attachment_gc_select ON session_transient_attachments
			FOR SELECT
			USING (current_setting('tetral.transient_attachment_gc', true) = 'true')`,
		},
		postgresqlSchemaStep{
			name: "rls_policy_transient_attachment_gc_update",
			ddl: `CREATE POLICY transient_attachment_gc_update ON session_transient_attachments
			FOR UPDATE
			USING (current_setting('tetral.transient_attachment_gc', true) = 'true')
			WITH CHECK (current_setting('tetral.transient_attachment_gc', true) = 'true')`,
		},
		postgresqlSchemaStep{
			name: "rls_policy_attachment_gc_select",
			ddl: `CREATE POLICY attachment_gc_select ON session_attachments
			FOR SELECT
			USING (current_setting('tetral.attachment_gc', true) = 'true')`,
		},
		postgresqlSchemaStep{
			name: "rls_policy_attachment_upload_gc_select",
			ddl: `CREATE POLICY attachment_gc_select ON session_attachment_uploads
			FOR SELECT
			USING (current_setting('tetral.attachment_gc', true) = 'true')`,
		},
		postgresqlSchemaStep{
			name: "rls_policy_transient_attachment_gc_execution_drop",
			ddl:  "DROP POLICY IF EXISTS transient_attachment_gc_select ON session_runtime_tool_results",
		},
		postgresqlSchemaStep{
			name: "rls_policy_transient_attachment_gc_execution_select",
			ddl: `CREATE POLICY transient_attachment_gc_select ON session_runtime_tool_results
			FOR SELECT
			USING (current_setting('tetral.transient_attachment_gc', true) = 'true')`,
		},
	)

	return steps
}

func quoteIdentifier(name string) string {
	return `"` + name + `"`
}

func WithWorkspaceTx(ctx context.Context, db *sql.DB, workspaceID string, fn func(*sql.Tx) error) error {
	if workspaceID == "" {
		return errors.New("storage: WithWorkspaceTx requires a non-empty workspace_id")
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	if _, err := tx.ExecContext(ctx,
		"SELECT set_config('tetral.workspace_id', $1, true)",
		workspaceID,
	); err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	committed = true
	return nil
}

const SessionRuntimeMutationAdvisoryLockCategory int32 = 0x7365_7372

type transactionExecutor interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func SessionRuntimeMutationAdvisoryLockResource(workspaceID string, sessionID string) (int32, error) {
	if workspaceID == "" {
		return 0, errors.New("storage: session runtime mutation lock requires a non-empty workspace_id")
	}
	if sessionID == "" {
		return 0, errors.New("storage: session runtime mutation lock requires a non-empty session_id")
	}
	sum := sha256.Sum256([]byte(workspaceID + "\x00" + sessionID))
	return int32(binary.BigEndian.Uint32(sum[:4])), nil
}

func AcquireSessionRuntimeMutationLock(ctx context.Context, tx transactionExecutor, workspaceID string, sessionID string) error {
	resource, err := SessionRuntimeMutationAdvisoryLockResource(workspaceID, sessionID)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx,
		"SELECT pg_advisory_xact_lock($1, $2)",
		SessionRuntimeMutationAdvisoryLockCategory,
		resource,
	)
	return err
}

type RuntimeRoleError struct {
	Role        string
	IsSuperuser bool
	BypassesRLS bool
}

func (e *RuntimeRoleError) Error() string {
	return fmt.Sprintf(
		"postgresql: runtime role %q is unsafe for workspace RLS (superuser=%v, bypassrls=%v); use a non-superuser NOBYPASSRLS role for Engine connections",
		e.Role, e.IsSuperuser, e.BypassesRLS,
	)
}

func VerifyRuntimeRole(ctx context.Context, db *sql.DB) error {
	var role string
	var isSuperuser, bypassRLS bool
	err := db.QueryRowContext(ctx,
		`SELECT current_user::text, rolsuper, rolbypassrls
		   FROM pg_roles WHERE rolname = current_user`,
	).Scan(&role, &isSuperuser, &bypassRLS)
	if err != nil {
		return err
	}
	if isSuperuser || bypassRLS {
		return &RuntimeRoleError{
			Role:        role,
			IsSuperuser: isSuperuser,
			BypassesRLS: bypassRLS,
		}
	}
	return nil
}
