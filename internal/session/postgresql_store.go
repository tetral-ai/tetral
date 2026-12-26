package session

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/dbnotify"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/quota"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/sessioneventwrite"
	"github.com/tetral-ai/tetral/internal/storage"
	"github.com/tetral-ai/tetral/internal/threadagent"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type PostgreSQLSessionStore struct {
	client          *dbconnect.Client
	pageTokenSecret []byte
}

type StoreOption func(*PostgreSQLSessionStore)

func WithPageTokenSecret(secret []byte) StoreOption {
	return func(s *PostgreSQLSessionStore) {
		s.pageTokenSecret = append([]byte(nil), secret...)
	}
}

func NewPostgreSQLSessionStore(runtimeClient *dbconnect.Client, options ...StoreOption) *PostgreSQLSessionStore {
	store := &PostgreSQLSessionStore{client: runtimeClient}
	for _, option := range options {
		option(store)
	}
	if len(store.pageTokenSecret) == 0 {
		store.pageTokenSecret = make([]byte, 32)
		if _, err := rand.Read(store.pageTokenSecret); err != nil {
			panic("session: page token entropy unavailable")
		}
	}
	return store
}

func (s *PostgreSQLSessionStore) WithWorkspaceTx(ctx context.Context, ws workspace.ID, fn func(Transaction) error) error {
	if ws == "" {
		return &ValidationError{Message: "workspace_id is required"}
	}
	var committed *postgresqlTransaction
	err := s.client.WithWorkspaceTx(ctx, string(ws), "session.transaction", func(tx *dbconnect.Tx) error {
		committed = &postgresqlTransaction{
			store:       s,
			workspaceID: ws,
			tx:          postgresqlTxAdapter{tx: tx},
		}
		return fn(committed)
	})
	if err == nil && committed != nil {
		for _, binding := range committed.preparations {
			computer.RecordPreparationStarted(ctx, binding)
		}
	}
	return err
}

func (s *PostgreSQLSessionStore) WithWorkspaceTxAndCleanup(ctx context.Context, ws workspace.ID, fn func(Transaction) error, onCommitFailure func()) error {
	if ws == "" {
		return &ValidationError{Message: "workspace_id is required"}
	}
	var committed *postgresqlTransaction
	err := s.client.WithWorkspaceTxAndCleanup(ctx, string(ws), "session.transaction", func(tx *dbconnect.Tx) error {
		committed = &postgresqlTransaction{
			store:       s,
			workspaceID: ws,
			tx:          postgresqlTxAdapter{tx: tx},
		}
		return fn(committed)
	}, onCommitFailure)
	if err == nil && committed != nil {
		for _, binding := range committed.preparations {
			computer.RecordPreparationStarted(ctx, binding)
		}
	}
	return err
}

func (s *PostgreSQLSessionStore) WithRuntimeMutationTx(ctx context.Context, ws workspace.ID, sessionID string, fn func(Transaction) error) error {
	resource, err := storage.SessionRuntimeMutationAdvisoryLockResource(string(ws), sessionID)
	if err != nil {
		return &ValidationError{Message: "session runtime mutation lock is invalid"}
	}
	var committed *postgresqlTransaction
	err = s.client.WithWorkspaceTx(ctx, string(ws), "session.runtime_mutation", func(tx *dbconnect.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1, $2)", storage.SessionRuntimeMutationAdvisoryLockCategory, resource); err != nil {
			return err
		}
		committed = &postgresqlTransaction{
			store:       s,
			workspaceID: ws,
			tx:          postgresqlTxAdapter{tx: tx},
		}
		return fn(committed)
	})
	if err == nil && committed != nil {
		for _, binding := range committed.preparations {
			computer.RecordPreparationStarted(ctx, binding)
		}
	}
	return err
}

func (s *PostgreSQLSessionStore) Get(ctx context.Context, ws workspace.ID, sessionID string) (*Session, error) {
	var got *Session
	if err := s.WithWorkspaceTx(ctx, ws, func(tx Transaction) error {
		var err error
		got, err = tx.GetSession(ctx, sessionID)
		return err
	}); err != nil {
		return nil, err
	}
	return got, nil
}

func (s *PostgreSQLSessionStore) List(ctx context.Context, ws workspace.ID, options ListOptions) (*StoreListResult, error) {
	var (
		data    []*Session
		hasMore bool
	)
	if err := s.WithWorkspaceTx(ctx, ws, func(tx Transaction) error {
		var err error
		data, hasMore, err = tx.ListSessions(ctx, options)
		return err
	}); err != nil {
		return nil, err
	}
	var nextPage *string
	if hasMore && len(data) > 0 {
		last := data[len(data)-1]
		token, err := encodePageToken(
			s.pageTokenSecret,
			pageTokenPayload{
				Kind:      pageKindSessions,
				CreatedAt: last.CreatedAt.UTC().Format(pageTokenTimeFormat),
				SessionID: last.ID,
			},
			sessionListAssociatedData(ws, options),
		)
		if err != nil {
			return nil, err
		}
		nextPage = &token
	}
	return &StoreListResult{Data: data, NextPage: nextPage}, nil
}

func (s *PostgreSQLSessionStore) ListSessionProviderAuth(ctx context.Context, ws workspace.ID, sessionID string) (ProviderSelectors, error) {
	var selectors ProviderSelectors
	if err := s.WithWorkspaceTx(ctx, ws, func(tx Transaction) error {
		postgresTx, ok := tx.(*postgresqlTransaction)
		if !ok {
			return errors.New("session: postgresql transaction required")
		}
		var err error
		selectors, err = postgresTx.ListSessionProviderAuth(ctx, sessionID)
		return err
	}); err != nil {
		return nil, err
	}
	return selectors, nil
}

func (s *PostgreSQLSessionStore) ListThreads(ctx context.Context, ws workspace.ID, sessionID string, options ThreadListOptions) (*StoreThreadListResult, error) {
	var (
		data    []*Thread
		hasMore bool
	)
	if err := s.WithWorkspaceTx(ctx, ws, func(tx Transaction) error {
		postgresTx, ok := tx.(*postgresqlTransaction)
		if !ok {
			return errors.New("session: postgresql transaction required")
		}
		var err error
		if _, err = tx.GetSession(ctx, sessionID); err != nil {
			return err
		}
		data, hasMore, err = postgresTx.ListThreads(ctx, sessionID, options)
		if err != nil {
			return err
		}
		for _, thread := range data {
			if err = postgresTx.loadThreadTokens(ctx, sessionID, thread); err != nil {
				return err
			}
		}
		return err
	}); err != nil {
		return nil, err
	}
	var nextPage *string
	if hasMore && len(data) > 0 {
		last := data[len(data)-1]
		token, err := encodePageToken(
			s.pageTokenSecret,
			threadPageTokenPayload(last),
			threadListAssociatedData(ws, sessionID),
		)
		if err != nil {
			return nil, err
		}
		nextPage = &token
	}
	return &StoreThreadListResult{Data: data, NextPage: nextPage}, nil
}

func (s *PostgreSQLSessionStore) GetThread(ctx context.Context, ws workspace.ID, sessionID string, threadID string) (*Thread, error) {
	var thread *Thread
	if err := s.WithWorkspaceTx(ctx, ws, func(tx Transaction) error {
		postgresTx, ok := tx.(*postgresqlTransaction)
		if !ok {
			return errors.New("session: postgresql transaction required")
		}
		var err error
		if _, err = tx.GetSession(ctx, sessionID); err != nil {
			return err
		}
		thread, err = postgresTx.GetThread(ctx, sessionID, threadID)
		if err != nil {
			return err
		}
		return postgresTx.loadThreadTokens(ctx, sessionID, thread)
	}); err != nil {
		return nil, err
	}
	return thread, nil
}

func (s *PostgreSQLSessionStore) ArchiveThread(ctx context.Context, ws workspace.ID, sessionID string, threadID string, archivedAt time.Time) (*Thread, error) {
	var thread *Thread
	if err := s.WithWorkspaceTx(ctx, ws, func(tx Transaction) error {
		postgresTx, ok := tx.(*postgresqlTransaction)
		if !ok {
			return errors.New("session: postgresql transaction required")
		}
		var err error
		if _, err = tx.GetSession(ctx, sessionID); err != nil {
			return err
		}
		thread, err = postgresTx.ArchiveThread(ctx, sessionID, threadID, archivedAt)
		if err != nil {
			return err
		}
		return postgresTx.loadThreadTokens(ctx, sessionID, thread)
	}); err != nil {
		return nil, err
	}
	return thread, nil
}

type postgresqlTxAdapter struct {
	tx *dbconnect.Tx
}

func (a postgresqlTxAdapter) Exec(ctx context.Context, query string, args ...any) (ExecResult, error) {
	return a.tx.Exec(ctx, query, args...)
}

func (a postgresqlTxAdapter) QueryRows(ctx context.Context, query string, args ...any) (QueryRows, error) {
	return a.tx.QueryRows(ctx, query, args...)
}

func (a postgresqlTxAdapter) QueryRowScanner(ctx context.Context, query string, args ...any) RowScanner {
	return a.tx.QueryRowScanner(ctx, query, args...)
}

type postgresqlTransaction struct {
	store        *PostgreSQLSessionStore
	workspaceID  workspace.ID
	tx           txExecutor
	preparations []computer.Binding
}

func (t *postgresqlTransaction) Exec(ctx context.Context, query string, args ...any) (ExecResult, error) {
	return t.tx.Exec(ctx, query, args...)
}

func (t *postgresqlTransaction) QueryRows(ctx context.Context, query string, args ...any) (QueryRows, error) {
	return t.tx.QueryRows(ctx, query, args...)
}

func (t *postgresqlTransaction) QueryRowScanner(ctx context.Context, query string, args ...any) RowScanner {
	return t.tx.QueryRowScanner(ctx, query, args...)
}

func (t *postgresqlTransaction) CreateSession(ctx context.Context, sess *Session) error {
	if sess == nil {
		return &ValidationError{Message: "session is required"}
	}
	if sess.WorkspaceID == "" {
		sess.WorkspaceID = t.workspaceID
	}
	if sess.WorkspaceID != t.workspaceID {
		return &ValidationError{Message: "workspace_id mismatch"}
	}
	if err := quota.Admit(ctx, t.tx.Exec, t.workspaceID, quota.Sessions); err != nil {
		return err
	}
	if sess.Type == "" {
		sess.Type = "session"
	}
	if sess.Status == "" {
		sess.Status = StatusIdle
	}
	if err := validateStatus(sess.Status); err != nil {
		return err
	}
	if sess.LifecycleState == "" {
		sess.LifecycleState = LifecycleStateActive
	}
	if err := validateLifecycleState(sess.LifecycleState); err != nil {
		return err
	}
	if sess.ConfigGeneration <= 0 {
		sess.ConfigGeneration = 1
	}
	metadataJSON, err := json.Marshal(nonNilMetadata(sess.Metadata))
	if err != nil {
		return err
	}
	vaultIDsJSON, err := json.Marshal(nonNilStringSlice(sess.VaultIDs))
	if err != nil {
		return err
	}
	runtimeAgentConfigJSON, err := encodeRuntimeAgentConfig(sess.RuntimeAgentConfig)
	if err != nil {
		return err
	}
	effortsJSON, err := encodeEfforts(sess.Efforts)
	if err != nil {
		return err
	}
	if _, err := t.tx.Exec(ctx,
		`INSERT INTO sessions (
			workspace_id, id, type, title, metadata_json, status, lifecycle_state, archived_at,
			config_generation, installed_tools_json, agent_id, agent_version_id, agent_version, vault_ids_json, reviewer_instructions, created_at, updated_at,
			model_efforts_json, needs_model_efforts
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)`,
		string(t.workspaceID),
		sess.ID,
		sess.Type,
		nullablePointerString(sess.Title),
		string(metadataJSON),
		string(sess.Status),
		string(sess.LifecycleState),
		sess.ArchivedAt,
		sess.ConfigGeneration,
		runtimeAgentConfigJSON,
		sess.AgentID,
		sess.AgentVersionID,
		sess.AgentVersion,
		string(vaultIDsJSON),
		nullablePointerString(sess.ReviewerInstructions),
		sess.CreatedAt,
		sess.UpdatedAt,
		effortsJSON,
		sess.NeedsEfforts,
	); err != nil {
		return mapPostgreSQLSessionError(err)
	}
	runtimeStatus := "idle"
	var idleSince any = sess.CreatedAt
	if sess.Status == StatusRunning {
		runtimeStatus = "running"
		idleSince = nil
	}
	if _, err := t.tx.Exec(ctx,
		`INSERT INTO session_runtime_status (
			workspace_id, session_id, status, idle_since, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6)`,
		string(t.workspaceID),
		sess.ID,
		runtimeStatus,
		idleSince,
		sess.CreatedAt,
		sess.UpdatedAt,
	); err != nil {
		return mapPostgreSQLSessionError(err)
	}
	return nil
}

func (t *postgresqlTransaction) CreatePrimaryThread(ctx context.Context, thread *Thread) error {
	if thread == nil {
		return &ValidationError{Message: "session thread is required"}
	}
	if thread.WorkspaceID == "" {
		thread.WorkspaceID = t.workspaceID
	}
	if thread.WorkspaceID != t.workspaceID {
		return &ValidationError{Message: "workspace_id mismatch"}
	}
	if thread.ID == "" {
		return &ValidationError{Message: "thread_id is required"}
	}
	if thread.SessionID == "" {
		return &ValidationError{Message: "session_id is required"}
	}
	if thread.ParentThreadID != nil {
		return &ValidationError{Message: "primary thread cannot have a parent"}
	}
	if thread.Role == "" {
		thread.Role = ThreadRoleMain
	}
	if thread.Role != ThreadRoleMain {
		return &ValidationError{Message: "primary thread role must be main"}
	}
	if err := validateThreadRole(thread.Role); err != nil {
		return err
	}
	if thread.Visibility == "" {
		thread.Visibility = ThreadVisibilityPublic
	}
	if thread.Visibility != ThreadVisibilityPublic {
		return &ValidationError{Message: "primary thread visibility must be public"}
	}
	if err := validateThreadVisibility(thread.Visibility); err != nil {
		return err
	}
	if thread.Status == "" {
		thread.Status = ThreadStatusIdle
	}
	if err := validateThreadStatus(thread.Status); err != nil {
		return err
	}
	var agentJSON *string
	if thread.Agent != nil {
		text, err := thread.Agent.JSON()
		if err != nil {
			return err
		}
		agentJSON = &text
	}
	if thread.CreatedAt.IsZero() {
		thread.CreatedAt = storage.Now()
	}
	if thread.LastActiveAt.IsZero() {
		thread.LastActiveAt = thread.CreatedAt
	}
	if thread.UpdatedAt.IsZero() {
		thread.UpdatedAt = thread.CreatedAt
	}
	rawTx, err := t.rawDBTx()
	if err != nil {
		return err
	}
	if err := runtimecontrol.InsertSessionThreadTx(ctx, rawTx, runtimecontrol.SessionThreadRow{
		WorkspaceID:    string(t.workspaceID),
		ID:             thread.ID,
		SessionID:      thread.SessionID,
		ParentThreadID: thread.ParentThreadID,
		Role:           string(thread.Role),
		Visibility:     string(thread.Visibility),
		Status:         string(thread.Status),
		AgentJSON:      agentJSON,
		Title:          thread.Title,
		TaskName:       thread.TaskName,
		IsTrunk:        thread.IsTrunk,
		CreatedAt:      thread.CreatedAt,
		LastActiveAt:   thread.LastActiveAt,
		ClosedAt:       thread.ClosedAt,
		ArchivedAt:     thread.ArchivedAt,
		UpdatedAt:      thread.UpdatedAt,
	}); err != nil {
		return mapPostgreSQLSessionError(err)
	}
	result, err := t.tx.Exec(ctx,
		`UPDATE sessions
		    SET main_thread_id = $1
		  WHERE workspace_id = $2
		    AND id = $3
		    AND main_thread_id IS NULL`,
		thread.ID,
		string(t.workspaceID),
		thread.SessionID,
	)
	if err != nil {
		return mapPostgreSQLSessionError(err)
	}
	if affected, _ := result.RowsAffected(); affected == 0 {
		return &ConflictError{Message: "session primary thread already exists"}
	}
	payload := map[string]any{
		"type":              "session.thread_created",
		"session_thread_id": thread.ID,
		"task_name":         nil,
	}
	return t.appendPublicProcessedSessionEvent(ctx, thread.SessionID, thread.ID, "session.thread_created", payload, thread.CreatedAt)
}

func (t *postgresqlTransaction) GetSession(ctx context.Context, sessionID string) (*Session, error) {
	return t.loadSession(ctx, sessionID)
}

func (t *postgresqlTransaction) LockSession(ctx context.Context, sessionID string) (*Session, error) {
	sess, err := t.loadSessionForUpdate(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	return sess, nil
}

func (t *postgresqlTransaction) LockSessionForDelete(ctx context.Context, sessionID string) (*Session, error) {
	sess, err := t.loadSessionForUpdate(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if sess.LifecycleState == LifecycleStateArchiving {
		return nil, &ConflictError{Message: "session lifecycle transition is already in progress", InvalidRequest: true}
	}
	if sess.Status == StatusRunning || sess.Status == StatusRescheduling {
		return nil, &ConflictError{Message: sessionNotIdleForDelete, InvalidRequest: true}
	}
	return sess, nil
}

func (t *postgresqlTransaction) ListSessions(ctx context.Context, options ListOptions) ([]*Session, bool, error) {
	limit := normalizeLimit(options.Limit)
	if err := validateListOrder(options.Order); err != nil {
		return nil, false, err
	}
	options.Order = normalizeListOrder(options.Order)
	if options.Page != "" {
		payload, err := decodePageToken(t.store.pageTokenSecret, options.Page, sessionListAssociatedData(t.workspaceID, options))
		if err != nil {
			return nil, false, err
		}
		if payload.Kind != pageKindSessions || payload.SessionID == "" || payload.CreatedAt == "" {
			return nil, false, &ValidationError{Message: "invalid page token"}
		}
		createdAt, err := time.Parse(pageTokenTimeFormat, payload.CreatedAt)
		if err != nil {
			return nil, false, &ValidationError{Message: "invalid page token"}
		}
		options.cursorCreatedAt = createdAt
		options.cursorID = payload.SessionID
	}
	query, args := buildListSessionsQuery(t.workspaceID, options, limit+1)
	rows, err := t.tx.QueryRows(ctx, query, args...)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = rows.Close() }()
	results := []*Session{}
	for rows.Next() {
		sess, err := scanSessionRows(rows)
		if err != nil {
			return nil, false, err
		}
		results = append(results, sess)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	if err := rows.Close(); err != nil {
		return nil, false, err
	}
	hasMore := len(results) > limit
	if hasMore {
		results = results[:limit]
	}
	if err := t.attachComputers(ctx, results); err != nil {
		return nil, false, err
	}
	if err := t.attachDrives(ctx, results); err != nil {
		return nil, false, err
	}
	return results, hasMore, nil
}

func (t *postgresqlTransaction) RequireSessionUsableForMutation(ctx context.Context, sessionID string) error {
	usable, err := t.loadSessionUsabilityForUpdate(ctx, sessionID)
	if err != nil {
		return err
	}
	if err := rejectUnusableSession(usable); err != nil {
		return err
	}
	return t.rejectRunningSession(ctx, sessionID)
}

func (t *postgresqlTransaction) RequireSessionUsableForUpdate(ctx context.Context, sessionID string) error {
	usable, err := t.loadSessionUsabilityForUpdate(ctx, sessionID)
	if err != nil {
		return err
	}
	if err := rejectUnusableSession(usable); err != nil {
		return err
	}
	return t.rejectRunningSession(ctx, sessionID)
}

func (t *postgresqlTransaction) rawDBTx() (*dbconnect.Tx, error) {
	adapter, ok := t.tx.(postgresqlTxAdapter)
	if !ok || adapter.tx == nil {
		return nil, errors.New("session: PostgreSQL transaction is unavailable")
	}
	return adapter.tx, nil
}

func (t *postgresqlTransaction) requireIdleRuntimeStatusForResourceMutation(ctx context.Context, sessionID string) error {
	var status string
	err := t.tx.QueryRowScanner(ctx,
		`SELECT status
		   FROM session_runtime_status
		  WHERE workspace_id = $1
		    AND session_id = $2
		  FOR UPDATE`,
		string(t.workspaceID),
		sessionID,
	).Scan(&status)
	if dbconnect.IsNoRows(err) {
		return errors.New("session: session_runtime_status invariant missing")
	}
	if err != nil {
		return err
	}
	switch status {
	case "idle":
		return nil
	case "running":
		return &ConflictError{Message: "session must be idle for resource mutation", InvalidRequest: true}
	default:
		return errors.New("session: session_runtime_status holds a status that is neither idle nor running")
	}
}

func (t *postgresqlTransaction) UpdateSession(ctx context.Context, sessionID string, update UpdateSession) (*Session, error) {
	current, err := t.loadSessionForUpdate(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if err := rejectUnusableSession(sessionUsabilityFromSession(current)); err != nil {
		return nil, err
	}
	usable, err := t.loadSessionUsabilityForUpdate(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if err := rejectUnusableSession(usable); err != nil {
		return nil, err
	}
	if update.RuntimeAgentConfig != nil {
		if err := t.rejectRunningSession(ctx, sessionID); err != nil {
			return nil, err
		}
	}
	runtimeAgentConfig := cloneRuntimeAgentConfigPointer(current.RuntimeAgentConfig)
	runtimeConfigChanged := false
	if update.RuntimeAgentConfig != nil {
		nextRuntimeAgentConfig := normalizeRuntimeAgentConfig(*update.RuntimeAgentConfig)
		if runtimeAgentConfig == nil || !runtimeAgentConfigEqual(*runtimeAgentConfig, nextRuntimeAgentConfig) {
			runtimeAgentConfig = &nextRuntimeAgentConfig
			runtimeConfigChanged = true
		}
	}
	metadataPresent := update.MetadataPresent || update.MetadataPatch != nil
	nextMetadata := nonNilMetadata(current.Metadata)
	if metadataPresent && update.MetadataPatch == nil {
		nextMetadata = map[string]string{}
	}
	for key, value := range update.MetadataPatch {
		if value == nil {
			delete(nextMetadata, key)
			continue
		}
		nextMetadata[key] = *value
	}
	metadataJSON, err := json.Marshal(nextMetadata)
	if err != nil {
		return nil, err
	}
	titlePresent := update.TitlePresent || update.Title != nil
	title := current.Title
	if titlePresent {
		title = update.Title
	}
	var installedToolsJSON any
	if update.RuntimeAgentConfig != nil {
		encodedRuntimeAgentConfig, err := encodeRuntimeAgentConfig(runtimeAgentConfig)
		if err != nil {
			return nil, err
		}
		installedToolsJSON = encodedRuntimeAgentConfig
	}
	efforts, needsEfforts := current.Efforts, current.NeedsEfforts
	if update.Efforts != nil {
		efforts, needsEfforts = update.Efforts, update.NeedsEfforts
		runtimeConfigChanged = true
	}
	effortsJSON, err := encodeEfforts(efforts)
	if err != nil {
		return nil, err
	}
	updatedAt := update.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = storage.Now()
	}
	result, err := t.tx.Exec(ctx,
		`UPDATE sessions
		    SET title = $1,
		        metadata_json = $2,
		        installed_tools_json = COALESCE($3, installed_tools_json),
		        updated_at = $4,
		        model_efforts_json = $7,
		        needs_model_efforts = $8
		  WHERE workspace_id = $5 AND id = $6`,
		nullablePointerString(title),
		string(metadataJSON),
		installedToolsJSON,
		updatedAt,
		string(t.workspaceID),
		sessionID,
		effortsJSON,
		needsEfforts,
	)
	if err != nil {
		return nil, err
	}
	if affected, _ := result.RowsAffected(); affected == 0 {
		return nil, &NotFoundError{Message: "session not found"}
	}
	if runtimeConfigChanged {
		if err := t.advanceConfigGeneration(ctx, sessionID); err != nil {
			return nil, err
		}
	}
	if err := t.appendPublicProcessedSessionEvent(ctx, sessionID, "", "session.updated", map[string]string{
		"type": "session.updated",
	}, updatedAt); err != nil {
		return nil, err
	}
	return t.loadSession(ctx, sessionID)
}

func (t *postgresqlTransaction) rejectRunningSession(ctx context.Context, sessionID string) error {
	var status string
	if err := t.tx.QueryRowScanner(ctx,
		`SELECT status
		   FROM session_runtime_status
		  WHERE workspace_id = $1 AND session_id = $2
		  FOR UPDATE`,
		string(t.workspaceID),
		sessionID,
	).Scan(&status); dbconnect.IsNoRows(err) {
		return errors.New("session: session_runtime_status invariant missing")
	} else if err != nil {
		return err
	}
	if status == "running" {
		return &ConflictError{Message: "session must not be running", InvalidRequest: true}
	}
	return nil
}

func (t *postgresqlTransaction) notifyDelivery(ctx context.Context) error {
	rawTx, err := t.rawDBTx()
	if err != nil {
		return err
	}
	return dbnotify.NotifyDeliveryTx(ctx, rawTx)
}

func (t *postgresqlTransaction) InsertSessionProviderAuth(ctx context.Context, selector SessionProviderAuthAdmission) error {
	if selector.SessionID == "" {
		return &ValidationError{Message: "session_id is required"}
	}
	if selector.ProviderID == "" {
		return &ValidationError{Message: "providers provider_id is required"}
	}
	if selector.VaultID == "" {
		return &ValidationError{Message: "provider credential vault_id is required"}
	}
	if selector.CredentialID == "" {
		return &ValidationError{Message: "providers credential_id is required"}
	}
	if selector.AccessMode == "" {
		return &ValidationError{Message: "provider credential access_mode is required"}
	}
	updatedAt := selector.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = storage.Now()
	}
	_, err := t.tx.Exec(ctx,
		`INSERT INTO session_provider_auth (
			workspace_id, session_id, provider_id, vault_id, credential_id, access_mode, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $7)`,
		string(t.workspaceID),
		selector.SessionID,
		selector.ProviderID,
		selector.VaultID,
		selector.CredentialID,
		selector.AccessMode,
		updatedAt,
	)
	return err
}

func (t *postgresqlTransaction) ReplaceSessionProviderAuth(ctx context.Context, selector SessionProviderAuthAdmission) error {
	result, err := t.tx.Exec(ctx,
		`UPDATE session_provider_auth
		    SET vault_id = $4, credential_id = $5, access_mode = $6, updated_at = $7
		  WHERE workspace_id = $1 AND session_id = $2 AND provider_id = $3`,
		string(t.workspaceID), selector.SessionID, selector.ProviderID,
		selector.VaultID, selector.CredentialID, selector.AccessMode, selector.UpdatedAt,
	)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err == nil && affected != 1 {
		err = errors.New("session: the provider credential to replace is missing")
	}
	return err
}

func (t *postgresqlTransaction) ListSelectedCredentials(ctx context.Context, sessionID string) (map[string]SelectedCredential, error) {
	rows, err := t.tx.QueryRows(ctx,
		`SELECT spa.provider_id, spa.credential_id, COALESCE(c.auth_public_json::jsonb->>'endpoint_id', '')
		   FROM session_provider_auth spa
		   JOIN credentials c ON c.workspace_id = spa.workspace_id AND c.vault_id = spa.vault_id AND c.id = spa.credential_id
		  WHERE spa.workspace_id = $1 AND spa.session_id = $2`,
		string(t.workspaceID), sessionID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	selected := map[string]SelectedCredential{}
	for rows.Next() {
		var providerID string
		var credential SelectedCredential
		if err := rows.Scan(&providerID, &credential.ID, &credential.EndpointID); err != nil {
			return nil, err
		}
		selected[providerID] = credential
	}
	return selected, rows.Err()
}

func (t *postgresqlTransaction) HasUnfinishedWork(ctx context.Context, sessionID string) (bool, error) {
	tx, err := t.rawDBTx()
	if err != nil {
		return false, err
	}
	return runtimecontrol.SessionHasUnfinishedWorkTx(ctx, tx, string(t.workspaceID), sessionID)
}

func (t *postgresqlTransaction) ListSessionBoundCredentials(ctx context.Context, sessionID string) ([]string, error) {
	rows, err := t.tx.QueryRows(ctx,
		`SELECT c.id
		   FROM session_provider_auth spa
		   JOIN credentials c ON c.workspace_id = spa.workspace_id AND c.vault_id = spa.vault_id AND c.id = spa.credential_id
		  WHERE spa.workspace_id = $1
		    AND spa.session_id = $2
		    AND c.auth_public_json::jsonb ? 'endpoint_id'`,
		string(t.workspaceID),
		sessionID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var bound []string
	for rows.Next() {
		var credentialID string
		if err := rows.Scan(&credentialID); err != nil {
			return nil, err
		}
		bound = append(bound, credentialID)
	}
	return bound, rows.Err()
}

func (t *postgresqlTransaction) ListSessionProviderAuth(ctx context.Context, sessionID string) (ProviderSelectors, error) {
	rows, err := t.tx.QueryRows(ctx,
		`SELECT provider_id, credential_id
		   FROM session_provider_auth
		  WHERE workspace_id = $1
		    AND session_id = $2
		  ORDER BY provider_id ASC`,
		string(t.workspaceID),
		sessionID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	selectors := ProviderSelectors{}
	for rows.Next() {
		var providerID string
		var credentialID string
		if err := rows.Scan(&providerID, &credentialID); err != nil {
			return nil, err
		}
		selectors[providerID] = ProviderCredentialSelector{CredentialID: credentialID}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return selectors, nil
}

func (t *postgresqlTransaction) GetProviderCredentialForAdmission(ctx context.Context, credentialID string, boundVaultIDs []string) (*ProviderCredentialForAdmission, error) {
	boundVaultIDsJSON, err := json.Marshal(boundVaultIDs)
	if err != nil {
		return nil, err
	}
	rows, err := t.tx.QueryRows(ctx,
		`WITH bound_vaults AS (
			SELECT jsonb_array_elements_text($3::jsonb) AS vault_id
		)
		SELECT c.id, c.vault_id, c.auth_type, COALESCE(c.provider_id, ''), COALESCE(c.access_mode, ''), COALESCE(c.auth_public_json::jsonb->>'endpoint_id', ''), c.archived_at, c.revoked_at
		  FROM credentials c
		  JOIN bound_vaults bv ON bv.vault_id = c.vault_id
		 WHERE c.workspace_id = $1 AND c.id = $2
		 ORDER BY c.vault_id ASC
		 FOR UPDATE`,
		string(t.workspaceID),
		credentialID,
		string(boundVaultIDsJSON),
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var matches []ProviderCredentialForAdmission
	for rows.Next() {
		var credential ProviderCredentialForAdmission
		var archivedAt sql.NullTime
		var revokedAt sql.NullTime
		if scanErr := rows.Scan(&credential.ID, &credential.VaultID, &credential.AuthType, &credential.ProviderID, &credential.AccessMode, &credential.EndpointID, &archivedAt, &revokedAt); scanErr != nil {
			return nil, scanErr
		}
		credential.Archived = archivedAt.Valid
		credential.Revoked = revokedAt.Valid
		matches = append(matches, credential)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(matches) == 0 {
		var workspaceMatches int
		if countErr := t.tx.QueryRowScanner(ctx,
			`SELECT count(*) FROM credentials WHERE workspace_id = $1 AND id = $2`,
			string(t.workspaceID),
			credentialID,
		).Scan(&workspaceMatches); countErr != nil {
			return nil, countErr
		}
		if workspaceMatches > 0 {
			return nil, &PermissionError{Message: "provider credential is inaccessible"}
		}
		return nil, &NotFoundError{Message: "provider credential not found"}
	}
	if len(matches) > 1 {
		return nil, &PermissionError{Message: "provider credential is inaccessible"}
	}
	return &matches[0], nil
}

const (
	sessionNotIdleForArchive = "session must be idle or terminated to be archived"
	sessionNotIdleForDelete  = "session must be idle or terminated to be deleted"
)

func (t *postgresqlTransaction) ArchiveSession(ctx context.Context, sessionID string, archivedAt time.Time) (*Session, error) {
	if archivedAt.IsZero() {
		archivedAt = storage.Now()
	}
	current, err := t.loadSessionForUpdate(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if current.LifecycleState == LifecycleStateDeleted {
		return nil, &ConflictError{Message: "session lifecycle transition is already in progress", InvalidRequest: true}
	}
	if current.LifecycleState == LifecycleStateArchived {
		return current, nil
	}
	if err := t.requireIdleRuntimeStatusForResourceMutation(ctx, sessionID); err != nil {
		var running *ConflictError
		if errors.As(err, &running) {
			return nil, &ConflictError{Message: sessionNotIdleForArchive, InvalidRequest: true}
		}
		return nil, err
	}
	if current.Status != StatusIdle && current.Status != StatusTerminated {
		return nil, &ConflictError{Message: sessionNotIdleForArchive, InvalidRequest: true}
	}
	rawTx, err := t.rawDBTx()
	if err != nil {
		return nil, err
	}
	if err := runtimecontrol.VoidSessionInputsTx(ctx, rawTx, string(t.workspaceID), sessionID, archivedAt); err != nil {
		return nil, err
	}
	if current.LifecycleState == LifecycleStateActive {
		result, err := t.tx.Exec(ctx,
			`UPDATE sessions
			    SET lifecycle_state = 'archiving',
			        updated_at = $1
			  WHERE workspace_id = $2 AND id = $3
			    AND lifecycle_state = 'active'`,
			archivedAt,
			string(t.workspaceID),
			sessionID,
		)
		if err != nil {
			return nil, err
		}
		if affected, _ := result.RowsAffected(); affected == 0 {
			return nil, &NotFoundError{Message: "session not found"}
		}
	}
	result, err := t.tx.Exec(ctx,
		`UPDATE sessions
		    SET archived_at = COALESCE(archived_at, $1),
		        lifecycle_state = 'archived',
		        updated_at = $1
		  WHERE workspace_id = $2 AND id = $3
		    AND lifecycle_state IN ('archiving', 'archived')`,
		archivedAt,
		string(t.workspaceID),
		sessionID,
	)
	if err != nil {
		return nil, err
	}
	if affected, _ := result.RowsAffected(); affected == 0 {
		return nil, &NotFoundError{Message: "session not found"}
	}
	if err := runtimecontrol.MakeSessionCleanupDueTx(ctx, rawTx, string(t.workspaceID), sessionID, archivedAt); err != nil {
		return nil, err
	}
	if err := runtimecontrol.CloseOutArchivedApprovalsTx(ctx, rawTx, string(t.workspaceID), sessionID, archivedAt); err != nil {
		return nil, err
	}
	return t.loadSession(ctx, sessionID)
}

func (t *postgresqlTransaction) DeleteSession(ctx context.Context, sessionID string) error {
	current, err := t.loadSessionForUpdate(ctx, sessionID)
	if err != nil {
		return err
	}
	if current.LifecycleState == LifecycleStateArchiving {
		return &ConflictError{Message: "session lifecycle transition is already in progress", InvalidRequest: true}
	}
	if current.LifecycleState == LifecycleStateDeleted {
		return nil
	}
	if current.Status == StatusRunning || current.Status == StatusRescheduling {
		return &ConflictError{Message: sessionNotIdleForDelete, InvalidRequest: true}
	}
	deleteCleanupID := id.New("delcln_")
	timestamp := storage.Now()
	rawTx, err := t.rawDBTx()
	if err != nil {
		return err
	}
	if err := runtimecontrol.VoidSessionInputsTx(ctx, rawTx, string(t.workspaceID), sessionID, timestamp); err != nil {
		return err
	}
	if err := t.appendSessionDeletedEvent(ctx, sessionID, timestamp); err != nil {
		return err
	}
	result, err := t.tx.Exec(ctx,
		`UPDATE sessions
		    SET lifecycle_state = 'deleted', delete_cleanup_id = $4, updated_at = $1
		  WHERE workspace_id = $2 AND id = $3`,
		timestamp,
		string(t.workspaceID),
		sessionID,
		deleteCleanupID,
	)
	if err != nil {
		return err
	}
	if affected, _ := result.RowsAffected(); affected == 0 {
		return &NotFoundError{Message: "session not found"}
	}
	return t.notifyDelivery(ctx)
}

func (t *postgresqlTransaction) appendSessionDeletedEvent(ctx context.Context, sessionID string, timestamp time.Time) error {
	return t.appendPublicProcessedSessionEvent(ctx, sessionID, "", "session.deleted", map[string]string{
		"type": "session.deleted",
	}, timestamp)
}

func (t *postgresqlTransaction) appendPublicProcessedSessionEvent(ctx context.Context, sessionID string, sessionThreadID string, eventType string, payloadValue any, timestamp time.Time) error {
	sequence, err := t.nextSessionEventSequence(ctx, sessionID, sessionThreadID)
	if err != nil {
		return err
	}
	eventID := id.New("sevt_")
	payload, err := json.Marshal(payloadValue)
	if err != nil {
		return err
	}
	sessionVisible := controlPlaneEventSessionVisible(eventType, sessionThreadID)
	eventTimestamp := timestamp
	rawTx, err := t.rawDBTx()
	if err != nil {
		return err
	}
	_, err = sessioneventwrite.InsertInitialTx(ctx, rawTx, sessioneventwrite.InitialEvent{
		WorkspaceID: string(t.workspaceID), SessionID: sessionID, SessionThreadID: sessionThreadID,
		EventID: eventID, Sequence: sequence, Type: eventType,
		PayloadJSON: string(payload), Visibility: "public", SessionVisible: sessionVisible,
		CreatedAt: eventTimestamp, ProcessedAt: &eventTimestamp,
	})
	return err
}

func (t *postgresqlTransaction) nextSessionEventSequence(ctx context.Context, sessionID string, sessionThreadID string) (int64, error) {
	var sequence int64
	err := t.tx.QueryRowScanner(ctx,
		`SELECT COALESCE(MAX(sequence), 0) + 1
		   FROM session_events
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND session_thread_id IS NOT DISTINCT FROM $3`,
		string(t.workspaceID),
		sessionID,
		nullableEmptyString(sessionThreadID),
	).Scan(&sequence)
	return sequence, err
}

func controlPlaneEventSessionVisible(eventType string, sessionThreadID string) bool {
	if sessionThreadID == "" {
		return true
	}
	switch eventType {
	case "session.thread_created",
		"session.thread_status_running",
		"session.thread_status_idle",
		"session.thread_status_rescheduled",
		"session.thread_status_terminated",
		"agent.thread_message_sent",
		"agent.thread_message_received":
		return true
	default:
		return false
	}
}

func (t *postgresqlTransaction) ListThreads(ctx context.Context, sessionID string, options ThreadListOptions) ([]*Thread, bool, error) {
	limit := normalizeLimit(options.Limit)
	if options.Page != "" {
		payload, err := decodePageToken(t.store.pageTokenSecret, options.Page, threadListAssociatedData(t.workspaceID, sessionID))
		if err != nil {
			return nil, false, err
		}
		if payload.Kind != pageKindThreads || payload.ThreadID == "" {
			return nil, false, &ValidationError{Message: "invalid page token"}
		}
		sequence, err := t.loadThreadCursorSequence(ctx, sessionID, payload.ThreadID)
		if err != nil {
			return nil, false, err
		}
		options.cursorSequence = sequence
		options.cursorID = payload.ThreadID
	}
	rows, err := t.tx.QueryRows(ctx,
		threadSelectSQL+`
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND visibility = 'public'
		    AND role <> 'approval_reviewer'
		    AND ($3::bigint = 0 OR (storage_sequence, id) > ($3::bigint, $4))
		  ORDER BY storage_sequence ASC, id ASC
		  LIMIT $5`,
		string(t.workspaceID), sessionID, options.cursorSequence, options.cursorID, limit+1,
	)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = rows.Close() }()
	threads, err := scanThreadRows(rows, t.workspaceID)
	if err != nil {
		return nil, false, err
	}
	hasMore := len(threads) > limit
	if hasMore {
		threads = threads[:limit]
	}
	return threads, hasMore, nil
}

func (t *postgresqlTransaction) GetThread(ctx context.Context, sessionID string, threadID string) (*Thread, error) {
	row := t.tx.QueryRowScanner(ctx,
		threadSelectSQL+`
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND id = $3
		    AND visibility = 'public'
		    AND role <> 'approval_reviewer'`,
		string(t.workspaceID), sessionID, threadID,
	)
	return scanThreadRow(row, t.workspaceID)
}

func (t *postgresqlTransaction) loadThreadTokens(ctx context.Context, sessionID string, thread *Thread) error {
	var err error
	if thread.Usage, err = t.loadThreadUsage(ctx, sessionID, thread.ID); err != nil {
		return err
	}
	rawTx, err := t.rawDBTx()
	if err != nil {
		return err
	}
	thread.ContextTokens, err = runtimecontrol.CurrentContextTokensTx(ctx, rawTx, string(t.workspaceID), sessionID, thread.ID)
	return err
}

func (t *postgresqlTransaction) loadThreadUsage(ctx context.Context, sessionID string, threadID string) (Usage, error) {
	var (
		requestCount int64
		usage        Usage
		cacheWrite   int64
	)
	err := t.tx.QueryRowScanner(ctx,
		`SELECT COUNT(*),
		        COALESCE(SUM(r.input_total_tokens), 0),
		        COALESCE(SUM(r.output_total_tokens), 0),
		        COALESCE(SUM(r.input_cache_read_tokens), 0),
		        COALESCE(SUM(r.input_cache_write_tokens), 0)
		   FROM session_model_requests r
		  WHERE r.workspace_id = $1
		    AND r.session_id = $2
		    AND r.session_thread_id = $3
		    AND r.state <> 'open'`,
		string(t.workspaceID), sessionID, threadID,
	).Scan(
		&requestCount,
		&usage.InputTokens,
		&usage.OutputTokens,
		&usage.CacheReadInputTokens,
		&cacheWrite,
	)
	if err != nil {
		return Usage{}, err
	}
	if requestCount > 0 {
		usage.CacheCreation.Ephemeral1hInputTokens = &cacheWrite
		ephemeral5m := int64(0)
		usage.CacheCreation.Ephemeral5mInputTokens = &ephemeral5m
	}
	return usage, nil
}

func (t *postgresqlTransaction) ArchiveThread(ctx context.Context, sessionID string, threadID string, archivedAt time.Time) (*Thread, error) {
	if archivedAt.IsZero() {
		archivedAt = storage.Now()
	}
	rawTx, err := t.rawDBTx()
	if err != nil {
		return nil, err
	}
	if err := storage.AcquireSessionRuntimeMutationLock(ctx, rawTx, string(t.workspaceID), sessionID); err != nil {
		return nil, err
	}
	var mainThreadID, runtimeStatus string
	if err := t.tx.QueryRowScanner(ctx,
		`SELECT main_thread_id FROM sessions WHERE workspace_id = $1 AND id = $2 FOR UPDATE`,
		string(t.workspaceID), sessionID,
	).Scan(&mainThreadID); errors.Is(err, sql.ErrNoRows) {
		return nil, &NotFoundError{Message: "session not found"}
	} else if err != nil {
		return nil, err
	}
	if err := t.tx.QueryRowScanner(ctx,
		`SELECT status FROM session_runtime_status WHERE workspace_id = $1 AND session_id = $2 FOR UPDATE`,
		string(t.workspaceID), sessionID,
	).Scan(&runtimeStatus); errors.Is(err, sql.ErrNoRows) {
		return nil, errors.New("session: the Session has no runtime status row")
	} else if err != nil {
		return nil, err
	}
	thread, err := t.lockPublicThreadForArchive(ctx, sessionID, threadID)
	if err != nil {
		return nil, err
	}
	if thread.ArchivedAt != nil {
		return thread, nil
	}
	if threadID == mainThreadID && runtimeStatus != "idle" {
		return nil, &ConflictError{Message: "the primary session thread can be archived only while the session is idle", InvalidRequest: true}
	}
	if thread.Status == ThreadStatusRunning || thread.Status == ThreadStatusRescheduling {
		return nil, &ConflictError{Message: "session thread must be idle to be archived", InvalidRequest: true}
	}
	if err := runtimecontrol.CloseOutArchivedThreadApprovalsTx(ctx, rawTx, string(t.workspaceID), sessionID, threadID, archivedAt); err != nil {
		return nil, err
	}
	if err := runtimecontrol.VoidThreadInputsTx(ctx, rawTx, string(t.workspaceID), sessionID, threadID, archivedAt); err != nil {
		return nil, err
	}
	if _, err := runtimecontrol.ArchiveThreadTx(ctx, rawTx, string(t.workspaceID), sessionID, threadID, archivedAt); err != nil {
		return nil, err
	}
	return t.GetThread(ctx, sessionID, threadID)
}

func (t *postgresqlTransaction) lockPublicThreadForArchive(ctx context.Context, sessionID string, threadID string) (*Thread, error) {
	row := t.tx.QueryRowScanner(ctx,
		threadSelectSQL+`
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND id = $3
		    AND visibility = 'public'
		    AND role <> 'approval_reviewer'
		  FOR UPDATE`,
		string(t.workspaceID), sessionID, threadID,
	)
	return scanThreadRow(row, t.workspaceID)
}

func (t *postgresqlTransaction) loadThreadCursorSequence(ctx context.Context, sessionID string, threadID string) (int64, error) {
	row := t.tx.QueryRowScanner(ctx,
		`SELECT storage_sequence
		   FROM session_threads
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND id = $3
		    AND visibility = 'public'
		    AND role <> 'approval_reviewer'`,
		string(t.workspaceID), sessionID, threadID,
	)
	var sequence int64
	if err := row.Scan(&sequence); dbconnect.IsNoRows(err) {
		return 0, &ValidationError{Message: "invalid page token"}
	} else if err != nil {
		return 0, err
	}
	if sequence <= 0 {
		return 0, &ValidationError{Message: "invalid page token"}
	}
	return sequence, nil
}

func (t *postgresqlTransaction) loadSession(ctx context.Context, sessionID string) (*Session, error) {
	row := t.tx.QueryRowScanner(ctx,
		sessionSelectSQL("s")+` WHERE s.workspace_id = $1 AND s.id = $2 AND `+publicSessionVisiblePredicate("s"),
		string(t.workspaceID), sessionID,
	)
	sess, err := scanSessionRow(row)
	if err != nil {
		return nil, err
	}
	if err := t.attachComputers(ctx, []*Session{sess}); err != nil {
		return nil, err
	}
	if err := t.attachDrives(ctx, []*Session{sess}); err != nil {
		return nil, err
	}
	return sess, nil
}

func (t *postgresqlTransaction) loadSessionForUpdate(ctx context.Context, sessionID string) (*Session, error) {
	row := t.tx.QueryRowScanner(ctx,
		sessionSelectSQL("s")+` WHERE s.workspace_id = $1 AND s.id = $2 FOR UPDATE OF s`,
		string(t.workspaceID), sessionID,
	)
	return scanSessionRow(row)
}

type sessionUsability struct {
	archivedAt     sql.NullTime
	rawStatus      Status
	status         Status
	lifecycleState LifecycleState
}

func (t *postgresqlTransaction) loadSessionUsabilityForUpdate(ctx context.Context, sessionID string) (sessionUsability, error) {
	row := t.tx.QueryRowScanner(ctx,
		`SELECT s.archived_at,
		        s.status AS raw_status,
		        CASE
		          WHEN s.status IN ('terminated', 'rescheduling') THEN s.status
		          ELSE COALESCE(srs.status, s.status)
		        END AS status,
		        s.lifecycle_state
		   FROM sessions s
		   LEFT JOIN session_runtime_status srs
		     ON srs.workspace_id = s.workspace_id AND srs.session_id = s.id
		  WHERE s.workspace_id = $1 AND s.id = $2
		  FOR UPDATE OF s`,
		string(t.workspaceID), sessionID,
	)
	var archivedAt sql.NullTime
	var rawStatusValue string
	var statusValue string
	var lifecycleStateValue string
	if err := row.Scan(&archivedAt, &rawStatusValue, &statusValue, &lifecycleStateValue); dbconnect.IsNoRows(err) {
		return sessionUsability{}, &NotFoundError{Message: "session not found"}
	} else if err != nil {
		return sessionUsability{}, err
	}
	rawStatus := Status(rawStatusValue)
	if err := validateStatus(rawStatus); err != nil {
		return sessionUsability{}, err
	}
	status := Status(statusValue)
	if err := validateStatus(status); err != nil {
		return sessionUsability{}, err
	}
	lifecycleState := LifecycleState(lifecycleStateValue)
	if err := validateLifecycleState(lifecycleState); err != nil {
		return sessionUsability{}, err
	}
	return sessionUsability{
		archivedAt:     archivedAt,
		rawStatus:      rawStatus,
		status:         status,
		lifecycleState: lifecycleState,
	}, nil
}

func sessionUsabilityFromSession(sess *Session) sessionUsability {
	return sessionUsability{
		archivedAt:     sql.NullTime{Valid: sess.ArchivedAt != nil},
		status:         sess.Status,
		lifecycleState: sess.LifecycleState,
	}
}

func rejectUnusableSession(usable sessionUsability) error {
	status := usable.status
	if usable.rawStatus != "" && usable.rawStatus != StatusIdle {
		status = usable.rawStatus
	}
	if usable.archivedAt.Valid || usable.lifecycleState == LifecycleStateArchived {
		return &ConflictError{Message: "session is archived", InvalidRequest: true}
	}
	if usable.lifecycleState != LifecycleStateActive {
		return &ConflictError{Message: "session lifecycle transition is in progress", InvalidRequest: true}
	}
	if status == StatusTerminated {
		return &ConflictError{Message: "session is terminated", InvalidRequest: true}
	}
	if status != StatusIdle {
		return &ConflictError{Message: "session must be idle for mutation", InvalidRequest: true}
	}
	return nil
}

func sessionSelectSQL(alias string) string {
	return fmt.Sprintf(`SELECT
	%[1]s.workspace_id, %[1]s.id, %[1]s.type, %[1]s.title, %[1]s.metadata_json,
	CASE
		WHEN %[1]s.status IN ('terminated', 'rescheduling') THEN %[1]s.status
		ELSE COALESCE(srs.status, %[1]s.status)
	END AS status,
	%[1]s.lifecycle_state, %[1]s.archived_at,
	%[1]s.config_generation, %[1]s.installed_tools_json,
	%[1]s.agent_id, %[1]s.agent_version_id, %[1]s.agent_version, %[1]s.vault_ids_json, %[1]s.reviewer_instructions, %[1]s.usage_json,
	%[1]s.model_efforts_json, %[1]s.needs_model_efforts,
	srs.running_since, COALESCE(srs.active_seconds_total, 0), main_thread.closed_at,
	%[1]s.created_at, %[1]s.updated_at
	FROM sessions %[1]s
	LEFT JOIN session_runtime_status srs
	  ON srs.workspace_id = %[1]s.workspace_id AND srs.session_id = %[1]s.id
	LEFT JOIN session_threads main_thread
	  ON main_thread.workspace_id = %[1]s.workspace_id AND main_thread.session_id = %[1]s.id AND main_thread.role = 'main'`, alias)
}

const threadSelectSQL = `SELECT
	workspace_id, session_id, id, parent_thread_id, role, visibility, status,
	agent_json, title, task_name, is_trunk, storage_sequence,
	created_at, last_active_at, closed_at, archived_at, updated_at
	FROM session_threads`

func publicSessionVisiblePredicate(alias string) string {
	return fmt.Sprintf("%s.lifecycle_state <> 'deleted'", alias)
}

func buildListSessionsQuery(ws workspace.ID, options ListOptions, limit int) (string, []any) {
	clauses := []string{"s.workspace_id = $1"}
	args := []any{string(ws)}
	add := func(clause string, values ...any) {
		args = append(args, values...)
		clauses = append(clauses, clause)
	}
	if !options.IncludeArchived {
		clauses = append(clauses, "s.archived_at IS NULL")
	}
	clauses = append(clauses, publicSessionVisiblePredicate("s"))
	if options.AgentID != "" {
		add(fmt.Sprintf("s.agent_id = $%d", len(args)+1), options.AgentID)
	}
	if options.AgentVersion > 0 {
		add(fmt.Sprintf("s.agent_version = $%d", len(args)+1), options.AgentVersion)
	}
	if len(options.Statuses) > 0 {
		placeholders := make([]string, 0, len(options.Statuses))
		for _, statusValue := range options.Statuses {
			args = append(args, string(statusValue))
			placeholders = append(placeholders, fmt.Sprintf("$%d", len(args)))
		}
		clauses = append(clauses, fmt.Sprintf(`CASE
			WHEN s.status IN ('terminated', 'rescheduling') THEN s.status
			ELSE COALESCE(srs.status, s.status)
		END IN (%s)`, strings.Join(placeholders, ", ")))
	}
	if options.CreatedAtGT != nil {
		add(fmt.Sprintf("s.created_at > $%d", len(args)+1), *options.CreatedAtGT)
	}
	if options.CreatedAtGTE != nil {
		add(fmt.Sprintf("s.created_at >= $%d", len(args)+1), *options.CreatedAtGTE)
	}
	if options.CreatedAtLT != nil {
		add(fmt.Sprintf("s.created_at < $%d", len(args)+1), *options.CreatedAtLT)
	}
	if options.CreatedAtLTE != nil {
		add(fmt.Sprintf("s.created_at <= $%d", len(args)+1), *options.CreatedAtLTE)
	}
	orderOperator := ">"
	orderDirection := "ASC"
	if normalizeListOrder(options.Order) == ListOrderDescending {
		orderOperator = "<"
		orderDirection = "DESC"
	}
	if options.cursorID != "" {
		add(fmt.Sprintf("(s.created_at, s.id) %s ($%d, $%d)", orderOperator, len(args)+1, len(args)+2), options.cursorCreatedAt, options.cursorID)
	}
	args = append(args, limit)
	return sessionSelectSQL("s") + " WHERE " + strings.Join(clauses, " AND ") +
		fmt.Sprintf(" ORDER BY s.created_at %s, s.id %s LIMIT $%d", orderDirection, orderDirection, len(args)), args
}

func scanSessionRow(row RowScanner) (*Session, error) {
	return scanSession(row)
}

func scanSessionRows(rows QueryRows) (*Session, error) {
	return scanSession(rows)
}

func scanSession(scanner interface{ Scan(dest ...any) error }) (*Session, error) {
	var (
		workspaceIDValue  string
		sessionID         string
		typeValue         string
		title             nullableString
		metadataJSON      string
		status            string
		lifecycleState    string
		archivedAt        sql.NullTime
		configGeneration  int64
		runtimeConfigJSON string
		agentID           string
		agentVersionID    string
		agentVersion      int
		vaultIDsJSON      string
		reviewerText      nullableString
		usageJSON         string
		effortsJSON       nullableString
		needsEfforts      bool
		runningSince      sql.NullTime
		activeSeconds     float64
		terminatedAt      sql.NullTime
		createdAt         time.Time
		updatedAt         time.Time
	)
	err := scanner.Scan(
		&workspaceIDValue, &sessionID, &typeValue, &title, &metadataJSON, &status, &lifecycleState, &archivedAt,
		&configGeneration, &runtimeConfigJSON,
		&agentID, &agentVersionID, &agentVersion, &vaultIDsJSON, &reviewerText, &usageJSON, &effortsJSON, &needsEfforts,
		&runningSince, &activeSeconds, &terminatedAt, &createdAt, &updatedAt,
	)
	if dbconnect.IsNoRows(err) {
		return nil, &NotFoundError{Message: "session not found"}
	}
	if err != nil {
		return nil, err
	}
	metadata := map[string]string{}
	if metadataJSON != "" {
		if err := json.Unmarshal([]byte(metadataJSON), &metadata); err != nil {
			return nil, err
		}
	}
	vaultIDs := []string{}
	if vaultIDsJSON != "" {
		if err := json.Unmarshal([]byte(vaultIDsJSON), &vaultIDs); err != nil {
			return nil, err
		}
	}
	usage, err := parseUsageJSON(usageJSON)
	if err != nil {
		return nil, err
	}
	runtimeAgentConfig, err := decodeRuntimeAgentConfig(runtimeConfigJSON)
	if err != nil {
		return nil, err
	}
	efforts, err := agent.DecodeSessionEfforts(effortsJSON.String)
	if err != nil {
		return nil, err
	}
	created := createdAt.UTC()
	updated := updatedAt.UTC()
	var archived *time.Time
	if archivedAt.Valid {
		parsed := archivedAt.Time.UTC()
		archived = &parsed
	}
	var runningSincePtr *time.Time
	if runningSince.Valid {
		parsed := runningSince.Time.UTC()
		runningSincePtr = &parsed
	}
	var terminatedAtPtr *time.Time
	if terminatedAt.Valid {
		parsed := terminatedAt.Time.UTC()
		terminatedAtPtr = &parsed
	}
	var titlePtr *string
	if title.Valid {
		titlePtr = &title.String
	}
	var reviewerInstructions *string
	if reviewerText.Valid {
		reviewerInstructions = &reviewerText.String
	}
	statusValue := Status(status)
	if err := validateStatus(statusValue); err != nil {
		return nil, err
	}
	lifecycleStateValue := LifecycleState(lifecycleState)
	if lifecycleStateValue == "" {
		lifecycleStateValue = LifecycleStateActive
	}
	if err := validateLifecycleState(lifecycleStateValue); err != nil {
		return nil, err
	}
	return &Session{
		ID:                   sessionID,
		Type:                 typeValue,
		WorkspaceID:          workspace.ID(workspaceIDValue),
		Title:                titlePtr,
		Metadata:             metadata,
		Status:               statusValue,
		LifecycleState:       lifecycleStateValue,
		ConfigGeneration:     configGeneration,
		RuntimeAgentConfig:   runtimeAgentConfig,
		ArchivedAt:           archived,
		AgentID:              agentID,
		AgentVersionID:       agentVersionID,
		AgentVersion:         agentVersion,
		VaultIDs:             vaultIDs,
		ReviewerInstructions: reviewerInstructions,
		Efforts:              efforts,
		NeedsEfforts:         needsEfforts,
		Usage:                usage,
		RunningSince:         runningSincePtr,
		ActiveSecondsTotal:   activeSeconds,
		TerminatedAt:         terminatedAtPtr,
		CreatedAt:            created,
		UpdatedAt:            updated,
	}, nil
}

func scanThreadRows(rows QueryRows, ws workspace.ID) ([]*Thread, error) {
	threads := []*Thread{}
	for rows.Next() {
		thread, err := scanThread(rows, ws)
		if err != nil {
			return nil, err
		}
		threads = append(threads, thread)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return threads, nil
}

func scanThreadRow(row RowScanner, ws workspace.ID) (*Thread, error) {
	return scanThread(row, ws)
}

func scanThread(scanner interface{ Scan(dest ...any) error }, ws workspace.ID) (*Thread, error) {
	var (
		workspaceIDValue string
		sessionID        string
		threadID         string
		parentThreadID   nullableString
		role             string
		visibility       string
		status           string
		agentJSON        nullableString
		title            nullableString
		taskName         nullableString
		isTrunk          bool
		sequence         int64
		createdAt        time.Time
		lastActiveAt     sql.NullTime
		closedAt         sql.NullTime
		archivedAt       sql.NullTime
		updatedAt        time.Time
	)
	err := scanner.Scan(
		&workspaceIDValue, &sessionID, &threadID, &parentThreadID, &role, &visibility, &status,
		&agentJSON, &title, &taskName, &isTrunk, &sequence,
		&createdAt, &lastActiveAt, &closedAt, &archivedAt, &updatedAt,
	)
	if dbconnect.IsNoRows(err) {
		return nil, &NotFoundError{Message: "session thread not found"}
	}
	if err != nil {
		return nil, err
	}
	if workspace.ID(workspaceIDValue) != ws {
		return nil, &ValidationError{Message: "workspace_id mismatch"}
	}
	created := createdAt.UTC()
	lastActive := created
	if lastActiveAt.Valid {
		lastActive = lastActiveAt.Time.UTC()
	}
	updated := updatedAt.UTC()
	var closed *time.Time
	if closedAt.Valid {
		parsed := closedAt.Time.UTC()
		closed = &parsed
	}
	var archived *time.Time
	if archivedAt.Valid {
		parsed := archivedAt.Time.UTC()
		archived = &parsed
	}
	var parent *string
	if parentThreadID.Valid {
		parent = &parentThreadID.String
	}
	var titlePtr *string
	if title.Valid {
		titlePtr = &title.String
	}
	var taskNamePtr *string
	if taskName.Valid {
		taskNamePtr = &taskName.String
	}
	roleValue := ThreadRole(role)
	if err := validateThreadRole(roleValue); err != nil {
		return nil, err
	}
	visibilityValue := ThreadVisibility(visibility)
	if err := validateThreadVisibility(visibilityValue); err != nil {
		return nil, err
	}
	statusValue := ThreadStatus(status)
	if err := validateThreadStatus(statusValue); err != nil {
		return nil, err
	}
	var agent *threadagent.Stored
	if agentJSON.Valid {
		parsed, err := threadagent.Parse(agentJSON.String)
		if err != nil {
			return nil, err
		}
		agent = &parsed
	}
	return &Thread{
		ID:              threadID,
		WorkspaceID:     workspace.ID(workspaceIDValue),
		SessionID:       sessionID,
		ParentThreadID:  parent,
		Role:            roleValue,
		Visibility:      visibilityValue,
		Status:          statusValue,
		Agent:           agent,
		Title:           titlePtr,
		TaskName:        taskNamePtr,
		IsTrunk:         isTrunk,
		StorageSequence: sequence,
		CreatedAt:       created,
		LastActiveAt:    lastActive,
		ClosedAt:        closed,
		ArchivedAt:      archived,
		UpdatedAt:       updated,
	}, nil
}

type nullableString struct {
	String string
	Valid  bool
}

func (n *nullableString) Scan(value any) error {
	if value == nil {
		n.String = ""
		n.Valid = false
		return nil
	}
	switch typed := value.(type) {
	case string:
		n.String = typed
	case []byte:
		n.String = string(typed)
	default:
		return fmt.Errorf("session: unsupported nullable string type %T", value)
	}
	n.Valid = true
	return nil
}

func nullablePointerString(value *string) any {
	if value == nil {
		return nil
	}
	return *value
}

func encodeRuntimeAgentConfig(config *RuntimeAgentConfig) (string, error) {
	if config == nil {
		return "[]", nil
	}
	encoded, err := json.Marshal(normalizeRuntimeAgentConfig(*config))
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func decodeRuntimeAgentConfig(raw string) (*RuntimeAgentConfig, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "[]" {
		return nil, nil
	}
	if !strings.HasPrefix(trimmed, "{") {
		return nil, nil
	}
	var config RuntimeAgentConfig
	if err := json.Unmarshal([]byte(trimmed), &config); err != nil {
		return nil, err
	}
	normalized := normalizeRuntimeAgentConfig(config)
	return &normalized, nil
}

func encodeEfforts(efforts *agent.SessionEfforts) (any, error) {
	if efforts == nil {
		return nil, nil
	}
	encoded, err := json.Marshal(efforts)
	return string(encoded), err
}

func nullableEmptyString(value string) any {
	if value == "" {
		return nil
	}
	return value
}

func nonNilMetadata(metadata map[string]string) map[string]string {
	out := map[string]string{}
	for key, value := range metadata {
		out[key] = value
	}
	return out
}

func nonNilStringSlice(values []string) []string {
	if values == nil {
		return []string{}
	}
	return append([]string(nil), values...)
}

func normalizeLimit(limit int) int {
	if limit <= 0 {
		return 20
	}
	if limit > 100 {
		return 100
	}
	return limit
}

func mapPostgreSQLSessionError(err error) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return &ConflictError{Message: "session unique constraint violated"}
	}
	return err
}

func (s *PostgreSQLSessionStore) LookupSession(ctx context.Context, ws workspace.ID, sessionID string) (string, error) {
	var resolved string
	err := s.client.WithWorkspaceReadOnlyTx(ctx, string(ws), "session.lookup", func(tx *dbconnect.Tx) error {
		err := tx.QueryRow(ctx,
			`SELECT id
			   FROM sessions
			  WHERE workspace_id = $1
			    AND id = $2
			    AND lifecycle_state <> 'deleted'`,
			string(ws), sessionID,
		).Scan(&resolved)
		if dbconnect.IsNoRows(err) {
			return &NotFoundError{Message: "session not found"}
		}
		return err
	})
	return resolved, err
}

func (s *PostgreSQLSessionStore) LookupThread(ctx context.Context, ws workspace.ID, sessionID, threadID string) (string, error) {
	var resolved string
	err := s.client.WithWorkspaceReadOnlyTx(ctx, string(ws), "session.lookup_thread", func(tx *dbconnect.Tx) error {
		err := tx.QueryRow(ctx,
			`SELECT t.id
			   FROM session_threads t
			   JOIN sessions s
			     ON s.workspace_id = t.workspace_id AND s.id = t.session_id
			  WHERE t.workspace_id = $1
			    AND t.session_id = $2
			    AND t.id = $3
			    AND s.lifecycle_state <> 'deleted'
			    AND t.visibility = 'public'
			    AND t.role <> 'approval_reviewer'`,
			string(ws), sessionID, threadID,
		).Scan(&resolved)
		if dbconnect.IsNoRows(err) {
			return &NotFoundError{Message: "session thread not found"}
		}
		return err
	})
	return resolved, err
}

func (s *PostgreSQLSessionStore) LookupSessionDeletion(ctx context.Context, ws workspace.ID, sessionID string) (string, error) {
	var resolved string
	err := s.client.WithWorkspaceReadOnlyTx(ctx, string(ws), "session.lookup_deletion", func(tx *dbconnect.Tx) error {
		err := tx.QueryRow(ctx, `SELECT id FROM sessions WHERE workspace_id=$1 AND id=$2`, string(ws), sessionID).Scan(&resolved)
		if err == sql.ErrNoRows {
			return &NotFoundError{Message: "session not found"}
		}
		return err
	})
	return resolved, err
}
