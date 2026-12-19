package session

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/tetral-ai/tetral/internal/storage"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/providerendpoint"
	"github.com/tetral-ai/tetral/internal/threadagent"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type Service struct {
	agents AgentReader
	vaults VaultReferenceValidator
	store  Store
	clock  func() time.Time

	sessionIDStrategy func() string
	threadIDStrategy  func() string
	endpoints         *providerendpoint.Live
}

type Option func(*Service)

func WithEndpoints(endpoints *providerendpoint.Live) Option {
	return func(service *Service) { service.endpoints = endpoints }
}

func WithClock(clock func() time.Time) Option {
	return func(s *Service) { s.clock = clock }
}

func NewService(agents AgentReader, vaults VaultReferenceValidator, store Store, options ...Option) *Service {
	service := &Service{
		agents:            agents,
		vaults:            vaults,
		store:             store,
		clock:             func() time.Time { return storage.Now() },
		sessionIDStrategy: func() string { return id.New("sesn_") },
		threadIDStrategy:  func() string { return id.New("thread_") },
	}
	for _, option := range options {
		option(service)
	}
	return service
}

func (s *Service) Create(ctx context.Context, ws workspace.ID, request CreateRequest) (*Response, error) {
	if ws == "" {
		return nil, &ValidationError{Message: "workspace_id is required"}
	}
	if request.Agent.ID == "" {
		return nil, &ValidationError{Message: "agent is required"}
	}
	computers := createComputers(request)
	if err := validateMetadata(request.Metadata); err != nil {
		return nil, err
	}
	if err := validateDriveBindings(request.Drives); err != nil {
		return nil, err
	}
	if request.Idempotency != nil {
		var replayedID string
		if err := s.idempotentTx(ctx, ws, "", func(tx Transaction) error {
			record, found, err := request.Idempotency.replay(ctx, tx)
			if found || err != nil {
				replayedID = record.SessionID
				return err
			}
			if !request.Idempotency.Canonical {
				return &ValidationError{Message: "request body must be one JSON object without repeated keys"}
			}
			return nil
		}); err != nil {
			return nil, err
		}
		if replayedID != "" {
			return s.Get(ctx, ws, replayedID)
		}
	}
	resolvedAgent, err := s.resolveAgentForCreate(ctx, ws, request.Agent)
	if err != nil {
		return nil, err
	}
	models, err := s.sessionModels(ctx, ws, resolvedAgent)
	if err != nil {
		return nil, err
	}
	if len(request.VaultIDs) > 0 {
		if err := s.vaults.ValidateVaultReferences(ctx, ws, request.VaultIDs); err != nil {
			return nil, err
		}
	}
	providerSelectors, err := validateProviderSelectors(models, request.Providers, request.VaultIDs)
	if err != nil {
		return nil, err
	}
	now := s.clock().UTC()
	sessionID := s.sessionIDStrategy()
	threadID := s.threadIDStrategy()
	stored := &Session{
		ID:               sessionID,
		Type:             "session",
		WorkspaceID:      ws,
		Title:            request.Title,
		Metadata:         cloneMetadata(request.Metadata),
		Status:           StatusIdle,
		ConfigGeneration: 1,
		RuntimeAgentConfig: cloneRuntimeAgentConfigPointer(&RuntimeAgentConfig{
			Tools:      cloneRawMessages([]json.RawMessage(resolvedAgent.Tools)),
			MCPServers: cloneRawMessages([]json.RawMessage(resolvedAgent.MCPServers)),
		}),
		AgentID:              resolvedAgent.ID,
		AgentVersionID:       resolvedAgent.VersionID,
		AgentVersion:         resolvedAgent.Version,
		VaultIDs:             append([]string(nil), request.VaultIDs...),
		ReviewerInstructions: request.ReviewerInstructions,
		CreatedAt:            now,
		UpdatedAt:            now,
	}
	replayedID := ""
	if err := s.idempotentTx(ctx, ws, "", func(tx Transaction) error {
		record, found, err := request.Idempotency.replay(ctx, tx)
		if found || err != nil {
			replayedID = record.SessionID
			return err
		}
		if request.Idempotency != nil && !request.Idempotency.Canonical {
			return &ValidationError{Message: "request body must be one JSON object without repeated keys"}
		}
		checked, err := checkComputersTx(ctx, tx, sessionID, computers, request.Drives)
		if err != nil {
			return err
		}
		if err := tx.CreateSession(ctx, stored); err != nil {
			return err
		}
		if err := tx.CreatePrimaryThread(ctx, &Thread{
			ID:          threadID,
			WorkspaceID: ws,
			SessionID:   sessionID,
			Status:      ThreadStatusIdle,
			CreatedAt:   now,
			UpdatedAt:   now,
		}); err != nil {
			return err
		}
		for _, selector := range providerSelectors {
			if err := s.insertSessionProviderAuth(ctx, tx, stored, selector, now); err != nil {
				return err
			}
		}
		if err := tx.CreateDriveBindings(ctx, sessionID, request.Drives); err != nil {
			return err
		}
		if _, err := tx.AddComputers(ctx, sessionID, checked); err != nil {
			return err
		}
		if request.Idempotency == nil {
			return nil
		}
		return tx.SaveComputerIdempotencyRecord(ctx, request.Idempotency.Scope, computer.IdempotencyRecord{Fingerprint: request.Idempotency.Fingerprint, SessionID: sessionID})
	}); err != nil {
		return nil, err
	}
	if replayedID != "" {
		return s.Get(ctx, ws, replayedID)
	}
	return s.Get(ctx, ws, sessionID)
}

func (s *Service) Get(ctx context.Context, ws workspace.ID, sessionID string) (*Response, error) {
	stored, err := s.store.Get(ctx, ws, sessionID)
	if err != nil {
		return nil, err
	}
	return s.assemble(ctx, ws, stored)
}

func (s *Service) List(ctx context.Context, ws workspace.ID, options ListOptions) (*ListResult, error) {
	result, err := s.store.List(ctx, ws, options)
	if err != nil {
		return nil, err
	}
	responses := make([]*Response, 0, len(result.Data))
	for _, item := range result.Data {
		response, err := s.assemble(ctx, ws, item)
		if err != nil {
			return nil, err
		}
		responses = append(responses, response)
	}
	return &ListResult{Data: responses, NextPage: result.NextPage}, nil
}

func (s *Service) ListThreads(ctx context.Context, ws workspace.ID, sessionID string, options ThreadListOptions) (*ThreadListResult, error) {
	result, err := s.store.ListThreads(ctx, ws, sessionID, options)
	if err != nil {
		return nil, err
	}
	responses, err := s.assembleThreads(ctx, ws, sessionID, result.Data)
	if err != nil {
		return nil, err
	}
	return &ThreadListResult{Data: responses, NextPage: result.NextPage}, nil
}

func (s *Service) GetThread(ctx context.Context, ws workspace.ID, sessionID string, threadID string) (*ThreadResponse, error) {
	thread, err := s.store.GetThread(ctx, ws, sessionID, threadID)
	if err != nil {
		return nil, err
	}
	responses, err := s.assembleThreads(ctx, ws, sessionID, []*Thread{thread})
	if err != nil {
		return nil, err
	}
	return responses[0], nil
}

func (s *Service) ArchiveThread(ctx context.Context, ws workspace.ID, sessionID string, threadID string) (*ThreadResponse, error) {
	thread, err := s.store.ArchiveThread(ctx, ws, sessionID, threadID, s.clock().UTC())
	if err != nil {
		return nil, err
	}
	responses, err := s.assembleThreads(ctx, ws, sessionID, []*Thread{thread})
	if err != nil {
		return nil, err
	}
	return responses[0], nil
}

func (s *Service) Update(ctx context.Context, ws workspace.ID, sessionID string, request UpdateRequest) (*Response, error) {
	var updated *Session
	update := func(tx Transaction) error {
		if err := tx.RequireSessionUsableForUpdate(ctx, sessionID); err != nil {
			return err
		}
		current, err := lockUnarchivedSession(ctx, tx, sessionID)
		if err != nil {
			return err
		}
		metadataBase := current.Metadata
		if request.MetadataPresent && request.MetadataPatch == nil {
			metadataBase = nil
		}
		if err := validateMetadataPatch(metadataBase, request.MetadataPatch); err != nil {
			return err
		}
		if request.MetadataPresent || request.MetadataPatch != nil {
			if err := s.endpointsAdmitMetadata(ctx, tx, current, patchedMetadata(metadataBase, request.MetadataPatch)); err != nil {
				return err
			}
		}
		runtimeAgentConfig, err := s.resolveRuntimeAgentConfigPatch(ctx, ws, current, request)
		if err != nil {
			return err
		}
		if !updateRequestChangesSession(current, request, runtimeAgentConfig) {
			updated = current
			return nil
		}
		updated, err = tx.UpdateSession(ctx, sessionID, UpdateSession{
			Title:              request.Title,
			TitlePresent:       request.TitlePresent,
			MetadataPatch:      request.MetadataPatch,
			MetadataPresent:    request.MetadataPresent,
			RuntimeAgentConfig: runtimeAgentConfig,
			UpdatedAt:          s.clock().UTC(),
		})
		return err
	}
	var err error
	if request.ToolsPatch != nil || request.MCPServersPatch != nil {
		err = s.store.WithRuntimeMutationTx(ctx, ws, sessionID, update)
	} else {
		err = s.store.WithWorkspaceTx(ctx, ws, update)
	}
	if err != nil {
		return nil, err
	}
	return s.assemble(ctx, ws, updated)
}

func updateRequestChangesSession(current *Session, request UpdateRequest, runtimeAgentConfig *RuntimeAgentConfig) bool {
	if runtimeAgentConfig != nil {
		return true
	}
	titlePresent := request.TitlePresent || request.Title != nil
	if titlePresent {
		if request.Title == nil {
			if current.Title != nil {
				return true
			}
		} else if current.Title == nil || *current.Title != *request.Title {
			return true
		}
	}
	metadataPresent := request.MetadataPresent || request.MetadataPatch != nil
	if metadataPresent && request.MetadataPatch == nil && len(current.Metadata) > 0 {
		return true
	}
	for key, value := range request.MetadataPatch {
		currentValue, exists := current.Metadata[key]
		if value == nil {
			if exists {
				return true
			}
			continue
		}
		if !exists || currentValue != *value {
			return true
		}
	}
	return false
}

func (s *Service) resolveRuntimeAgentConfigPatch(ctx context.Context, ws workspace.ID, current *Session, request UpdateRequest) (*RuntimeAgentConfig, error) {
	if request.ToolsPatch == nil && request.MCPServersPatch == nil {
		return nil, nil
	}
	agentSnapshot, err := s.agents.GetVersion(ctx, ws, current.AgentID, current.AgentVersion)
	if err != nil {
		return nil, err
	}
	base := effectiveRuntimeAgentConfig(agentSnapshot, current.RuntimeAgentConfig)
	next := normalizeRuntimeAgentConfig(base)
	if request.ToolsPatch != nil {
		next.Tools = cloneRawMessages([]json.RawMessage(*request.ToolsPatch))
	}
	if request.MCPServersPatch != nil {
		next.MCPServers = cloneRawMessages([]json.RawMessage(*request.MCPServersPatch))
	}
	tools, servers, err := agent.ValidateToolConfiguration(agent.RawArray(next.Tools), agent.RawArray(next.MCPServers))
	if err != nil {
		return nil, &ValidationError{Message: "agent." + err.Error()}
	}
	canonicalRuntimeConfig := normalizeRuntimeAgentConfig(RuntimeAgentConfig{
		Tools:      cloneRawMessages([]json.RawMessage(tools)),
		MCPServers: cloneRawMessages([]json.RawMessage(servers)),
	})
	if runtimeAgentConfigEqual(base, canonicalRuntimeConfig) {
		return nil, nil
	}
	return &canonicalRuntimeConfig, nil
}

func runtimeAgentConfigFromAgentSnapshot(snapshot *agent.Agent) RuntimeAgentConfig {
	if snapshot == nil {
		return RuntimeAgentConfig{}
	}
	return normalizeRuntimeAgentConfig(RuntimeAgentConfig{
		Tools:      cloneRawMessages([]json.RawMessage(snapshot.Tools)),
		MCPServers: cloneRawMessages([]json.RawMessage(snapshot.MCPServers)),
	})
}

func effectiveRuntimeAgentConfig(snapshot *agent.Agent, override *RuntimeAgentConfig) RuntimeAgentConfig {
	if override != nil {
		return normalizeRuntimeAgentConfig(*override)
	}
	return runtimeAgentConfigFromAgentSnapshot(snapshot)
}

func overlayAgentRuntimeConfig(snapshot *agent.Agent, override *RuntimeAgentConfig) *agent.Agent {
	if snapshot == nil {
		return nil
	}
	overlaid := *snapshot
	overlaid.AgentConfig = snapshot.Normalize()
	config := effectiveRuntimeAgentConfig(snapshot, override)
	overlaid.Tools = cloneRawArray(agent.RawArray(config.Tools))
	overlaid.MCPServers = cloneRawArray(agent.RawArray(config.MCPServers))
	if snapshot.Metadata != nil {
		overlaid.Metadata = agent.StringMap{}
		for key, value := range snapshot.Metadata {
			overlaid.Metadata[key] = value
		}
	}
	return &overlaid
}

type sessionModel struct {
	ID       string
	Provider string
}

func (s *Service) sessionModels(ctx context.Context, ws workspace.ID, resolved *agent.Agent) ([]sessionModel, error) {
	modelIDs, err := s.modelIDsOf(ctx, ws, resolved)
	if err != nil {
		return nil, err
	}
	models := make([]sessionModel, 0, len(modelIDs))
	for _, modelID := range modelIDs {
		if !agent.IsSupportedModel(modelID) {
			return nil, &ValidationError{Message: agent.UnsupportedModelMessage()}
		}
		models = append(models, sessionModel{ID: modelID, Provider: agent.ModelProvider(modelID)})
	}
	return models, nil
}

func (s *Service) modelIDsOf(ctx context.Context, ws workspace.ID, resolved *agent.Agent) ([]string, error) {
	modelIDs := []string{resolved.Model}
	if resolved.Multiagent != nil && resolved.Multiagent.Subagents != nil {
		for _, listed := range resolved.Multiagent.Subagents.PredefinedAgents {
			if listed.Self {
				continue
			}
			version, err := s.agents.GetVersion(ctx, ws, listed.ID, listed.Version)
			if err != nil {
				return nil, err
			}
			modelIDs = append(modelIDs, version.Model)
		}
	}
	return modelIDs, nil
}

func (s *Service) ModelOutOfTheLineup(ctx context.Context, ws workspace.ID, sessionID string) (string, error) {
	stored, err := s.store.Get(ctx, ws, sessionID)
	var missing *NotFoundError
	if errors.As(err, &missing) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	resolved, err := s.agents.GetVersion(ctx, ws, stored.AgentID, stored.AgentVersion)
	if err != nil {
		return "", err
	}
	modelIDs, err := s.modelIDsOf(ctx, ws, resolved)
	if err != nil {
		return "", err
	}
	for _, modelID := range modelIDs {
		if !agent.IsSupportedModel(modelID) {
			return modelID, nil
		}
	}
	return "", nil
}

func validateProviderSelectors(models []sessionModel, providers ProviderSelectors, vaultIDs []string) ([]ProviderCredentialSelectorForAdmission, error) {
	if len(providers) > 0 && len(vaultIDs) == 0 {
		return nil, &ValidationError{Message: "providers requires at least one vault_id"}
	}
	used := map[string]struct{}{}
	for _, model := range models {
		used[model.Provider] = struct{}{}
	}
	providerIDs := make([]string, 0, len(providers))
	for providerID := range providers {
		providerIDs = append(providerIDs, providerID)
	}
	slices.Sort(providerIDs)
	selectors := make([]ProviderCredentialSelectorForAdmission, 0, len(providerIDs))
	for _, providerID := range providerIDs {
		if _, ok := used[providerID]; !ok {
			return nil, &ValidationError{Message: fmt.Sprintf("providers.%s: the Session uses no model of provider %s", providerID, providerID)}
		}
		selector := providers[providerID]
		if selector.CredentialID == "" {
			return nil, &ValidationError{Message: fmt.Sprintf("providers.%s.credential_id is required", providerID)}
		}
		var modelIDs []string
		for _, model := range models {
			if model.Provider == providerID {
				modelIDs = append(modelIDs, model.ID)
			}
		}
		selectors = append(selectors, ProviderCredentialSelectorForAdmission{ProviderID: providerID, CredentialID: selector.CredentialID, Models: modelIDs})
	}
	for _, model := range models {
		if _, ok := providers[model.Provider]; ok || agent.IsPlatformHostedProvider(model.Provider) {
			continue
		}
		return nil, &ValidationError{Message: fmt.Sprintf("model %s needs a credential of provider %s: name one in providers", model.ID, model.Provider)}
	}
	return selectors, nil
}

type ProviderCredentialSelectorForAdmission struct {
	ProviderID   string
	CredentialID string
	Models       []string
}

func (s *Service) insertSessionProviderAuth(ctx context.Context, tx Transaction, stored *Session, selector ProviderCredentialSelectorForAdmission, now time.Time) error {
	sessionID, boundVaultIDs := stored.ID, stored.VaultIDs
	credential, err := tx.GetProviderCredentialForAdmission(ctx, selector.CredentialID, boundVaultIDs)
	if err != nil {
		return err
	}
	if credential.EndpointID != "" {
		binding, err := s.vaults.EndpointBinding(ctx, stored.WorkspaceID, credential.ID)
		if err != nil {
			return err
		}
		if binding == nil || !s.endpoints.Endpoints().Admits(*binding, credential.ProviderID, string(stored.WorkspaceID), selector.Models, stored.Metadata) {
			return endpointRefusal()
		}
	}
	if credential.Archived {
		return providerCredentialInaccessibleError()
	}
	if credential.Revoked {
		return providerCredentialInaccessibleError()
	}
	if credential.AuthType != "provider_api_key" && credential.AuthType != "provider_oauth" {
		return providerCredentialInaccessibleError()
	}
	if credential.ProviderID != selector.ProviderID {
		return providerCredentialInaccessibleError()
	}
	if !stringSliceContains(boundVaultIDs, credential.VaultID) {
		return providerCredentialInaccessibleError()
	}
	return tx.InsertSessionProviderAuth(ctx, SessionProviderAuthAdmission{
		SessionID:    sessionID,
		ProviderID:   selector.ProviderID,
		VaultID:      credential.VaultID,
		CredentialID: credential.ID,
		AccessMode:   credential.AccessMode,
		UpdatedAt:    now,
	})
}

func endpointRefusal() error {
	return &PermissionError{Message: "the endpoint of the provider credential does not admit this Session"}
}

func (s *Service) endpointsAdmitMetadata(ctx context.Context, tx Transaction, current *Session, metadata map[string]string) error {
	bound, err := tx.ListSessionBoundCredentials(ctx, current.ID)
	if err != nil {
		return err
	}
	for _, credentialID := range bound {
		binding, err := s.vaults.EndpointBinding(ctx, current.WorkspaceID, credentialID)
		if err != nil {
			return err
		}
		if binding == nil || !binding.Labelled(metadata) {
			return endpointRefusal()
		}
	}
	return nil
}

func providerCredentialInaccessibleError() *PermissionError {
	return &PermissionError{Message: "provider credential is inaccessible"}
}

func stringSliceContains(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func (s *Service) Archive(ctx context.Context, ws workspace.ID, sessionID string) (*Response, error) {
	var archived *Session
	if err := s.store.WithRuntimeMutationTx(ctx, ws, sessionID, func(tx Transaction) error {
		now := s.clock().UTC()
		current, err := tx.GetSession(ctx, sessionID)
		if err != nil {
			return err
		}
		if current.LifecycleState == LifecycleStateArchived {
			archived = current
			return nil
		}
		if archived, err = tx.ArchiveSession(ctx, sessionID, now); err != nil {
			return err
		}
		if err := tx.DetachComputers(ctx, sessionID, now); err != nil {
			return err
		}
		archived, err = tx.GetSession(ctx, sessionID)
		return err
	}); err != nil {
		return nil, err
	}
	return s.assemble(ctx, ws, archived)
}

func (s *Service) Delete(ctx context.Context, ws workspace.ID, sessionID string) (*DeleteResponse, error) {
	err := s.store.WithRuntimeMutationTx(ctx, ws, sessionID, func(tx Transaction) error {
		if _, err := tx.LockSessionForDelete(ctx, sessionID); err != nil {
			return err
		}
		if err := tx.DeleteSession(ctx, sessionID); err != nil {
			return err
		}
		return tx.DetachComputers(ctx, sessionID, s.clock().UTC())
	})
	if err != nil {
		return nil, err
	}
	return &DeleteResponse{ID: sessionID, Type: "session_deleted"}, nil
}

func (s *Service) lockMutableSession(ctx context.Context, tx Transaction, sessionID string) (*Session, error) {
	if err := tx.RequireSessionUsableForMutation(ctx, sessionID); err != nil {
		return nil, err
	}
	return lockUnarchivedSession(ctx, tx, sessionID)
}

func lockUnarchivedSession(ctx context.Context, tx Transaction, sessionID string) (*Session, error) {
	storedSession, err := tx.LockSession(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if storedSession.ArchivedAt != nil {
		return nil, &ConflictError{Message: "session is archived", InvalidRequest: true}
	}
	return storedSession, nil
}

func (s *Service) resolveAgentForCreate(ctx context.Context, ws workspace.ID, ref AgentReference) (*agent.Agent, error) {
	var resolved *agent.Agent
	var err error
	if ref.Version == nil {
		resolved, err = s.agents.Get(ctx, ws, ref.ID)
	} else if *ref.Version <= 0 {
		return nil, &ValidationError{Message: "agent version is invalid"}
	} else {
		resolved, err = s.agents.GetVersion(ctx, ws, ref.ID, *ref.Version)
	}
	if err != nil {
		return nil, err
	}
	if resolved.ArchivedAt != nil {
		return nil, &ValidationError{Message: "agent is archived"}
	}
	return resolved, nil
}

func (s *Service) assemble(ctx context.Context, ws workspace.ID, stored *Session) (*Response, error) {
	resolvedAgent, err := s.agents.GetVersion(ctx, ws, stored.AgentID, stored.AgentVersion)
	if err != nil {
		return nil, err
	}
	multiagent, err := resolvedAgent.MultiagentResponse(func(listed agent.PredefinedAgent) (any, error) {
		return s.predefinedAgentDefinition(ctx, ws, listed)
	})
	if err != nil {
		return nil, err
	}
	resolvedAgent = overlayAgentRuntimeConfig(resolvedAgent, stored.RuntimeAgentConfig)
	providers, err := s.store.ListSessionProviderAuth(ctx, ws, stored.ID)
	if err != nil {
		return nil, err
	}
	return &Response{
		ID:                   stored.ID,
		Type:                 stored.Type,
		Title:                stored.Title,
		Status:               stored.Status,
		ArchivedAt:           stored.ArchivedAt,
		Agent:                sessionAgentResponse(resolvedAgent, multiagent),
		Computers:            computerObjects(stored.Computers),
		Drives:               driveBindings(stored.Drives),
		VaultIDs:             cloneVaultIDs(stored.VaultIDs),
		Providers:            providers,
		ReviewerInstructions: stored.ReviewerInstructions,
		Metadata:             cloneMetadata(stored.Metadata),
		Usage:                stored.Usage,
		Stats:                sessionStats(stored, s.clock().UTC()),
		CreatedAt:            stored.CreatedAt,
		UpdatedAt:            stored.UpdatedAt,
	}, nil
}

func sessionStats(stored *Session, now time.Time) SessionStats {
	activeSeconds := stored.ActiveSecondsTotal
	if stored.RunningSince != nil && stored.Status == StatusRunning {
		activeSeconds += nonNegativeSeconds(now.Sub(*stored.RunningSince))
	}
	durationEnd := now
	if stored.Status == StatusTerminated && stored.TerminatedAt != nil {
		durationEnd = *stored.TerminatedAt
	}
	return SessionStats{
		ActiveSeconds:   activeSeconds,
		DurationSeconds: nonNegativeSeconds(durationEnd.Sub(stored.CreatedAt)),
	}
}

func nonNegativeSeconds(duration time.Duration) float64 {
	if duration < 0 {
		return 0
	}
	return duration.Seconds()
}

func sessionAgentResponse(snapshot *agent.Agent, multiagent json.RawMessage) *SessionAgentResponse {
	if snapshot == nil {
		return nil
	}
	return &SessionAgentResponse{
		ID:          snapshot.ID,
		Type:        snapshot.Type,
		Version:     snapshot.Version,
		Name:        snapshot.Name,
		Model:       agent.ModelConfig{ID: snapshot.Model, ContextWindowTokens: cloneTokenCount(snapshot.ContextWindowTokens)},
		System:      cloneStringPointer(snapshot.System),
		Description: cloneStringPointer(snapshot.Description),
		Tools:       cloneRawArray(snapshot.Tools),
		MCPServers:  cloneRawArray(snapshot.MCPServers),
		Multiagent:  multiagent,
	}
}

func (s *Service) predefinedAgentDefinition(ctx context.Context, ws workspace.ID, listed agent.PredefinedAgent) (PredefinedAgentDefinition, error) {
	version, err := s.agents.GetVersion(ctx, ws, listed.ID, listed.Version)
	if err != nil {
		return PredefinedAgentDefinition{}, err
	}
	tools, err := agent.ProjectToolsetsForResponse(version.Tools)
	if err != nil {
		return PredefinedAgentDefinition{}, err
	}
	return PredefinedAgentDefinition{
		Type:        "agent",
		ID:          version.ID,
		Version:     version.Version,
		Name:        version.Name,
		Description: cloneStringPointer(version.Description),
		Model:       agent.ModelConfig{ID: version.Model, ContextWindowTokens: cloneTokenCount(version.ContextWindowTokens)},
		System:      cloneStringPointer(version.System),
		Tools:       tools,
		MCPServers:  cloneRawArray(version.MCPServers),
	}, nil
}

func (s *Service) assembleThreads(ctx context.Context, ws workspace.ID, sessionID string, threads []*Thread) ([]*ThreadResponse, error) {
	if len(threads) == 0 {
		return []*ThreadResponse{}, nil
	}
	sess, err := s.store.Get(ctx, ws, sessionID)
	if err != nil {
		return nil, err
	}
	agentSnapshot, err := s.agents.GetVersion(ctx, ws, sess.AgentID, sess.AgentVersion)
	if err != nil {
		return nil, err
	}
	responses := make([]*ThreadResponse, 0, len(threads))
	for _, thread := range threads {
		threadAgent, err := s.threadAgent(ctx, ws, thread, agentSnapshot, sess.RuntimeAgentConfig)
		if err != nil {
			return nil, err
		}
		response, err := assembleThreadResponse(thread, threadAgent)
		if err != nil {
			return nil, err
		}
		responses = append(responses, response)
	}
	return responses, nil
}

func (s *Service) threadAgent(ctx context.Context, ws workspace.ID, thread *Thread, main *agent.Agent, runtimeAgentConfig *RuntimeAgentConfig) (ThreadAgentResponse, error) {
	stored := thread.Agent
	if stored == nil || stored.IsVersion(main.ID, main.Version) {
		return threadAgentResponse(main, runtimeAgentConfig), nil
	}
	if stored.Type == threadagent.TypeAgent {
		listed, err := s.agents.GetVersion(ctx, ws, stored.ID, stored.Version)
		if err != nil {
			return ThreadAgentResponse{}, err
		}
		return threadAgentResponse(listed, nil), nil
	}
	inline := threadAgentResponse(main, runtimeAgentConfig)
	inline.Type, inline.ID, inline.Version = threadagent.TypeInline, "", 0
	inline.Name = stored.Name
	inline.Description = cloneStringPointer(stored.Description)
	if stored.System != nil {
		inline.System = cloneStringPointer(stored.System)
	}
	return inline, nil
}

func assembleThreadResponse(thread *Thread, threadAgent ThreadAgentResponse) (*ThreadResponse, error) {
	status, err := publicThreadStatus(thread.Status)
	if err != nil {
		return nil, err
	}
	return &ThreadResponse{
		ID:             thread.ID,
		Type:           "session_thread",
		SessionID:      thread.SessionID,
		ParentThreadID: cloneStringPointer(thread.ParentThreadID),
		Agent:          threadAgent,
		Status:         status,
		Usage: ThreadUsage{
			InputTokens:          thread.Usage.InputTokens,
			OutputTokens:         thread.Usage.OutputTokens,
			CacheCreation:        thread.Usage.CacheCreation,
			CacheReadInputTokens: thread.Usage.CacheReadInputTokens,
		},
		ContextTokens: thread.ContextTokens,
		ArchivedAt:    cloneTimePointer(thread.ArchivedAt),
		CreatedAt:     thread.CreatedAt,
		UpdatedAt:     thread.UpdatedAt,
	}, nil
}

func threadAgentResponse(agentSnapshot *agent.Agent, runtimeAgentConfig *RuntimeAgentConfig) ThreadAgentResponse {
	model := ThreadAgentModelConfig{ID: agentSnapshot.Model, ContextWindowTokens: cloneTokenCount(agentSnapshot.ContextWindowTokens)}
	effectiveConfig := effectiveRuntimeAgentConfig(agentSnapshot, runtimeAgentConfig)
	return ThreadAgentResponse{
		ID:          agentSnapshot.ID,
		Type:        "agent",
		Version:     agentSnapshot.Version,
		Name:        agentSnapshot.Name,
		Model:       model,
		System:      cloneStringPointer(agentSnapshot.System),
		Description: cloneStringPointer(agentSnapshot.Description),
		Tools:       cloneRawArray(agent.RawArray(effectiveConfig.Tools)),
		MCPServers:  cloneRawArray(agent.RawArray(effectiveConfig.MCPServers)),
	}
}

func cloneRawArray(values agent.RawArray) agent.RawArray {
	cloned := make(agent.RawArray, len(values))
	copy(cloned, values)
	return cloned
}

func cloneTokenCount(value *int64) *int64 {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

func cloneStringPointer(value *string) *string {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

func cloneTimePointer(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

func cloneVaultIDs(vaultIDs []string) []string {
	cloned := make([]string, len(vaultIDs))
	copy(cloned, vaultIDs)
	return cloned
}

func cloneMetadata(metadata map[string]string) map[string]string {
	out := map[string]string{}
	for key, value := range metadata {
		out[key] = value
	}
	return out
}

func (s *Service) LookupSession(ctx context.Context, ws workspace.ID, sessionID string) (string, error) {
	return s.store.LookupSession(ctx, ws, sessionID)
}

func (s *Service) LookupThread(ctx context.Context, ws workspace.ID, sessionID, threadID string) (string, error) {
	return s.store.LookupThread(ctx, ws, sessionID, threadID)
}

func (s *Service) LookupSessionDeletion(ctx context.Context, ws workspace.ID, sessionID string) (string, error) {
	return s.store.LookupSessionDeletion(ctx, ws, sessionID)
}
