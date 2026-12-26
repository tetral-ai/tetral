package session

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/providerendpoint"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type definition struct {
	agentID string
	version int
	config  agent.AgentConfig
	effort  agent.EffectiveEffort
}

func (d definition) provider() string { return agent.ModelProvider(d.config.Model) }

func (s *Service) definitionsOf(ctx context.Context, ws workspace.ID, resolved *agent.Agent) ([]definition, error) {
	definitions := []definition{{agentID: resolved.ID, version: resolved.Version, config: resolved.AgentConfig}}
	if resolved.Multiagent != nil && resolved.Multiagent.Subagents != nil {
		for _, listed := range resolved.Multiagent.Subagents.PredefinedAgents {
			if listed.Self {
				continue
			}
			version, err := s.agents.GetVersion(ctx, ws, listed.ID, listed.Version)
			if err != nil {
				return nil, err
			}
			definitions = append(definitions, definition{agentID: listed.ID, version: listed.Version, config: version.AgentConfig})
		}
	}
	return definitions, nil
}

func requireOfferedModels(definitions []definition) error {
	for _, each := range definitions {
		if !agent.IsSupportedModel(each.config.Model) {
			return &ValidationError{Message: agent.UnsupportedModelMessage()}
		}
	}
	return nil
}

func modelsOfProvider(definitions []definition, providerID string) []string {
	var models []string
	for _, each := range definitions {
		if each.provider() == providerID {
			models = append(models, each.config.Model)
		}
	}
	return models
}

func overrideModel(resolved *agent.Agent, selection *agent.ModelSelection) (*agent.Agent, error) {
	if selection == nil {
		return resolved, nil
	}
	if selection.ID != resolved.Model {
		return nil, &ValidationError{Message: fmt.Sprintf("agent.model.id must be %s, the model of version %d of the agent", resolved.Model, resolved.Version)}
	}
	if window := selection.ContextWindowTokens; window != nil && (resolved.ContextWindowTokens == nil || *window != *resolved.ContextWindowTokens) {
		return nil, &ValidationError{Message: "agent.model may change only the effort"}
	}
	overridden := *resolved
	overridden.Effort = selection.Effort
	return &overridden, nil
}

func (s *Session) effortOf(agentID string, version int, config agent.AgentConfig) agent.EffectiveEffort {
	if agentID == s.AgentID && version == s.AgentVersion {
		return s.Efforts.OfMain(config)
	}
	return s.Efforts.OfListed(agentID, version, config)
}

func sortedKeys[V any](values map[string]V) []string {
	return slices.Sorted(maps.Keys(values))
}

type route struct {
	baseURL string
	models  map[string]string
}

func (r route) sameFor(other route, modelID string) bool {
	return r.baseURL == other.baseURL && r.models[modelID] == other.models[modelID]
}

func (s *Service) routeOfEndpoint(providerID, endpointID string) (route, bool) {
	if endpointID == "" {
		return route{baseURL: agent.AddressOfUnboundKeys(providerID)}, true
	}
	if standard, ok := agent.StandardEndpointOf(providerID); ok && endpointID == providerID {
		return route{baseURL: standard.BaseURL, models: standard.Models}, true
	}
	endpoint, ok := s.endpoints.Endpoints()[endpointID]
	return route{baseURL: endpoint.BaseURL, models: endpoint.Models}, ok
}

func resolveEfforts(definitions []definition, routes map[string]route) (*agent.SessionEfforts, bool) {
	for i := range definitions {
		definitions[i].effort = definitions[i].config.EffortAt(routes[definitions[i].provider()].baseURL)
	}
	return recordedEfforts(definitions)
}

func recordedEfforts(definitions []definition) (*agent.SessionEfforts, bool) {
	efforts := &agent.SessionEfforts{Main: definitions[0].effort}
	needed := false
	for i, each := range definitions {
		needed = needed || each.effort.LeftOutByEarlierReleases(each.config.Model)
		if i > 0 {
			efforts.Listed = append(efforts.Listed, agent.ListedEffort{AgentID: each.agentID, Version: each.version, EffectiveEffort: each.effort})
		}
	}
	return efforts, needed
}

type providerReplacement struct {
	admissions   []SessionProviderAuthAdmission
	efforts      *agent.SessionEfforts
	needsEfforts bool
}

func (s *Service) replaceProviders(ctx context.Context, tx Transaction, ws workspace.ID, current *Session, metadata map[string]string, providers ProviderSelectors) (*providerReplacement, error) {
	if len(providers) == 0 {
		return nil, nil
	}
	selected, err := tx.ListSelectedCredentials(ctx, current.ID)
	if err != nil {
		return nil, err
	}
	merged := map[string]string{}
	for providerID, credential := range selected {
		merged[providerID] = credential.ID
	}
	changed := map[string]bool{}
	for _, providerID := range sortedKeys(providers) {
		credential, ok := selected[providerID]
		if !ok {
			return nil, &ValidationError{Message: fmt.Sprintf("providers.%s: this Session has no credential of provider %s to replace", providerID, providerID)}
		}
		if next := providers[providerID].CredentialID; next != credential.ID {
			merged[providerID], changed[providerID] = next, true
		}
	}
	if len(changed) == 0 {
		return nil, nil
	}
	unfinished, err := tx.HasUnfinishedWork(ctx, current.ID)
	if err != nil {
		return nil, err
	}
	if unfinished {
		return nil, &ConflictError{Message: "the credentials of a session change only while it has no unfinished work", InvalidRequest: true}
	}
	version, err := s.agents.GetVersion(ctx, ws, current.AgentID, current.AgentVersion)
	if err != nil {
		return nil, err
	}
	definitions, err := s.definitionsOf(ctx, ws, version)
	if err != nil {
		return nil, err
	}
	if err := requireOfferedModels(definitions); err != nil {
		return nil, err
	}
	next := *current
	next.Metadata = metadata
	now := s.clock().UTC()
	replacement := &providerReplacement{}
	routes := map[string]route{}
	for _, providerID := range sortedKeys(merged) {
		admission, admitted, err := s.admitProviderCredential(ctx, tx, &next, ProviderCredentialSelectorForAdmission{
			ProviderID: providerID, CredentialID: merged[providerID], Models: modelsOfProvider(definitions, providerID),
		}, now)
		if err != nil {
			return nil, err
		}
		if changed[providerID] {
			replacement.admissions = append(replacement.admissions, admission)
			routes[providerID] = admitted
		}
	}
	settled := false
	for i := range definitions {
		each := &definitions[i]
		each.effort = current.effortOf(each.agentID, each.version, each.config)
		providerID, modelID := each.provider(), each.config.Model
		if !changed[providerID] {
			continue
		}
		if each.effort.Level != "" {
			if !slices.Contains(agent.EffortLevels(modelID), each.effort.Level) {
				return nil, effortNotKept(providerID, modelID)
			}
			continue
		}
		previous, known := s.routeOfEndpoint(providerID, selected[providerID].EndpointID)
		if known && previous.sameFor(routes[providerID], modelID) {
			continue
		}
		level, documented := agent.DefaultEffortAt(modelID, previous.baseURL)
		if !known || !documented {
			return nil, effortNotKept(providerID, modelID)
		}
		each.effort, settled = agent.EffectiveEffort{Level: level, Source: agent.EffortDefault}, true
	}
	if settled {
		replacement.efforts, replacement.needsEfforts = recordedEfforts(definitions)
	}
	return replacement, nil
}

func effortNotKept(providerID, modelID string) error {
	return &ValidationError{Message: fmt.Sprintf("providers.%s: the effort %s runs at in this Session cannot be kept on the endpoint of that credential", providerID, modelID)}
}

func (s *Service) admitProviderCredential(ctx context.Context, tx Transaction, stored *Session, selector ProviderCredentialSelectorForAdmission, now time.Time) (SessionProviderAuthAdmission, route, error) {
	refused := func(err error) (SessionProviderAuthAdmission, route, error) {
		return SessionProviderAuthAdmission{}, route{}, err
	}
	credential, err := tx.GetProviderCredentialForAdmission(ctx, selector.CredentialID, stored.VaultIDs)
	if err != nil {
		return refused(err)
	}
	if credential.Archived || credential.Revoked ||
		(credential.AuthType != "provider_api_key" && credential.AuthType != "provider_oauth") ||
		credential.ProviderID != selector.ProviderID || !slices.Contains(stored.VaultIDs, credential.VaultID) {
		return refused(providerCredentialInaccessibleError())
	}
	admitted, known := s.routeOfEndpoint(credential.ProviderID, credential.EndpointID)
	if credential.EndpointID != "" {
		binding, err := s.vaults.EndpointBinding(ctx, stored.WorkspaceID, credential.ID)
		if err != nil {
			return refused(err)
		}
		if !known || !s.admits(binding, credential.ProviderID, stored, selector.Models) {
			return refused(endpointRefusal())
		}
	}
	return SessionProviderAuthAdmission{
		SessionID:    stored.ID,
		ProviderID:   selector.ProviderID,
		VaultID:      credential.VaultID,
		CredentialID: credential.ID,
		AccessMode:   credential.AccessMode,
		UpdatedAt:    now,
	}, admitted, nil
}

func (s *Service) admits(binding *providerendpoint.Binding, providerID string, stored *Session, models []string) bool {
	return binding != nil && s.endpoints.Endpoints().Admits(*binding, providerID, string(stored.WorkspaceID), models, stored.Metadata)
}
