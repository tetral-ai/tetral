package session

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/tetral-ai/tetral/internal/agent"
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

type address struct {
	baseURL string
	models  map[string]string
}

func addressOfUnboundKeys(providerID string) address {
	return address{baseURL: agent.AddressOfUnboundKeys(providerID)}
}

func (a address) routeOf(modelID string) agent.Route {
	return agent.Route{Model: modelID, BaseURL: a.baseURL, UpstreamModel: a.models[modelID]}
}

func resolveEfforts(definitions []definition, addresses map[string]address) (*agent.SessionEfforts, bool) {
	for i := range definitions {
		each := &definitions[i]
		each.effort = each.config.EffortOn(addresses[each.provider()].routeOf(each.config.Model))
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
	addresses := map[string]address{}
	for _, providerID := range sortedKeys(merged) {
		admission, admitted, err := s.admitProviderCredential(ctx, tx, &next, ProviderCredentialSelectorForAdmission{
			ProviderID: providerID, CredentialID: merged[providerID], Models: modelsOfProvider(definitions, providerID),
		}, now)
		if err != nil {
			return nil, err
		}
		if changed[providerID] {
			replacement.admissions = append(replacement.admissions, admission)
			addresses[providerID] = admitted
		}
	}
	settled := false
	for i := range definitions {
		each := &definitions[i]
		each.effort = current.effortOf(each.agentID, each.version, each.config)
		providerID := each.provider()
		if !changed[providerID] {
			continue
		}
		kept, ok := keptEffort(*each, selected[providerID], addresses[providerID])
		if !ok {
			return nil, effortNotKept(providerID, each.config.Model)
		}
		settled = settled || kept != each.effort
		each.effort = kept
	}
	if settled {
		replacement.efforts, replacement.needsEfforts = recordedEfforts(definitions)
	}
	return replacement, nil
}

func keptEffort(each definition, replaced SelectedCredential, next address) (agent.EffectiveEffort, bool) {
	modelID := each.config.Model
	if each.effort.Level != "" {
		return each.effort, slices.Contains(agent.EffortLevels(modelID), each.effort.Level)
	}
	from := each.effort.Route
	if from == (agent.Route{}) && replaced.EndpointID == "" {
		from = addressOfUnboundKeys(each.provider()).routeOf(modelID)
	}
	if from == next.routeOf(modelID) {
		return each.effort, true
	}
	level, documented := agent.DefaultEffortAt(modelID, from.BaseURL)
	return agent.EffectiveEffort{Level: level, Source: agent.EffortDefault}, documented
}

func effortNotKept(providerID, modelID string) error {
	return &ValidationError{Message: fmt.Sprintf("providers.%s: the effort %s runs at in this Session cannot be kept on the endpoint of that credential", providerID, modelID)}
}

func (s *Service) admitProviderCredential(ctx context.Context, tx Transaction, stored *Session, selector ProviderCredentialSelectorForAdmission, now time.Time) (SessionProviderAuthAdmission, address, error) {
	refused := func(err error) (SessionProviderAuthAdmission, address, error) {
		return SessionProviderAuthAdmission{}, address{}, err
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
	admitted := addressOfUnboundKeys(credential.ProviderID)
	if credential.EndpointID != "" {
		binding, err := s.vaults.EndpointBinding(ctx, stored.WorkspaceID, credential.ID)
		if err != nil {
			return refused(err)
		}
		if binding == nil {
			return refused(endpointRefusal())
		}
		endpoint, ok := s.endpoints.Endpoints().Admit(*binding, credential.ProviderID, string(stored.WorkspaceID), selector.Models, stored.Metadata)
		if !ok {
			return refused(endpointRefusal())
		}
		admitted = address{baseURL: endpoint.BaseURL, models: endpoint.Models}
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
