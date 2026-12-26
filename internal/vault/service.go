package vault

import (
	"context"
	"errors"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/providerendpoint"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type VaultStoreBackend interface {
	Create(context.Context, workspace.ID, CreateVaultRequest) (*Vault, error)
	Get(context.Context, workspace.ID, string) (*Vault, error)
	List(context.Context, workspace.ID, ListOptions) (VaultListResult, error)
	Update(context.Context, workspace.ID, string, VaultPatch) (*Vault, error)
	Archive(context.Context, workspace.ID, string) (*Vault, error)
	Delete(context.Context, workspace.ID, string) (*DeleteResult, error)
}

type CredentialStoreBackend interface {
	Create(context.Context, workspace.ID, string, CreateCredentialRequest) (*CredentialMetadata, error)
	GetMetadata(context.Context, workspace.ID, string, string) (*CredentialMetadata, error)
	GetSecret(context.Context, workspace.ID, string, string) (*CredentialMetadata, *CredentialAuth, error)
	List(context.Context, workspace.ID, string, ListOptions) (CredentialListResult, error)
	Update(context.Context, workspace.ID, string, string, CredentialPatch) (*CredentialMetadata, error)
	UpdateWithLockedCredential(context.Context, workspace.ID, string, string, LockedCredentialPatchFunc) (*CredentialMetadata, error)
	DecryptCredential(context.Context, workspace.ID, string) (*CredentialAuth, error)
	Archive(context.Context, workspace.ID, string, string) (*CredentialMetadata, error)
	Delete(context.Context, workspace.ID, string, string) (*DeleteResult, error)
}

type MCPOAuthValidator interface {
	Validate(context.Context, MCPOAuthValidationInput) (MCPOAuthValidationResult, error)
}

type ServiceOption func(*Service)

type Service struct {
	vaults            VaultStoreBackend
	credentials       CredentialStoreBackend
	mcpOAuthValidator MCPOAuthValidator
	endpoints         *providerendpoint.Live
}

func NewService(vaults VaultStoreBackend, credentials CredentialStoreBackend, opts ...ServiceOption) *Service {
	service := &Service{
		vaults:            vaults,
		credentials:       credentials,
		mcpOAuthValidator: HTTPMCPOAuthValidator{},
	}
	for _, opt := range opts {
		opt(service)
	}
	return service
}

func WithEndpoints(endpoints *providerendpoint.Live) ServiceOption {
	return func(service *Service) { service.endpoints = endpoints }
}

func WithMCPOAuthValidator(validator MCPOAuthValidator) ServiceOption {
	return func(service *Service) {
		if validator != nil {
			service.mcpOAuthValidator = validator
		}
	}
}

func (s *Service) CreateVault(ctx context.Context, ws workspace.ID, request CreateVaultRequest) (*Vault, error) {
	return s.vaults.Create(ctx, ws, request)
}

func (s *Service) GetVault(ctx context.Context, ws workspace.ID, vaultID string) (*Vault, error) {
	return s.vaults.Get(ctx, ws, vaultID)
}

func (s *Service) ListVaults(ctx context.Context, ws workspace.ID, options ListOptions) (VaultListResult, error) {
	return s.vaults.List(ctx, ws, options)
}

func (s *Service) UpdateVault(ctx context.Context, ws workspace.ID, vaultID string, patch VaultPatch) (*Vault, error) {
	return s.vaults.Update(ctx, ws, vaultID, patch)
}

func (s *Service) ArchiveVault(ctx context.Context, ws workspace.ID, vaultID string) (*Vault, error) {
	return s.vaults.Archive(ctx, ws, vaultID)
}

func (s *Service) DeleteVault(ctx context.Context, ws workspace.ID, vaultID string) (*DeleteResult, error) {
	return s.vaults.Delete(ctx, ws, vaultID)
}

func (s *Service) CreateCredential(ctx context.Context, ws workspace.ID, vaultID string, request CreateCredentialRequest) (*CredentialMetadata, error) {
	if err := s.validateLiveVault(ctx, ws, vaultID); err != nil {
		return nil, err
	}
	if request.Auth.Type == credentialAuthTypeProviderAPIKey && (request.Auth.EndpointID == "" || request.Auth.EndpointID == request.Auth.ProviderID) {
		request.Auth.EndpointID = ""
		if standard, ok := providerendpoint.Standard(request.Auth.ProviderID, string(ws)); ok {
			request.Auth.EndpointID, request.Auth.EndpointBinding = standard.EndpointID, &standard
		}
	} else if endpoint := request.Auth.EndpointID; endpoint != "" {
		binding, ok := s.endpoints.Endpoints().Bind(endpoint, request.Auth.ProviderID, string(ws), request.Metadata)
		if !ok {
			return nil, &ValidationError{Message: "auth.endpoint_id names no endpoint this credential may be bound to"}
		}
		request.Auth.EndpointBinding = &binding
	}
	return s.credentials.Create(ctx, ws, vaultID, request)
}

func (s *Service) GetCredential(ctx context.Context, ws workspace.ID, vaultID string, credentialID string) (*CredentialMetadata, error) {
	return s.credentials.GetMetadata(ctx, ws, vaultID, credentialID)
}

// EndpointBinding is nil for a key of its provider's own endpoint.
func (s *Service) EndpointBinding(ctx context.Context, ws workspace.ID, credentialID string) (*providerendpoint.Binding, error) {
	auth, err := s.credentials.DecryptCredential(ctx, ws, credentialID)
	if err != nil {
		return nil, err
	}
	return auth.EndpointBinding, nil
}

func (s *Service) WithCompatibleModels(ctx context.Context, ws workspace.ID, credentials ...*CredentialMetadata) error {
	for _, credential := range credentials {
		if credential.Auth.Type != credentialAuthTypeProviderAPIKey {
			continue
		}
		models := []string{}
		binding, err := s.EndpointBinding(ctx, ws, credential.ID)
		var unavailable *ValidationError
		switch {
		case errors.As(err, &unavailable):
		case err != nil:
			return err
		case binding != nil:
			models = s.endpoints.Endpoints().CompatibleModels(*binding, credential.Auth.ProviderID)
		default:
			models = agent.ProviderModels(credential.Auth.ProviderID)
		}
		credential.Auth.CompatibleModels = &models
	}
	return nil
}

func (s *Service) ListCredentials(ctx context.Context, ws workspace.ID, vaultID string, options ListOptions) (CredentialListResult, error) {
	if err := s.validateVaultExists(ctx, ws, vaultID); err != nil {
		return CredentialListResult{}, err
	}
	return s.credentials.List(ctx, ws, vaultID, options)
}

func (s *Service) UpdateCredential(ctx context.Context, ws workspace.ID, vaultID string, credentialID string, patch CredentialPatch) (*CredentialMetadata, error) {
	return s.credentials.Update(ctx, ws, vaultID, credentialID, patch)
}

func (s *Service) ValidateMCPOAuthCredential(ctx context.Context, ws workspace.ID, vaultID string, credentialID string) (*CredentialValidation, error) {
	var validation *CredentialValidation
	_, err := s.credentials.UpdateWithLockedCredential(ctx, ws, vaultID, credentialID, func(current CredentialAuth) (*CredentialPatch, error) {
		if current.Type != credentialAuthTypeMCPOAuth {
			return nil, &ValidationError{Message: "credential auth.type must be mcp_oauth"}
		}
		if current.MCPServerURL == "" || current.AccessToken == "" {
			return nil, &ValidationError{Message: "credential secret is not available"}
		}
		result, err := s.mcpOAuthValidator.Validate(ctx, MCPOAuthValidationInput{
			Credential: CredentialMetadata{ID: credentialID, Type: "vault_credential", VaultID: vaultID},
			Auth:       current,
		})
		if err != nil {
			return nil, err
		}
		if result.Validation == nil {
			return nil, &ValidationError{Message: "credential validation result is required"}
		}
		validation = result.Validation
		if result.RefreshedAuth == nil {
			return nil, nil
		}
		return credentialRefreshPatch(*result.RefreshedAuth)
	})
	if err != nil {
		return nil, err
	}
	return validation, nil
}

func (s *Service) ArchiveCredential(ctx context.Context, ws workspace.ID, vaultID string, credentialID string) (*CredentialMetadata, error) {
	return s.credentials.Archive(ctx, ws, vaultID, credentialID)
}

func (s *Service) DeleteCredential(ctx context.Context, ws workspace.ID, vaultID string, credentialID string) (*DeleteResult, error) {
	return s.credentials.Delete(ctx, ws, vaultID, credentialID)
}

func (s *Service) ValidateVaultReferences(ctx context.Context, ws workspace.ID, vaultIDs []string) error {
	for _, vaultID := range vaultIDs {
		if err := s.validateLiveVault(ctx, ws, vaultID); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) validateVaultExists(ctx context.Context, ws workspace.ID, vaultID string) error {
	_, err := s.vaults.Get(ctx, ws, vaultID)
	return err
}

func (s *Service) validateLiveVault(ctx context.Context, ws workspace.ID, vaultID string) error {
	v, err := s.vaults.Get(ctx, ws, vaultID)
	if err != nil {
		return err
	}
	if v.ArchivedAt != nil {
		return &ValidationError{Message: "vault is archived"}
	}
	return nil
}
