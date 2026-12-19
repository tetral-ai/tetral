package vault

import (
	"encoding/json"
	"time"

	"github.com/tetral-ai/tetral/internal/providerendpoint"
)

const (
	credentialAuthTypeMCPOAuth       = "mcp_oauth" //nolint:gosec
	credentialAuthTypeStaticBearer   = "static_bearer"
	credentialAuthTypeProviderAPIKey = "provider_api_key"
	credentialAuthTypeProviderOAuth  = "provider_oauth" //nolint:gosec
)

func unsupportedCredentialAuthTypeError() *ValidationError {
	return &ValidationError{Message: "auth.type must be mcp_oauth, static_bearer, provider_api_key, or provider_oauth"}
}

type StringMap map[string]string

func (m StringMap) MarshalJSON() ([]byte, error) {
	if m == nil {
		return []byte("{}"), nil
	}
	type alias map[string]string
	return json.Marshal(alias(m))
}

type Vault struct {
	ID          string     `json:"id"`
	Type        string     `json:"type"`
	DisplayName string     `json:"display_name"`
	Metadata    StringMap  `json:"metadata"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
	ArchivedAt  *time.Time `json:"archived_at"`

	storageSequence int64
}

type Credential struct {
	ID          string               `json:"id"`
	Type        string               `json:"type"`
	VaultID     string               `json:"vault_id"`
	DisplayName string               `json:"display_name"`
	Metadata    StringMap            `json:"metadata"`
	Auth        CredentialAuthPublic `json:"auth"`
	CreatedAt   time.Time            `json:"created_at"`
	UpdatedAt   time.Time            `json:"updated_at"`
	ArchivedAt  *time.Time           `json:"archived_at"`

	storageSequence int64
}

type CredentialMetadata = Credential

type CredentialAuth struct {
	Type         string                  `json:"type"`
	MCPServerURL string                  `json:"mcp_server_url,omitempty"`
	ProviderID   string                  `json:"provider_id,omitempty"`
	AccessMode   string                  `json:"access_mode,omitempty"`
	AccessToken  string                  `json:"access_token,omitempty"`
	RefreshToken string                  `json:"refresh_token,omitempty"`
	ExpiresAt    string                  `json:"expires_at,omitempty"`
	AccountID    string                  `json:"account_id,omitempty"`
	Refresh      *CredentialOAuthRefresh `json:"refresh,omitempty"`
	Token        string                  `json:"token,omitempty"`
	EndpointID   string                  `json:"endpoint_id,omitempty"`
	// Set only for a key bound to an operator's endpoint, whose key is stored
	// as endpoint_token so that no Gateway unaware of bindings sends it.
	EndpointBinding *providerendpoint.Binding `json:"endpoint_binding,omitempty"`
}

type storedCredentialAuth CredentialAuth

type boundCredentialAuth struct {
	storedCredentialAuth
	EndpointToken string `json:"endpoint_token,omitempty"`
}

func (a CredentialAuth) MarshalJSON() ([]byte, error) {
	if a.EndpointBinding == nil {
		return json.Marshal(storedCredentialAuth(a)) //nolint:gosec
	}
	stored := boundCredentialAuth{storedCredentialAuth(a), a.Token}
	stored.Token = ""
	return json.Marshal(stored)
}

func (a *CredentialAuth) UnmarshalJSON(data []byte) error {
	var stored boundCredentialAuth
	if err := json.Unmarshal(data, &stored); err != nil {
		return err
	}
	*a = CredentialAuth(stored.storedCredentialAuth)
	if a.EndpointBinding != nil {
		a.Token = stored.EndpointToken
	}
	return nil
}

type CredentialOAuthRefresh struct {
	RefreshToken      string                       `json:"refresh_token"`
	ClientID          string                       `json:"client_id"`
	TokenEndpoint     string                       `json:"token_endpoint"`
	Scope             string                       `json:"scope,omitempty"`
	Resource          string                       `json:"resource,omitempty"`
	TokenEndpointAuth *CredentialTokenEndpointAuth `json:"token_endpoint_auth"`
}

type CredentialTokenEndpointAuth struct {
	Type         string `json:"type"`
	ClientSecret string `json:"client_secret,omitempty"`
}

type CredentialAuthPublic struct {
	Type             string                        `json:"type"`
	MCPServerURL     string                        `json:"mcp_server_url,omitempty"`
	ProviderID       string                        `json:"provider_id,omitempty"`
	AccessMode       string                        `json:"access_mode,omitempty"`
	ExpiresAt        string                        `json:"expires_at,omitempty"`
	AccountID        string                        `json:"account_id,omitempty"`
	Refresh          *CredentialOAuthRefreshPublic `json:"refresh,omitempty"`
	HasRefreshToken  *bool                         `json:"has_refresh_token,omitempty"`
	EndpointID       string                        `json:"endpoint_id,omitempty"`
	CompatibleModels *[]string                     `json:"compatible_models,omitempty"`
}

type CredentialOAuthRefreshPublic struct {
	ClientID          string                            `json:"client_id"`
	TokenEndpoint     string                            `json:"token_endpoint"`
	Scope             string                            `json:"scope,omitempty"`
	Resource          string                            `json:"resource,omitempty"`
	TokenEndpointAuth CredentialTokenEndpointAuthPublic `json:"token_endpoint_auth"`
}

type CredentialTokenEndpointAuthPublic struct {
	Type string `json:"type"`
}

type CreateVaultRequest struct {
	DisplayName string    `json:"display_name"`
	Metadata    StringMap `json:"metadata,omitempty"`
}

type VaultPatch struct {
	raw map[string]json.RawMessage
}

type CreateCredentialRequest struct {
	DisplayName string         `json:"display_name,omitempty"`
	Metadata    StringMap      `json:"metadata,omitempty"`
	Auth        CredentialAuth `json:"auth"`
}

type CredentialPatch struct {
	raw  map[string]json.RawMessage
	Auth *CredentialAuth
}

type DeleteResult struct {
	ID   string `json:"id"`
	Type string `json:"type"`
}

type ListOptions struct {
	Limit           int    `json:"limit"`
	Page            string `json:"page"`
	IncludeArchived bool   `json:"include_archived"`
}

type VaultListResult struct {
	Data     []*Vault `json:"data"`
	NextPage *string  `json:"next_page"`
}

type CredentialListResult struct {
	Data     []*Credential `json:"data"`
	NextPage *string       `json:"next_page"`
}

type CredentialValidation struct {
	Type            string                     `json:"type"`
	CredentialID    string                     `json:"credential_id"`
	VaultID         string                     `json:"vault_id"`
	Status          string                     `json:"status"`
	ValidatedAt     time.Time                  `json:"validated_at"`
	HasRefreshToken bool                       `json:"has_refresh_token"`
	Refresh         *CredentialValidationCheck `json:"refresh"`
	MCPProbe        *CredentialValidationCheck `json:"mcp_probe"`
}

type CredentialValidationCheck struct {
	Status       string                            `json:"status,omitempty"`
	Method       string                            `json:"method,omitempty"`
	HTTPResponse *CredentialValidationHTTPResponse `json:"http_response"`

	ErrorKind  string `json:"-"`
	HTTPStatus int    `json:"-"`
}

type CredentialValidationHTTPResponse struct {
	StatusCode    int    `json:"status_code"`
	ContentType   string `json:"content_type"`
	Body          string `json:"body"`
	BodyTruncated bool   `json:"body_truncated"`
}

type NotFoundError struct {
	Message string
}

func (e *NotFoundError) Error() string { return e.Message }

type PermissionError struct {
	Message string
}

func (e *PermissionError) Error() string { return e.Message }

type ValidationError struct {
	Message string
}

func (e *ValidationError) Error() string { return e.Message }

type ConflictError struct {
	Message        string
	InvalidRequest bool
}

func (e *ConflictError) Error() string { return e.Message }
