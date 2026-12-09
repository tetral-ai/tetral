package auth

import (
	"context"
	"slices"
	"strings"

	"github.com/tetral-ai/tetral/internal/workspace"
)

type Principal struct {
	Workspace  workspace.Workspace
	APIKeyID   string
	Identity   *Identity
	Credential Credential
	Authority  Authority
}

type Identity struct {
	ID   string `json:"id"`
	Kind string `json:"kind"`
}

type Credential struct {
	ID   string `json:"id"`
	Kind string `json:"kind"`
}

type Authority struct {
	Kind             string            `json:"kind"`
	RuleID           string            `json:"rule_id,omitempty"`
	IdentityID       string            `json:"identity_id,omitempty"`
	GrantID          string            `json:"grant_id,omitempty"`
	RuleRevision     int64             `json:"rule_revision,omitempty"`
	IdentityRevision int64             `json:"identity_revision,omitempty"`
	GrantRevision    int64             `json:"grant_revision,omitempty"`
	PolicyVersion    int64             `json:"policy_version"`
	Operations       []Operation       `json:"operations"`
	Scope            ResourceReference `json:"scope"`
}

type ResourceReference struct {
	WorkspaceID workspace.ID `json:"workspace_id"`
	Type        string       `json:"type,omitempty"`
	ID          string       `json:"id,omitempty"`
}

const (
	CredentialAPIKey            = "api_key"
	CredentialAccessToken       = "access_token"
	CredentialConnectionKey     = "connection_key"
	CredentialOperatorKey       = "operator_key"
	IdentityHuman               = "human"
	IdentityService             = "service"
	AuthorityIndependentKey     = "independent_key"
	AuthorityIdentityGrant      = "identity_grant"
	AuthorityInstanceConnection = "instance_connection"
	AuthorityOperator           = "operator"
	OperatorCredentialID        = "operator"
	scopeOperator               = "operator"
)

func IndependentKeyPrincipal(ws workspace.Workspace, keyID string) Principal {
	return Principal{Workspace: ws, APIKeyID: keyID, Credential: Credential{ID: keyID, Kind: CredentialAPIKey}, Authority: Authority{
		Kind: AuthorityIndependentKey, PolicyVersion: PolicyVersion, Operations: RegisteredOperations(), Scope: ResourceReference{WorkspaceID: ws.ID, Type: "workspace"},
	}}
}

func ConnectionKeyPrincipal(ws workspace.Workspace, instanceID, credentialID string) Principal {
	return Principal{Workspace: ws, Credential: Credential{ID: credentialID, Kind: CredentialConnectionKey}, Authority: Authority{
		Kind: AuthorityInstanceConnection, PolicyVersion: PolicyVersion, Operations: []Operation{OperationClientConnect}, Scope: ResourceReference{WorkspaceID: ws.ID, Type: "instance", ID: instanceID},
	}}
}

func OperatorPrincipal() Principal {
	return Principal{Credential: Credential{ID: OperatorCredentialID, Kind: CredentialOperatorKey}, Authority: Authority{
		Kind: AuthorityOperator, PolicyVersion: PolicyVersion, Operations: OperatorOperations(), Scope: ResourceReference{Type: scopeOperator},
	}}
}

func OperatorWorkspacePrincipal(ws workspace.Workspace) Principal {
	return Principal{Workspace: ws, Credential: Credential{ID: OperatorCredentialID, Kind: CredentialOperatorKey}, Authority: Authority{
		Kind: AuthorityOperator, PolicyVersion: PolicyVersion, Operations: RegisteredOperations(), Scope: ResourceReference{WorkspaceID: ws.ID, Type: "workspace"},
	}}
}

func (p Principal) validateOperator() error {
	if p.Credential.ID != OperatorCredentialID || p.APIKeyID != "" || p.Identity != nil || p.Authority.Kind != AuthorityOperator || p.Authority.PolicyVersion != PolicyVersion || p.Authority.Scope.ID != "" ||
		p.Authority.RuleID != "" || p.Authority.IdentityID != "" || p.Authority.GrantID != "" || p.Authority.RuleRevision != 0 || p.Authority.IdentityRevision != 0 || p.Authority.GrantRevision != 0 {
		return &AuthenticationError{Message: "invalid internal principal"}
	}
	switch {
	case p.Authority.Scope.Type == scopeOperator && p.Workspace == (workspace.Workspace{}) && p.Authority.Scope.WorkspaceID == "" && exactOperations(p.Authority.Operations, operatorOperations):
		return nil
	case p.Authority.Scope.Type == "workspace" && boundedIdentity(string(p.Workspace.ID)) && p.Authority.Scope.WorkspaceID == p.Workspace.ID && exactOperations(p.Authority.Operations, registeredOperations):
		return nil
	}
	return &AuthenticationError{Message: "invalid internal principal"}
}

func exactOperations(got, want []Operation) bool {
	seen := make(map[Operation]bool, len(got))
	for _, op := range got {
		if seen[op] || !slices.Contains(want, op) {
			return false
		}
		seen[op] = true
	}
	return len(got) == len(want)
}

func boundedIdentity(value string) bool {
	return value != "" && len(value) <= 128 && !strings.ContainsAny(value, "\x00\r\n")
}

func (p Principal) Validate() error {
	invalid := func() error { return &AuthenticationError{Message: "invalid internal principal"} }
	if p.Credential.Kind == CredentialOperatorKey {
		return p.validateOperator()
	}
	if !boundedIdentity(string(p.Workspace.ID)) || !boundedIdentity(p.Credential.ID) || p.Authority.Scope.WorkspaceID != p.Workspace.ID || p.Authority.PolicyVersion != PolicyVersion {
		return invalid()
	}
	if p.Credential.Kind == CredentialConnectionKey {
		if p.APIKeyID != "" || p.Identity != nil || p.Authority.Kind != AuthorityInstanceConnection || p.Authority.Scope.Type != "instance" || !boundedIdentity(p.Authority.Scope.ID) || p.Authority.RuleID != "" || p.Authority.IdentityID != "" || p.Authority.GrantID != "" || p.Authority.RuleRevision != 0 || p.Authority.IdentityRevision != 0 || p.Authority.GrantRevision != 0 || len(p.Authority.Operations) != 1 || p.Authority.Operations[0] != OperationClientConnect {
			return invalid()
		}
		return nil
	}
	if p.Authority.Scope.Type != "workspace" || p.Authority.Scope.ID != "" {
		return invalid()
	}
	switch p.Credential.Kind {
	case CredentialAPIKey:
		if p.APIKeyID != p.Credential.ID {
			return invalid()
		}
	case CredentialAccessToken:
		if p.APIKeyID != "" || p.Authority.Kind != AuthorityIdentityGrant {
			return invalid()
		}
	default:
		return invalid()
	}
	switch p.Authority.Kind {
	case AuthorityIndependentKey:
		if p.Credential.Kind != CredentialAPIKey || p.Identity != nil || p.Authority.RuleID != "" || p.Authority.IdentityID != "" || p.Authority.GrantID != "" || p.Authority.RuleRevision != 0 || p.Authority.IdentityRevision != 0 || p.Authority.GrantRevision != 0 {
			return invalid()
		}
	case AuthorityIdentityGrant:
		if p.Identity == nil || !boundedIdentity(p.Identity.ID) || (p.Identity.Kind != IdentityHuman && p.Identity.Kind != IdentityService) || p.Authority.IdentityID != p.Identity.ID || !boundedIdentity(p.Authority.RuleID) || !boundedIdentity(p.Authority.GrantID) || p.Authority.RuleRevision <= 0 || p.Authority.IdentityRevision <= 0 || p.Authority.GrantRevision <= 0 {
			return invalid()
		}
	default:
		return invalid()
	}
	if len(p.Authority.Operations) == 0 || len(p.Authority.Operations) > len(registeredOperations) {
		return invalid()
	}
	seen := make(map[Operation]bool, len(p.Authority.Operations))
	for _, op := range p.Authority.Operations {
		if !IsRegisteredOperation(op) || seen[op] {
			return invalid()
		}
		seen[op] = true
	}
	return nil
}

type PermissionError struct{}

func (*PermissionError) Error() string { return "permission denied" }

func Authorize(p Principal, operation Operation, resource ResourceReference) error {
	if err := p.Validate(); err != nil {
		return err
	}
	if p.Credential.Kind == CredentialConnectionKey {
		return &AuthenticationError{Message: "connection keys authenticate only client connection routes"}
	}
	if p.Authority.Scope.Type == scopeOperator {
		if !IsOperatorOperation(operation) || !slices.Contains(p.Authority.Operations, operation) || resource != p.Authority.Scope {
			return &PermissionError{}
		}
		return nil
	}
	if !IsRegisteredOperation(operation) || !slices.Contains(p.Authority.Operations, operation) || resource.WorkspaceID != p.Authority.Scope.WorkspaceID || !validResourceReference(resource) {
		return &PermissionError{}
	}
	return nil
}

func validResourceReference(resource ResourceReference) bool {
	if !boundedIdentity(string(resource.WorkspaceID)) {
		return false
	}
	switch resource.Type {
	case "workspace":
		return resource.ID == ""
	case "session", "thread", "agent", "agent_version", "vault", "credential", "model", "api_key", "drive", "drive_version":
		return boundedIdentity(resource.ID)
	default:
		return false
	}
}

type principalContextKey struct{}

func WithPrincipal(ctx context.Context, principal Principal) context.Context {
	return context.WithValue(ctx, principalContextKey{}, principal)
}

func PrincipalFromContext(ctx context.Context) (Principal, bool) {
	principal, ok := ctx.Value(principalContextKey{}).(Principal)
	return principal, ok
}
