package auth

import "time"

type FederationRule struct {
	ID             string   `json:"id"`
	OrganizationID string   `json:"organization_id"`
	Issuer         string   `json:"issuer"`
	Audience       string   `json:"audience"`
	DiscoveryURL   string   `json:"discovery_url,omitempty"`
	JWKSURL        string   `json:"jwks_url,omitempty"`
	AllowedOrigins []string `json:"allowed_origins,omitempty"`
	AllowedCIDRs   []string `json:"allowed_cidrs,omitempty"`
	TrustedCAPEM   string   `json:"trusted_ca_pem,omitempty"`
	Algorithm      string   `json:"algorithm"`
	Enabled        bool     `json:"enabled"`
	Revision       int64    `json:"revision,omitempty"`
}

type VerifiedAssertion struct {
	ruleID       string
	ruleRevision int64
	issuer       string
	subject      string
	expiresAt    time.Time
}

func (p VerifiedAssertion) RuleID() string       { return p.ruleID }
func (p VerifiedAssertion) RuleRevision() int64  { return p.ruleRevision }
func (p VerifiedAssertion) Issuer() string       { return p.issuer }
func (p VerifiedAssertion) Subject() string      { return p.subject }
func (p VerifiedAssertion) ExpiresAt() time.Time { return p.expiresAt }

type UnavailableError struct{ cause error }

func Unavailable(cause error) *UnavailableError { return &UnavailableError{cause: cause} }

func (*UnavailableError) Error() string { return "authentication unavailable" }

func (e *UnavailableError) RecordedCause() error { return e.cause }
