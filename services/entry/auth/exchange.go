package tetralauth

import (
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/clientip"
	"github.com/tetral-ai/tetral/internal/ratelimit"
)

type ExchangeLimits struct {
	BodyBytes                int
	ConcurrentRequests       int
	RequestsPerMinute        int
	SourceConcurrentRequests int
	SourceRequestsPerMinute  int
	BodyReadTimeout          time.Duration
}

func DefaultExchangeLimits() ExchangeLimits {
	return ExchangeLimits{BodyBytes: 32 * 1024, ConcurrentRequests: 32, RequestsPerMinute: 600, SourceConcurrentRequests: 8, SourceRequestsPerMinute: 60, BodyReadTimeout: 5 * time.Second}
}
func (l ExchangeLimits) Validate() error {
	if l.BodyBytes < 1024 || l.BodyBytes > 64*1024 || l.ConcurrentRequests < 1 || l.ConcurrentRequests > 32 || l.RequestsPerMinute < 1 || l.RequestsPerMinute > 6000 ||
		l.SourceConcurrentRequests < 1 || l.SourceConcurrentRequests > 32 || l.SourceRequestsPerMinute < 1 || l.SourceRequestsPerMinute > 6000 ||
		l.BodyReadTimeout < 100*time.Millisecond || l.BodyReadTimeout > 5*time.Second {
		return &auth.ValidationError{Message: "invalid token exchange limits"}
	}
	return nil
}

func (l ExchangeLimits) limiter() *ratelimit.Limiter {
	return ratelimit.New(
		ratelimit.Budget{PerMinute: l.RequestsPerMinute, Concurrent: l.ConcurrentRequests},
		ratelimit.Budget{PerMinute: l.SourceRequestsPerMinute, Concurrent: l.SourceConcurrentRequests},
	)
}

//nolint:gosec
const jwtBearerGrant = "urn:ietf:params:oauth:grant-type:jwt-bearer"

type exchangeRequest struct {
	GrantType        string `json:"grant_type"`
	Assertion        string `json:"assertion"`
	FederationRuleID string `json:"federation_rule_id"`
	OrganizationID   string `json:"organization_id"`
	WorkspaceID      string `json:"workspace_id,omitempty"`
	ServiceAccountID string `json:"service_account_id,omitempty"`
}

type exchangeHandler struct{ cfg RouterConfig }

func (h *exchangeHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) { h.cfg.exchange(w, r) }
func (cfg RouterConfig) exchange(w http.ResponseWriter, r *http.Request) {
	stage := "input"
	facts := auth.AuditEvent{}
	deny := func(err error) {
		decisionStage := stage
		var rate exchangeRateError
		if errors.As(err, &rate) {
			decisionStage = "limiter"
		}
		auth.RecordDecision(r.Context(), decisionStage, err, facts)
		writeAuthError(w, r, err)
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Pragma", "no-cache")
	controller := http.NewResponseController(w)
	if err := controller.SetReadDeadline(time.Now().Add(cfg.ExchangeLimits.BodyReadTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		deny(auth.Unavailable(err))
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, int64(cfg.ExchangeLimits.BodyBytes))
	release, admitted := cfg.exchangeLimiter.Acquire(clientip.Key(cfg.ClientIP.Of(r)))
	defer func() {
		_ = r.Body.Close()
		if admitted {
			release()
			_ = controller.SetReadDeadline(time.Time{})
		}
	}()

	if !admitted {
		w.Header().Set("Connection", "close")
		_ = controller.SetReadDeadline(time.Now())
		w.Header().Set("Retry-After", "60")
		deny(exchangeRateError{})
		return
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		deny(&auth.ValidationError{Message: "token exchange requires application/json"})
		return
	}
	input, err := io.ReadAll(r.Body)
	if err != nil {
		var large *http.MaxBytesError
		if errors.As(err, &large) {
			deny(requestTooLargeError{message: "request body too large"})
		} else {
			deny(&auth.ValidationError{Message: "invalid token exchange body"})
		}
		return
	}
	var request exchangeRequest
	trimmed := strings.TrimSpace(string(input))
	if len(trimmed) == 0 || trimmed[0] != '{' || auth.DecodeStrictJSON(input, &request) != nil || request.GrantType != jwtBearerGrant || request.Assertion == "" || len(request.Assertion) > auth.MaxAssertionBytes || !exchangeSelector(request.FederationRuleID) || !exchangeSelector(request.OrganizationID) || request.WorkspaceID != "" && !exchangeSelector(request.WorkspaceID) || request.ServiceAccountID != "" && !exchangeSelector(request.ServiceAccountID) {
		deny(&auth.ValidationError{Message: "invalid token exchange request"})
		return
	}
	if r.URL.RawQuery != "" {
		deny(&auth.ValidationError{Message: "the token exchange takes no query parameter"})
		return
	}
	if cfg.Resolver == nil || cfg.AssertionVerifier == nil {
		deny(auth.Unavailable(errors.New("the token exchange has no resolver or assertion verifier")))
		return
	}
	stage = "rule"
	rule, err := cfg.Resolver.LoadFederationRule(r.Context(), request.FederationRuleID, request.OrganizationID)
	if err != nil {
		deny(auth.ExchangeError(err))
		return
	}
	stage = "assertion"
	facts.RuleRevision = rule.Revision
	proof, err := cfg.AssertionVerifier.Verify(r.Context(), rule, request.Assertion)
	if err != nil {
		deny(auth.ExchangeError(err))
		return
	}
	token, err := cfg.Resolver.Issue(r.Context(), proof, auth.ExchangeSelectors{WorkspaceID: request.WorkspaceID, ServiceAccountID: request.ServiceAccountID})
	if err != nil {
		writeAuthError(w, r, auth.ExchangeError(err))
		return
	}
	writeAuthJSON(w, r, http.StatusOK, token)
}
func exchangeSelector(value string) bool {
	return value != "" && len(value) <= 128 && !strings.ContainsAny(value, "\x00\r\n")
}

type exchangeRateError struct{}

func (exchangeRateError) Error() string { return "token exchange rate exceeded" }
