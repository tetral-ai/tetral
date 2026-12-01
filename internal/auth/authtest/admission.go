package authtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"strings"
	"sync"

	"github.com/tetral-ai/tetral/internal/auth"
)

type Admission struct {
	mu         sync.Mutex
	principals map[string]auth.Principal
}

func New() *Admission { return &Admission{principals: map[string]auth.Principal{}} }

func (a *Admission) Token(principal auth.Principal) string {
	var raw [16]byte
	_, _ = rand.Read(raw[:])
	token := "test_" + hex.EncodeToString(raw[:])
	a.mu.Lock()
	defer a.mu.Unlock()
	a.principals[token] = principal
	return token
}

func (a *Admission) AuthenticateRequest(_ context.Context, r auth.CredentialRequest) (auth.Principal, error) {
	return a.lookup(r)
}

func (a *Admission) AuthenticateConnection(_ context.Context, r auth.CredentialRequest) (auth.Principal, error) {
	return a.lookup(r)
}

func (a *Admission) lookup(r auth.CredentialRequest) (auth.Principal, error) {
	token := r.APIKey
	if token == "" {
		token = strings.TrimPrefix(r.Authorization, "Bearer ")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	principal, ok := a.principals[token]
	if !ok {
		return auth.Principal{}, &auth.AuthenticationError{Message: "invalid credentials"}
	}
	return principal, nil
}
