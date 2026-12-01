package roletoken

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"strings"
)

type Role string

const (
	RoleAPI             Role = "api"
	RoleAuth            Role = "auth"
	RoleBridge          Role = "bridge"
	RoleCleanup         Role = "cleanup"
	RoleComputerHub     Role = "computer-hub"
	RoleEntry           Role = "entry"
	RoleEventStream     Role = "event-stream"
	RoleJobRunner       Role = "job-runner"
	RoleQueue           Role = "queue"
	RoleRuntime         Role = "runtime"
	RoleProviderGateway Role = "provider-gateway"
	RoleMCPConnector    Role = "mcp-connector"
)

const (
	EnvPublicKey = "TETRAL_ROLE_PUBLIC_KEY"
	EnvToken     = "TETRAL_ROLE_TOKEN" //nolint:gosec
	prefix       = "tetral-role"
)

var ErrInvalid = errors.New("role token is invalid")

func Roles() []Role {
	return []Role{RoleAPI, RoleAuth, RoleBridge, RoleCleanup, RoleComputerHub, RoleEntry, RoleEventStream, RoleJobRunner, RoleQueue, RoleRuntime, RoleProviderGateway, RoleMCPConnector}
}

func (r Role) Known() bool {
	for _, known := range Roles() {
		if r == known {
			return true
		}
	}
	return false
}

func GenerateKey() (ed25519.PublicKey, ed25519.PrivateKey, error) {
	return ed25519.GenerateKey(rand.Reader)
}

func EncodePublicKey(key ed25519.PublicKey) string {
	return base64.RawURLEncoding.EncodeToString(key)
}

func EncodePrivateKey(key ed25519.PrivateKey) string {
	return base64.RawURLEncoding.EncodeToString(key.Seed())
}

func ParsePublicKey(encoded string) (ed25519.PublicKey, error) {
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimSpace(encoded))
	if err != nil || len(raw) != ed25519.PublicKeySize {
		return nil, errors.New("role public key is invalid")
	}
	return ed25519.PublicKey(raw), nil
}

func ParsePrivateKey(encoded string) (ed25519.PrivateKey, error) {
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimSpace(encoded))
	if err != nil || len(raw) != ed25519.SeedSize {
		return nil, errors.New("role private key is invalid")
	}
	return ed25519.NewKeyFromSeed(raw), nil
}

func Sign(key ed25519.PrivateKey, role Role) (string, error) {
	if !role.Known() {
		return "", errors.New("role is unknown")
	}
	signed := prefix + "." + base64.RawURLEncoding.EncodeToString([]byte(role))
	return signed + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(key, []byte(signed))), nil
}

type Verifier struct {
	key ed25519.PublicKey
}

func NewVerifier(key ed25519.PublicKey) (Verifier, error) {
	if len(key) != ed25519.PublicKeySize {
		return Verifier{}, errors.New("role public key is invalid")
	}
	return Verifier{key: key}, nil
}

func (v Verifier) Verify(token string) (Role, error) {
	if len(v.key) != ed25519.PublicKeySize || len(token) > 512 {
		return "", ErrInvalid
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[0] != prefix {
		return "", ErrInvalid
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(signature) != ed25519.SignatureSize {
		return "", ErrInvalid
	}
	if !ed25519.Verify(v.key, []byte(parts[0]+"."+parts[1]), signature) {
		return "", ErrInvalid
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return "", ErrInvalid
	}
	role := Role(raw)
	if !role.Known() {
		return "", ErrInvalid
	}
	return role, nil
}
