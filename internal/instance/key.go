package instance

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"log/slog"
)

const KeyPrefix = "tetral_ck_" //nolint:gosec

const KeyLength = len(KeyPrefix) + 43

const keySecretBytes = 32

type ConnectionKey struct {
	plaintext string
	digest    [sha256.Size]byte
}

func GenerateKey() ConnectionKey {
	var secret [keySecretBytes]byte
	_, _ = rand.Read(secret[:])
	plaintext := KeyPrefix + base64.RawURLEncoding.EncodeToString(secret[:])
	return ConnectionKey{plaintext: plaintext, digest: sha256.Sum256([]byte(plaintext))}
}

func (k ConnectionKey) Reveal() string { return k.plaintext }

func (k ConnectionKey) Digest() []byte { return append([]byte(nil), k.digest[:]...) }

func (ConnectionKey) String() string       { return "[connection key]" }
func (ConnectionKey) GoString() string     { return "[connection key]" }
func (ConnectionKey) LogValue() slog.Value { return slog.StringValue("[connection key]") }
