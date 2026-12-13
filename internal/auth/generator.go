package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"io"
)

const TokenPrefix = "tetral_sk_" //nolint:gosec

const TokenSecretBytes = 32

const keyPrefixLength = 16

func GenerateAPIKey() (string, error) {
	return GenerateAPIKeyWithReader(rand.Reader)
}

func GenerateAPIKeyWithReader(reader io.Reader) (string, error) {
	if reader == nil {
		return "", &GeneratorError{Reason: "nil random reader"}
	}
	var raw [TokenSecretBytes]byte
	n, err := io.ReadFull(reader, raw[:])
	if err != nil {
		return "", &GeneratorError{Reason: "random read failed"}
	}
	if n != TokenSecretBytes {
		return "", &GeneratorError{Reason: "short random read"}
	}
	encoded := base64.RawURLEncoding.EncodeToString(raw[:])
	return TokenPrefix + encoded, nil
}

func DigestAPIKey(rawToken string) []byte {
	sum := sha256.Sum256([]byte(rawToken))
	return sum[:]
}

func KeyPrefixFor(rawToken string) string {
	if len(rawToken) <= keyPrefixLength {
		return rawToken
	}
	return rawToken[:keyPrefixLength]
}
