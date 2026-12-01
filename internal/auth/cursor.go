package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
)

const maxCursorBytes = 4096

type CursorSigner struct{ key []byte }

func NewCursorSigner(key []byte) (*CursorSigner, error) {
	if len(key) < 32 {
		return nil, errors.New("a cursor key of at least 32 bytes is required")
	}
	return &CursorSigner{key: append([]byte(nil), key...)}, nil
}

func (s *CursorSigner) Sign(payload any) (string, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	encoded := base64.RawURLEncoding.EncodeToString(body)
	return encoded + "." + base64.RawURLEncoding.EncodeToString(s.mac(encoded)), nil
}

func (s *CursorSigner) Verify(token string, payload any) error {
	invalid := &ValidationError{Message: "invalid page cursor"}
	encoded, signature, ok := strings.Cut(token, ".")
	if !ok || len(token) > maxCursorBytes {
		return invalid
	}
	given, err := base64.RawURLEncoding.DecodeString(signature)
	if err != nil || !hmac.Equal(given, s.mac(encoded)) {
		return invalid
	}
	body, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil || DecodeStrictJSON(body, payload) != nil {
		return invalid
	}
	return nil
}

func (s *CursorSigner) mac(encoded string) []byte {
	mac := hmac.New(sha256.New, s.key)
	mac.Write([]byte("tetral-cursor."))
	mac.Write([]byte(encoded))
	return mac.Sum(nil)
}
