package launcher

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/encryption"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/storage"
)

const providerKeyLimit = 16 << 10

func CreateWorkspace(ctx context.Context, home Home, name string) (string, error) {
	settings, err := home.ReadSettings()
	if err != nil {
		return "", err
	}
	opened, err := openDatabase(ctx, settings)
	if err != nil {
		return "", fmt.Errorf("the database cannot be reached: %w", err)
	}
	defer func() { _ = opened.Client.Close() }()
	if err := storage.VerifySchema(ctx, opened.RawDatabaseForExcludedStores); err != nil {
		return "", fmt.Errorf("the database schema is not current; run init: %w", err)
	}
	key, err := auth.CreateWorkspaceWithKey(ctx, opened.RawDatabaseForExcludedStores, name)
	if errors.Is(err, auth.ErrWorkspaceExists) {
		return "", fmt.Errorf("the workspace %s already exists; no key was made", name)
	}
	return key, err
}

func AddProviderKey(ctx context.Context, home Home, provider, keyID string, secret io.Reader) (string, error) {
	if !agent.IsPlatformHostedProvider(provider) {
		return "", fmt.Errorf("the provider must be %s", strings.Join(agent.PlatformHostedProviders(), ", "))
	}
	if keyID == "" {
		keyID = id.New("pfk_")
	}
	if !strings.HasPrefix(keyID, "pfk_") || len(keyID) > 128 {
		return "", fmt.Errorf("a provider key ID starts with pfk_ and has at most 128 bytes")
	}
	raw, err := io.ReadAll(io.LimitReader(secret, providerKeyLimit+1))
	if err != nil {
		return "", err
	}
	plaintext := strings.TrimSpace(string(raw))
	if plaintext == "" || len(raw) > providerKeyLimit {
		return "", fmt.Errorf("the provider key on standard input is empty or longer than 16 KiB")
	}
	secrets, err := home.ReadSecrets()
	if err != nil {
		return "", err
	}
	encryptor, err := encryption.NewAES256GCMEncryptor(secrets.VaultKey)
	if err != nil {
		return "", err
	}
	sealed, err := encryptor.Encrypt([]byte(plaintext))
	if err != nil {
		return "", err
	}
	settings, err := home.ReadSettings()
	if err != nil {
		return "", err
	}
	opened, err := openDatabase(ctx, settings)
	if err != nil {
		return "", fmt.Errorf("the database cannot be reached: %w", err)
	}
	defer func() { _ = opened.Client.Close() }()
	stored, err := opened.RawDatabaseForExcludedStores.ExecContext(ctx, providerKeyInsert(provider), keyID, provider, sealed)
	if err != nil {
		return "", fmt.Errorf("the provider key cannot be stored")
	}
	if rows, err := stored.RowsAffected(); err != nil || rows != 1 {
		return "", fmt.Errorf("the key ID %s names a key of a provider whose keys are kept in the other table; choose another key ID", keyID)
	}
	return keyID, nil
}

const (
	versionOneProviderKeyInsert = `INSERT INTO platform_provider_keys (key_id, provider_id, encrypted_key, weight, priority, cache_scope, status, disabled_reason, updated_at)
		SELECT $1, $2, $3, 1, 0, $2, 'active', NULL, clock_timestamp()
		 WHERE NOT EXISTS (SELECT 1 FROM platform_provider_keys_v2 WHERE key_id = $1)
		ON CONFLICT (key_id) DO UPDATE SET provider_id = EXCLUDED.provider_id, encrypted_key = EXCLUDED.encrypted_key, status = 'active', disabled_reason = NULL, updated_at = EXCLUDED.updated_at`
	laterProviderKeyInsert = `INSERT INTO platform_provider_keys_v2 (key_id, provider_id, encrypted_key, weight, priority, cache_scope, status, disabled_reason, updated_at)
		SELECT $1, $2, $3, 1, 0, $2, 'active', NULL, clock_timestamp()
		 WHERE NOT EXISTS (SELECT 1 FROM platform_provider_keys WHERE key_id = $1)
		ON CONFLICT (key_id) DO UPDATE SET provider_id = EXCLUDED.provider_id, encrypted_key = EXCLUDED.encrypted_key, status = 'active', disabled_reason = NULL, updated_at = EXCLUDED.updated_at`
)

// providerKeyInsert stores a provider's platform key in the table that holds
// its keys, unless the other table holds the key ID. Schema version one's
// table holds the three providers it names, and the release before reads it
// alone; every other provider's keys are in the table version two added, so a
// rollback never meets a provider it refuses.
func providerKeyInsert(provider string) string {
	switch provider {
	case "anthropic", "openai", "deepseek":
		return versionOneProviderKeyInsert
	default:
		return laterProviderKeyInsert
	}
}
