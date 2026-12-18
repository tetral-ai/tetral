package storage

// Version two adds the platform keys of the providers that version one does
// not name. Version one's platform_provider_keys keeps its closed list of
// anthropic, openai and deepseek: the release before verifies that CHECK at
// startup and refuses a database where it differs, and its Gateway stops on a
// row of a provider it does not know, so the list cannot widen without breaking
// a rollback. This table names no provider beyond the shape of an identifier,
// so a provider added later needs no new version, and its readers leave a row
// of a provider they do not know aside.
const (
	createPostgreSQLPlatformProviderKeysV2Table = `CREATE TABLE platform_provider_keys_v2 (
		key_id TEXT PRIMARY KEY,
		provider_id TEXT NOT NULL,
		encrypted_key BYTEA NOT NULL,
		weight INT NOT NULL DEFAULT 1,
		priority INT NOT NULL DEFAULT 0,
		cache_scope TEXT NOT NULL,
		status TEXT NOT NULL DEFAULT 'active',
		disabled_reason TEXT,
		updated_at TIMESTAMPTZ NOT NULL,
		CONSTRAINT platform_provider_keys_v2_id_shape CHECK (key_id LIKE 'pfk\_%' ESCAPE '\'),
		CONSTRAINT platform_provider_keys_v2_provider_shape CHECK (provider_id ~ '^[a-z][a-z0-9-]*$' AND provider_id NOT IN ('anthropic', 'openai', 'deepseek')),
		CONSTRAINT platform_provider_keys_v2_encrypted_key_shape CHECK (octet_length(encrypted_key) > 0),
		CONSTRAINT platform_provider_keys_v2_weight_shape CHECK (weight >= 0),
		CONSTRAINT platform_provider_keys_v2_priority_shape CHECK (priority >= 0),
		CONSTRAINT platform_provider_keys_v2_cache_scope_shape CHECK (cache_scope <> ''),
		CONSTRAINT platform_provider_keys_v2_status_shape CHECK (status IN ('active', 'disabled'))
	)`
	createPostgreSQLPlatformProviderKeysV2ProviderStatusIndex = `CREATE INDEX idx_platform_provider_keys_v2_provider_status ON platform_provider_keys_v2(provider_id, status, priority, key_id)`
)

func postgresqlVersionTwoSteps() []postgresqlSchemaStep {
	return []postgresqlSchemaStep{
		{"create_platform_provider_keys_v2", createPostgreSQLPlatformProviderKeysV2Table},
		{"index_platform_provider_keys_v2_provider_status", createPostgreSQLPlatformProviderKeysV2ProviderStatusIndex},
	}
}
