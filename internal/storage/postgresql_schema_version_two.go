package storage

// Version two lets platform_provider_keys hold any provider ID of the right
// shape; the Engine admits only the providers it hosts. alpha.4 requires its own
// CHECK unchanged, so it does not serve a database of this version.
const alterPostgreSQLPlatformProviderKeysProviderShape = `ALTER TABLE platform_provider_keys
	DROP CONSTRAINT platform_provider_keys_provider_shape,
	ADD CONSTRAINT platform_provider_keys_provider_shape CHECK (provider_id ~ '^[a-z][a-z0-9-]*$')`

func postgresqlVersionTwoSteps() []postgresqlSchemaStep {
	return []postgresqlSchemaStep{
		{"widen_platform_provider_keys_provider_shape", alterPostgreSQLPlatformProviderKeysProviderShape},
	}
}
