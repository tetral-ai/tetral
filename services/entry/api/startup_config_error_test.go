package tetralapi

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/workload"
)

func TestValidateVaultKeyRejectsNonHexKeyWithoutLeak(t *testing.T) {
	nonHexKey := "tetralsk_zz_vault_sentinel_0000000000000000000000000000000000000"
	if len(nonHexKey) != 64 {
		t.Fatalf("test setup: nonHexKey length = %d; want 64", len(nonHexKey))
	}
	err := ValidateVaultKey(nonHexKey)
	if err == nil {
		t.Fatal("ValidateVaultKey accepted a 64-character non-hex key")
	}
	configErr, ok := workload.AsConfigError(err)
	if !ok {
		t.Fatalf("ValidateVaultKey returned %T; want a workload.ConfigError", err)
	}
	if !strings.Contains(configErr.Error(), "ENGINE_VAULT_KEY") {
		t.Fatalf("config error %q does not name ENGINE_VAULT_KEY", configErr.Error())
	}
	for _, leaked := range []string{nonHexKey, "tetralsk_zz_vault_sentinel", "invalid hex key"} {
		if strings.Contains(configErr.Error(), leaked) {
			t.Fatalf("config error %q leaked key material or raw hex error fragment %q", configErr.Error(), leaked)
		}
	}
}

func TestValidateVaultKeyAcceptsValidHexKey(t *testing.T) {
	validKey := strings.Repeat("0123456789abcdef", 4)
	if len(validKey) != 64 {
		t.Fatalf("test setup: validKey length = %d; want 64", len(validKey))
	}
	if err := ValidateVaultKey(validKey); err != nil {
		t.Fatalf("ValidateVaultKey rejected a valid 64-hex key: %v", err)
	}
}

func TestEnsureDataDirRejectionDropsConfiguredPath(t *testing.T) {
	parent := t.TempDir()
	leaf := filepath.Join(parent, "tetral_sk_data_dir_path_sentinel")
	if err := os.Mkdir(leaf, 0o700); err != nil {
		t.Fatalf("mkdir leaf: %v", err)
	}
	if err := os.Chmod(leaf, 0o755); err != nil { //nolint:gosec
		t.Fatalf("chmod 0755: %v", err)
	}
	err := EnsureDataDir(leaf)
	if err == nil {
		t.Fatal("EnsureDataDir accepted a group/other accessible data directory")
	}
	configErr, ok := workload.AsConfigError(err)
	if !ok {
		t.Fatalf("EnsureDataDir returned %T; want a workload.ConfigError", err)
	}
	message := configErr.Error()
	if !strings.Contains(message, "ENGINE_DATA_DIR") {
		t.Fatalf("config error %q does not name ENGINE_DATA_DIR", message)
	}
	if !strings.Contains(message, "0755") {
		t.Fatalf("config error %q does not name the offending mode 0755", message)
	}
	for _, leaked := range []string{leaf, "tetral_sk_data_dir_path_sentinel", parent} {
		if strings.Contains(message, leaked) {
			t.Fatalf("config error %q leaked the configured path fragment %q", message, leaked)
		}
	}
}
