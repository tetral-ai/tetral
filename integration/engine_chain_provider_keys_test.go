package integration

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestEngineChainAProviderKeyFromStandardInputIsRecoveredByTheGatewaysPoolAfterARestart(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.expectsErrors("gateway", "workload.command_failed", "startup_failed")
	c.init()
	c.start()
	secret := "sk-ant-made-up-" + strings.Repeat("k9", 12)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	output, err := c.command(ctx, strings.NewReader(secret+"\n"), nil, "provider-key", "add", "anthropic", "--key-id", "pfk_k9")
	if err != nil || strings.TrimSpace(output) != "provider key pfk_k9 stored" {
		t.Fatalf("provider-key add: %v, printed %q; want the key ID", err, strings.ReplaceAll(output, secret, "<secret>"))
	}
	var status string
	var sealed []byte
	if err := c.admin.QueryRow(`SELECT status, encrypted_key FROM platform_provider_keys WHERE key_id='pfk_k9' AND provider_id='anthropic'`).Scan(&status, &sealed); err != nil || status != "active" {
		t.Fatalf("the stored key: %q, %v; want one active row", status, err)
	}
	if strings.Contains(string(sealed), secret) {
		t.Fatal("the stored key holds the secret in clear")
	}
	stepSecret := "sk-step-made-up-" + strings.Repeat("s7", 12)
	if output, err := c.command(ctx, strings.NewReader(stepSecret+"\n"), nil, "provider-key", "add", "stepfun", "--key-id", "pfk_k9"); err == nil || !strings.Contains(output, "the key ID pfk_k9 names a key of a provider whose keys are kept in the other table") {
		t.Fatalf("provider-key add stepfun under the ID of the anthropic key: %v, printed %q; want a refusal", err, strings.ReplaceAll(output, stepSecret, "<secret>"))
	}
	if output, err := c.command(ctx, strings.NewReader(stepSecret+"\n"), nil, "provider-key", "add", "stepfun", "--key-id", "pfk_s7"); err != nil || strings.TrimSpace(output) != "provider key pfk_s7 stored" {
		t.Fatalf("provider-key add stepfun: %v, printed %q; want the key ID", err, strings.ReplaceAll(output, stepSecret, "<secret>"))
	}
	if got := c.count(`SELECT count(*) FROM platform_provider_keys WHERE provider_id='stepfun'`); got != 0 {
		t.Fatalf("version one's table holds %d keys of stepfun; want none", got)
	}
	if got := c.count(`SELECT count(*) FROM platform_provider_keys_v2 WHERE key_id='pfk_s7' AND provider_id='stepfun' AND status='active'`); got != 1 {
		t.Fatalf("the later table holds %d active stepfun keys pfk_s7; want one", got)
	}
	if got := c.count(`SELECT count(*) FROM platform_provider_keys WHERE key_id='pfk_k9' AND provider_id='anthropic'`); got != 1 {
		t.Fatalf("the refused stepfun key changed the anthropic key pfk_k9: %d rows; want one", got)
	}
	miniSecret := "sk-mini-made-up-" + strings.Repeat("m3", 12)
	if output, err := c.command(ctx, strings.NewReader(miniSecret+"\n"), nil, "provider-key", "add", "minimax", "--key-id", "pfk_m3"); err != nil || strings.TrimSpace(output) != "provider key pfk_m3 stored" {
		t.Fatalf("provider-key add minimax: %v, printed %q; want the key ID", err, strings.ReplaceAll(output, miniSecret, "<secret>"))
	}
	if got := c.count(`SELECT count(*) FROM platform_provider_keys_v2 WHERE key_id='pfk_m3' AND provider_id='minimax' AND status='active'`); got != 1 {
		t.Fatalf("the later table holds %d active minimax keys pfk_m3; want one", got)
	}

	c.stop()
	c.start()
	if holders := c.commandLinesHold(secret); len(holders) != 0 {
		t.Fatalf("command lines holding the secret: %v", holders)
	}
	c.noLogOrOutputHolds("the provider key", secret)
	c.noLogOrOutputHolds("the stepfun provider key", stepSecret)
	c.noLogOrOutputHolds("the minimax provider key", miniSecret)
	if files := c.homeFilesHolding(secret); len(files) != 0 {
		t.Fatalf("files under the home holding the secret: %v", files)
	}

	t.Run("a master key the pool was not sealed with", func(t *testing.T) {
		c.stop()
		vault := filepath.Join(c.home, "secrets", "vault.key")
		stored, err := os.ReadFile(vault)
		if err != nil {
			t.Fatal(err)
		}
		other := make([]byte, 32)
		if _, err := rand.Read(other); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(vault, []byte(hex.EncodeToString(other)+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := os.WriteFile(vault, stored, 0o600); err != nil { //nolint:gosec
				t.Error(err)
			}
		}()
		if _, err := c.admin.Exec(`DELETE FROM platform_provider_keys WHERE key_id='pfk_k9'`); err != nil {
			t.Fatal(err)
		}
		if _, err := c.admin.Exec(`DELETE FROM platform_provider_keys_v2 WHERE key_id IN ('pfk_s7', 'pfk_m3')`); err != nil {
			t.Fatal(err)
		}
		c.start()
		c.stop()
		if _, err := c.admin.Exec(`INSERT INTO platform_provider_keys (key_id, provider_id, encrypted_key, weight, priority, cache_scope, status, updated_at) VALUES ('pfk_k9', 'anthropic', $1, 1, 0, 'anthropic', 'active', clock_timestamp())`, sealed); err != nil {
			t.Fatal(err)
		}
		startCtx, stopStart := context.WithTimeout(context.Background(), 2*time.Minute)
		defer stopStart()
		if _, err := c.command(startCtx, nil, nil, "start"); err == nil {
			t.Fatal("start succeeded with a pool row the Gateway cannot open")
		}
		if !c.logHolds("gateway", "gateway service startup failed") {
			t.Fatal("Provider Gateway's log records no startup failure")
		}
	})
}
