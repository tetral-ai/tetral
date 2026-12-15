package launcher

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
)

type installationKey struct {
	name  string
	files string
	value func(Secrets) string
}

var installationKeys = []installationKey{
	{"role", "role.key and role.pub", func(s Secrets) string { return s.RolePublicKey }},
	{"binding", "binding.key", func(s Secrets) string { return s.BindingTokenKey }},
	{"page-token", "page-token.key", func(s Secrets) string { return s.PageTokenKey }},
	{"vault", "vault.key", func(s Secrets) string { return s.VaultKey }},
}

func fingerprint(key string) string {
	mac := hmac.New(sha256.New, []byte(key))
	_, _ = mac.Write([]byte("tetral installation key"))
	return hex.EncodeToString(mac.Sum(nil))
}

func recordInstallationKeys(ctx context.Context, db *sql.DB, secrets Secrets) error {
	for _, key := range installationKeys {
		want := fingerprint(key.value(secrets))
		var stored string
		if err := db.QueryRowContext(ctx, `INSERT INTO installation_keys (name, fingerprint) VALUES ($1, $2)
			ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name RETURNING fingerprint`, key.name, want).Scan(&stored); err != nil {
			return fmt.Errorf("the fingerprints of the home's keys cannot be recorded: %w", err)
		}
		if stored != want {
			return fmt.Errorf("the database was made with another key than %s holds; init changes nothing in an existing installation", key.files)
		}
	}
	return nil
}

func recordedInstallationKeys(ctx context.Context, db *sql.DB) (map[string]string, error) {
	rows, err := db.QueryContext(ctx, `SELECT name, fingerprint FROM installation_keys`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	recorded := map[string]string{}
	for rows.Next() {
		var name, stored string
		if err := rows.Scan(&name, &stored); err != nil {
			return nil, err
		}
		recorded[name] = stored
	}
	return recorded, rows.Err()
}
