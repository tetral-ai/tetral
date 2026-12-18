package launcher

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/buildinfo"
	"github.com/tetral-ai/tetral/internal/encryption"
	"github.com/tetral-ai/tetral/internal/release"
	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/storage"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const (
	statusProbe     = 2 * time.Second
	exportedRecords = 2000
	namedMissing    = 10
	schemaOnly      = "schema"
)

func (h Home) lock() (func(), error) {
	if err := os.MkdirAll(h.runDir(), 0o700); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(filepath.Join(h.runDir(), "lock"), os.O_CREATE|os.O_RDWR, 0o600) //nolint:gosec
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil { //nolint:gosec
		_ = file.Close()
		return nil, fmt.Errorf("another tetral-server command is changing %s; run this one when it has ended", h.Dir)
	}
	return func() { _ = file.Close() }, nil
}

func (h Home) processLock(name string) (*os.File, error) {
	if err := os.MkdirAll(h.runDir(), 0o700); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(filepath.Join(h.runDir(), name+".lock"), os.O_CREATE|os.O_RDONLY, 0o600) //nolint:gosec
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil { //nolint:gosec
		_ = file.Close()
		return nil, fmt.Errorf("%s of %s already runs", name, h.Dir)
	}
	return file, nil
}

func (h Home) unlocked(name string) bool {
	held, err := h.processLock(name)
	if err != nil {
		return false
	}
	_ = held.Close()
	return true
}

func (h Home) planned(binDir string) (plan, []program, []string, error) {
	settings, err := h.ReadSettings()
	if err != nil {
		return plan{}, nil, nil, err
	}
	secrets, err := h.ReadSecrets()
	if err != nil {
		return plan{}, nil, nil, err
	}
	runtimes, unread, err := h.ReadRuntimes()
	if err != nil {
		return plan{}, nil, nil, err
	}
	bun, err := locateBun()
	if err != nil {
		return plan{}, nil, nil, err
	}
	cli, err := releaseCLI(binDir)
	if err != nil {
		return plan{}, nil, nil, err
	}
	p := plan{home: h, settings: settings, secrets: secrets, binDir: binDir, bun: bun, cli: cli}
	return p, p.programs(runtimes), unread, nil
}

func Migrate(ctx context.Context, home Home) error {
	settings, err := home.ReadSettings()
	if err != nil {
		return err
	}
	if err := home.prepare(); err != nil {
		return err
	}
	unlock, err := home.lock()
	if err != nil {
		return err
	}
	defer unlock()
	return migrate(ctx, home, settings)
}

func Exec(home Home, binDir, name string) error {
	p, programs, _, err := home.planned(binDir)
	if err != nil {
		return err
	}
	for _, prog := range programs {
		if prog.name != name {
			continue
		}
		env, err := p.environment(prog)
		if err != nil {
			return err
		}
		if err := home.prepare(); err != nil {
			return err
		}
		dir := home.Dir
		if prog.noCredentials {
			dir = os.TempDir()
		}
		if err := os.Chdir(dir); err != nil {
			return err
		}
		held, err := home.processLock(prog.name)
		if err != nil {
			return err
		}
		if _, _, failed := syscall.Syscall(syscall.SYS_FCNTL, held.Fd(), syscall.F_SETFD, 0); failed != 0 {
			return failed
		}
		return syscall.Exec(prog.command[0], prog.command, env) //nolint:gosec
	}
	names := make([]string, 0, len(programs))
	for _, prog := range programs {
		names = append(names, prog.name)
	}
	return fmt.Errorf("%s names no process of this home; its processes are %s", name, strings.Join(names, ", "))
}

func Status(ctx context.Context, home Home, binDir, only string, pid int, wait time.Duration, out io.Writer) error {
	p, programs, _, err := home.planned(binDir)
	if err != nil {
		return err
	}
	if only == schemaOnly {
		programs = nil
	} else if only != "" {
		programs = slices.DeleteFunc(programs, func(prog program) bool { return prog.name != only })
		if len(programs) == 0 {
			return fmt.Errorf("%s names no process of this home", only)
		}
	}
	_, _ = fmt.Fprintf(out, "tetral-server %s\n", buildinfo.Version)
	schema := "ready"
	opened, err := openDatabase(ctx, p.settings)
	if err != nil {
		schema = "the database cannot be reached"
	} else {
		if err := storage.VerifySchema(ctx, opened.RawDatabaseForExcludedStores); err != nil {
			schema = err.Error()
		}
		_ = opened.Client.Close()
	}
	_, _ = fmt.Fprintf(out, "schema: %s\n", schema)

	client := &http.Client{Timeout: statusProbe}
	deadline := time.Now().Add(wait)
	var states map[string]string
	for {
		states = map[string]string{}
		waiting := 0
		for _, prog := range programs {
			states[prog.name] = probed(ctx, client, prog.ready)
			if states[prog.name] != "ready" {
				waiting++
			}
		}
		if waiting == 0 || !time.Now().Before(deadline) || ctx.Err() != nil {
			break
		}
		if pid > 0 && syscall.Kill(pid, 0) != nil {
			_, _ = fmt.Fprintf(out, "the process %d has ended\n", pid)
			break
		}
		select {
		case <-ctx.Done():
		case <-time.After(readyPoll * 10):
		}
	}
	behind := 0
	for _, prog := range programs {
		_, _ = fmt.Fprintf(out, "%-18s %s\n", prog.name, states[prog.name])
		if states[prog.name] != "ready" {
			behind++
		}
	}
	if behind > 0 || schema != "ready" {
		return fmt.Errorf("%d of %d processes are not ready; the schema is: %s", behind, len(programs), schema)
	}
	return nil
}

func probed(ctx context.Context, client *http.Client, url string) string {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "down"
	}
	answer, err := client.Do(request)
	if err != nil {
		return "down"
	}
	_ = answer.Body.Close()
	if answer.StatusCode == http.StatusOK {
		return "ready"
	}
	return fmt.Sprintf("not ready (%d)", answer.StatusCode)
}

func (h Home) database(ctx context.Context) (*sql.DB, func(), error) {
	settings, err := h.ReadSettings()
	if err != nil {
		return nil, nil, err
	}
	opened, err := openDatabase(ctx, settings)
	if err != nil {
		return nil, nil, fmt.Errorf("the database cannot be reached: %w", err)
	}
	if err := storage.VerifySchema(ctx, opened.RawDatabaseForExcludedStores); err != nil {
		_ = opened.Client.Close()
		return nil, nil, fmt.Errorf("the database schema is not one this version serves: %w", err)
	}
	return opened.RawDatabaseForExcludedStores, func() { _ = opened.Client.Close() }, nil
}

func workspaces(ctx context.Context, db *sql.DB) ([]string, error) {
	rows, err := db.QueryContext(ctx, `SELECT id FROM workspaces ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func ListWorkspaces(ctx context.Context, home Home, out io.Writer) error {
	db, closeDB, err := home.database(ctx)
	if err != nil {
		return err
	}
	defer closeDB()
	ids, err := workspaces(ctx, db)
	if err != nil {
		return err
	}
	for _, id := range ids {
		_, _ = fmt.Fprintln(out, id)
	}
	return nil
}

func CreateAPIKey(ctx context.Context, home Home, workspaceName, name string) (string, string, error) {
	db, closeDB, err := home.database(ctx)
	if err != nil {
		return "", "", err
	}
	defer closeDB()
	created, err := auth.CreateWorkspaceKey(ctx, db, workspaceName, name)
	if errors.Is(err, auth.ErrWorkspaceMissing) {
		return "", "", fmt.Errorf("there is no workspace %s", workspaceName)
	}
	if err != nil {
		return "", "", err
	}
	return created.ID, created.APIKey, nil
}

func ListAPIKeys(ctx context.Context, home Home, workspaceName string, out io.Writer) error {
	db, closeDB, err := home.database(ctx)
	if err != nil {
		return err
	}
	defer closeDB()
	store := auth.NewAPIKeyStore(db)
	after := ""
	for {
		keys, more, err := store.ListActiveForWorkspace(ctx, workspace.ID(workspaceName), 100, after, "")
		if err != nil {
			return err
		}
		for _, key := range keys {
			used := key.LastUsedAt
			if used == "" {
				used = "never used"
			}
			_, _ = fmt.Fprintf(out, "%s  %s  %s  created %s  %s\n", key.ID, key.KeyPrefix, key.Name, key.CreatedAt, used)
			after = key.ID
		}
		if !more || len(keys) == 0 {
			return nil
		}
	}
}

func RevokeAPIKey(ctx context.Context, home Home, workspaceName, keyID string) error {
	db, closeDB, err := home.database(ctx)
	if err != nil {
		return err
	}
	defer closeDB()
	err = auth.NewAPIKeyStore(db).RevokeForWorkspace(ctx, workspace.ID(workspaceName), keyID)
	var missing *auth.NotFoundError
	if errors.As(err, &missing) {
		return fmt.Errorf("the workspace %s holds no live API key %s", workspaceName, keyID)
	}
	return err
}

type exportedSession struct {
	ExportedBy string           `json:"exported_by"`
	Workspace  string           `json:"workspace_id"`
	Session    map[string]any   `json:"session"`
	Threads    []map[string]any `json:"threads"`
	Inputs     []map[string]any `json:"inputs"`
	Bindings   []map[string]any `json:"bindings"`
	Events     []map[string]any `json:"events"`
	Records    []string         `json:"records"`
	Notes      []string         `json:"notes"`
}

func rowsAsMaps(ctx context.Context, tx *sql.Tx, query string, args ...any) ([]map[string]any, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var all []map[string]any
	for rows.Next() {
		values := make([]any, len(columns))
		targets := make([]any, len(columns))
		for i := range values {
			targets[i] = &values[i]
		}
		if err := rows.Scan(targets...); err != nil {
			return nil, err
		}
		row := map[string]any{}
		for i, column := range columns {
			switch value := values[i].(type) {
			case []byte:
				row[column] = string(value)
			case time.Time:
				row[column] = value.UTC().Format(time.RFC3339Nano)
			default:
				row[column] = value
			}
		}
		all = append(all, row)
	}
	return all, rows.Err()
}

func Export(ctx context.Context, home Home, sessionID string, out io.Writer) error {
	if !strings.HasPrefix(sessionID, "sesn_") || strings.ContainsAny(sessionID, " \t\n\"\\") {
		return fmt.Errorf("a Session ID starts with sesn_")
	}
	db, closeDB, err := home.database(ctx)
	if err != nil {
		return err
	}
	defer closeDB()
	ids, err := workspaces(ctx, db)
	if err != nil {
		return err
	}
	exported := exportedSession{ExportedBy: "tetral-server " + buildinfo.Version, Notes: []string{
		"no message text, tool input or output, attachment, credential or key is exported: an event is its type, its ids, its times and the size of its payload, an input its kind, its state, its tries, its times and the size of its content",
		"the records are the lines of this home's logs that name the Session, as the processes wrote them",
	}}
	for _, id := range ids {
		if err := storage.WithWorkspaceTx(ctx, db, id, func(tx *sql.Tx) error {
			sessions, err := rowsAsMaps(ctx, tx, `SELECT id, main_thread_id, type, status, lifecycle_state, config_generation, agent_id, agent_version, archived_at, delete_cleanup_id, delete_cleanup_finished_at, created_at, updated_at
				FROM sessions WHERE workspace_id=$1 AND id=$2`, id, sessionID)
			if err != nil || len(sessions) == 0 {
				return err
			}
			exported.Workspace, exported.Session = id, sessions[0]
			if exported.Threads, err = rowsAsMaps(ctx, tx, `SELECT id, parent_thread_id, role, visibility, status, task_name, is_trunk, run_id, run_interrupted, run_interrupted_by, recovery_id, recovery_tries, created_at, last_active_at, closed_at, archived_at, updated_at
				FROM session_threads WHERE workspace_id=$1 AND session_id=$2 ORDER BY created_at, id`, id, sessionID); err != nil {
				return err
			}
			if exported.Inputs, err = rowsAsMaps(ctx, tx, `SELECT runtime_input_id, session_thread_id, input_kind, status, rejection_reason_code, run_id, target_runtime_id, binding_generation,
				delivery_tries, delivery_refused, octet_length(content_json) AS content_bytes, created_at, updated_at, committed_at
				FROM session_runtime_inbox WHERE workspace_id=$1 AND session_id=$2 ORDER BY accept_order`, id, sessionID); err != nil {
				return err
			}
			if exported.Bindings, err = rowsAsMaps(ctx, tx, `SELECT binding_id, binding_generation, runtime_id, runtime_process_id, config_generation, bound_at, updated_at
				FROM session_runtime_bindings WHERE workspace_id=$1 AND session_id=$2`, id, sessionID); err != nil {
				return err
			}
			exported.Events, err = rowsAsMaps(ctx, tx, `SELECT event_id, session_thread_id, sequence, revision, type, visibility, delivery_status, model_request_id, model_tool_call_id, tool_use_event_id,
				octet_length(payload_json::text) AS payload_bytes, created_at, updated_at, processed_at
				FROM session_events WHERE workspace_id=$1 AND session_id=$2 ORDER BY sequence`, id, sessionID)
			return err
		}); err != nil {
			return err
		}
		if exported.Session != nil {
			break
		}
	}
	if exported.Session == nil {
		return fmt.Errorf("no workspace holds the Session %s", sessionID)
	}
	logs, _ := filepath.Glob(filepath.Join(home.LogsDir(), "*.log"))
	slices.Sort(logs)
	for _, path := range logs {
		data, err := os.ReadFile(path) //nolint:gosec
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(data), "\n") {
			if strings.Contains(line, sessionID) {
				exported.Records = append(exported.Records, filepath.Base(path)+": "+line)
			}
		}
	}
	if len(exported.Records) > exportedRecords {
		exported.Notes = append(exported.Notes, fmt.Sprintf("the records are the last %d of %d", exportedRecords, len(exported.Records)))
		exported.Records = exported.Records[len(exported.Records)-exportedRecords:]
	}
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	return encoder.Encode(exported)
}

func VerifyInstall(ctx context.Context, binDir string, out io.Writer) error {
	manifest, problems := release.Verify(ctx, filepath.Dir(binDir))
	for _, problem := range problems {
		_, _ = fmt.Fprintln(out, problem)
	}
	if len(problems) > 0 {
		return fmt.Errorf("the installation in %s is not a whole release: %d problems", filepath.Dir(binDir), len(problems))
	}
	if buildinfo.Version != manifest.Version {
		return fmt.Errorf("this tetral-server is of the version %q; the release beside it is %q", buildinfo.Version, manifest.Version)
	}
	_, err := fmt.Fprintf(out, "%s %s is whole: %d files match their checksums, %d programs answer as %s, Bun %s is on PATH; it serves the CLI from %s and recommends %s\n",
		manifest.Name, manifest.Version, len(manifest.Files), len(manifest.Programs), manifest.Version, manifest.Requires["bun"], manifest.CLI.Minimum, manifest.CLI.Recommended)
	return err
}

func VerifyRestore(ctx context.Context, home Home, out io.Writer) error {
	var problems []string
	note := func(format string, args ...any) {
		problems = append(problems, fmt.Sprintf(format, args...))
		_, _ = fmt.Fprintf(out, format+"\n", args...)
	}
	secrets, err := home.ReadSecrets()
	if err != nil {
		note("%v", err)
		return fmt.Errorf("the restored home %s cannot serve: %d problems", home.Dir, len(problems))
	}
	if token, err := roletoken.Sign(secrets.RolePrivateKey, roletoken.RoleEntry); err != nil {
		note("role.key cannot sign: %v", err)
	} else if public, err := roletoken.ParsePublicKey(secrets.RolePublicKey); err != nil {
		note("role.pub cannot be read")
	} else if verifier, err := roletoken.NewVerifier(public); err != nil {
		note("role.pub cannot verify")
	} else if _, err := verifier.Verify(token); err != nil {
		note("role.pub is not the public half of role.key")
	}
	for name, value := range map[string]string{"binding.key": secrets.BindingTokenKey, "page-token.key": secrets.PageTokenKey} {
		if len(value) < 32 {
			note("%s is shorter than a key this version writes", name)
		}
	}
	encryptor, err := encryption.NewAES256GCMEncryptor(secrets.VaultKey)
	if err != nil {
		note("vault.key is not a key this version writes")
	}

	db, closeDB, err := home.database(ctx)
	if err != nil {
		note("%v", err)
		return fmt.Errorf("the restored home %s cannot serve: %d problems", home.Dir, len(problems))
	}
	defer closeDB()
	if recorded, err := recordedInstallationKeys(ctx, db); err != nil {
		note("the fingerprints of the keys the database was made with cannot be read: %v", err)
	} else {
		for _, key := range installationKeys {
			stored, named := recorded[key.name]
			switch {
			case !named:
				note("the database records no fingerprint of %s, so the restored one cannot be checked against it", key.files)
			case stored != fingerprint(key.value(secrets)):
				note("the database was made with another key than %s", key.files)
			}
		}
	}
	cfg, err := &blob.Config{Directory: home.objectsDir()}, error(nil)
	if os.Getenv(objectStoreBucketSetting) != "" {
		cfg, err = blob.LoadConfig()
	}
	objectStore := "the folder " + home.objectsDir()
	if err == nil && cfg.Bucket != "" {
		objectStore = "the bucket " + cfg.Bucket
	}
	var store blob.OwnedBlobStore
	if err != nil {
		note("the object store's settings are refused: %v", err)
	} else if store, err = blob.Open(ctx, cfg); err != nil {
		note("the object store cannot be opened: %v", err)
	} else {
		defer func() { _ = store.Close() }()
	}

	sealed, opened := 0, 0
	open := func(ciphertext []byte) {
		sealed++
		if encryptor == nil {
			return
		}
		if _, err := encryptor.Decrypt(ciphertext); err == nil {
			opened++
		}
	}
	keys, err := db.QueryContext(ctx, `SELECT encrypted_key FROM platform_provider_keys UNION ALL SELECT encrypted_key FROM platform_provider_keys_v2`)
	if err != nil {
		note("the provider keys cannot be read: %v", err)
	} else {
		for keys.Next() {
			var ciphertext []byte
			if err := keys.Scan(&ciphertext); err != nil {
				note("the provider keys cannot be read: %v", err)
				break
			}
			open(ciphertext)
		}
		if err := keys.Err(); err != nil {
			note("the provider keys cannot be read: %v", err)
		}
		_ = keys.Close()
	}

	ids, err := workspaces(ctx, db)
	if err != nil {
		note("the workspaces cannot be read: %v", err)
	}
	objects, missing := 0, 0
	var firstMissing []string
	for _, id := range ids {
		var wanted []string
		if err := storage.WithWorkspaceTx(ctx, db, id, func(tx *sql.Tx) error {
			rows, err := tx.QueryContext(ctx, `SELECT encrypted_auth FROM credentials WHERE workspace_id=$1 AND encrypted_auth IS NOT NULL`, id)
			if err != nil {
				return err
			}
			for rows.Next() {
				var ciphertext []byte
				if err := rows.Scan(&ciphertext); err != nil {
					_ = rows.Close()
					return err
				}
				open(ciphertext)
			}
			if err := rows.Err(); err != nil {
				_ = rows.Close()
				return err
			}
			if err := rows.Close(); err != nil {
				return err
			}
			rows, err = tx.QueryContext(ctx, `SELECT blob_key FROM drive_contents WHERE workspace_id=$1
				UNION ALL SELECT 'attachments/' || workspace_id || '/' || content_sha256 || '/' || object_id FROM session_attachment_objects WHERE workspace_id=$1 AND released_at IS NULL`, id)
			if err != nil {
				return err
			}
			defer func() { _ = rows.Close() }()
			for rows.Next() {
				var key string
				if err := rows.Scan(&key); err != nil {
					return err
				}
				wanted = append(wanted, key)
			}
			return rows.Err()
		}); err != nil {
			note("the workspace %s cannot be read: %v", id, err)
			continue
		}
		if store == nil {
			continue
		}
		for _, key := range wanted {
			objects++
			if _, err := store.HeadObject(ctx, key); err != nil {
				missing++
				if len(firstMissing) < namedMissing {
					firstMissing = append(firstMissing, key)
				}
			}
		}
	}
	if sealed != opened {
		note("vault.key opens %d of the %d stored secrets: it is not the key they were sealed with", opened, sealed)
	}
	if missing > 0 {
		note("%d of the %d objects the database names are not in the object store; the first are %s", missing, objects, strings.Join(firstMissing, ", "))
	}
	if len(problems) > 0 {
		return fmt.Errorf("the restored home %s cannot serve: %d problems", home.Dir, len(problems))
	}
	_, err = fmt.Fprintf(out, "the restored home can serve: the schema is one this version serves, role.key and role.pub are a pair, every key is the one the database was made with, vault.key opens all %d stored secrets, and all %d objects of %d workspaces are in %s\n", sealed, objects, len(ids), objectStore)
	return err
}
