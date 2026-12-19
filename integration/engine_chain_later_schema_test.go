package integration

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/schemaidentity"
	"github.com/tetral-ai/tetral/internal/storage"
	"github.com/tetral-ai/tetral/internal/storage/catalogtest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
)

func TestTheBuiltProgramsServeTheirDatabaseAgainAfterTheNextVersionUpgradedItAndWroteAndTheUpgradeRunsAgainAfterThem(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChainOnAnEmptyDatabase(t)
	c.env = append(c.env, upkeepRunsEverySecond)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	c.init()
	key := c.createWorkspace("first")
	c.start()
	agent := c.createAgent(key, "made before the upgrade")
	session := c.createSession(key, agent)
	c.stop()

	owner, err := sql.Open("pgx", c.databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Close() })
	next := storagetest.SimulatedNextVersion()
	if err := storage.MigrateSchemaWith(ctx, owner, next); err != nil {
		t.Fatalf("the upgrade to the next version, as the account the programs use: %v", err)
	}
	if _, err := c.admin.ExecContext(ctx, `INSERT INTO session_notes (workspace_id, id, session_id, body) SELECT workspace_id, 'note-1', id, 'written by the next version' FROM sessions WHERE id = $1`, session); err != nil {
		t.Fatal(err)
	}
	if _, err := c.admin.ExecContext(ctx, `UPDATE sessions SET note_count = 1 WHERE id = $1`, session); err != nil {
		t.Fatal(err)
	}
	stamped := func() string {
		t.Helper()
		var stamps string
		if err := c.admin.QueryRowContext(ctx, `SELECT string_agg(version::text || ' ' || checksum || ' ' || applied_at::text, ', ' ORDER BY version) FROM tetral_schema_migrations`).Scan(&stamps); err != nil {
			t.Fatal(err)
		}
		return stamps
	}
	catalog := func() []byte {
		t.Helper()
		snapshot, err := catalogtest.Snapshot(ctx, c.admin)
		if err != nil {
			t.Fatal(err)
		}
		return snapshot
	}
	upgraded, stamps := catalog(), stamped()
	if c.count(`SELECT count(*) FROM tetral_schema_migrations`) != len(schemaidentity.History())+1 {
		t.Fatalf("the upgrade left the stamps %q; want this version's %d and the next one", stamps, len(schemaidentity.History()))
	}

	files, err := filepath.Glob(filepath.Join(c.home, "runtimes", "*.json"))
	if err != nil || len(files) != 1 {
		t.Fatalf("the home holds the Runtime files %v (%v); want one", files, err)
	}
	file, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(files[0], append([]byte(`{"zone":"of the next version",`), bytes.TrimSpace(file)[1:]...), 0o600); err != nil { //nolint:gosec
		t.Fatal(err)
	}

	c.init()
	started := c.run("start")
	warning := fmt.Sprintf("warning: the Runtime file %s holds the field %q, which this version does not read", filepath.Base(files[0]), "zone")
	for _, line := range []string{warning, "agent-controller ready", "gateway ready", "script-host ready", "runtime-1 ready", "entry ready"} {
		if !strings.Contains(started, line+"\n") {
			t.Fatalf("the start on the next version's database printed\n%s\nwant the line %q", started, line)
		}
	}
	if read := objectOf(t, "read the Session made before the upgrade", c.call(http.MethodGet, "/v1/sessions/"+session, apiKey(key), nil), http.StatusOK); read["id"] != session {
		t.Fatalf("the Session made before the upgrade reads as %v", read)
	}
	second := c.createAgent(key, "made after the upgrade")
	later := c.createSession(key, second)
	if listed := c.listAgents(key); !slices.Contains(listed, agent) || !slices.Contains(listed, second) || len(listed) != 2 {
		t.Fatalf("the agents are %v; want the one made before the upgrade and the one made after", listed)
	}
	passes := strings.Count(c.recordsOf(`"event":"upkeep.retention.completed"`), "\n")
	c.eventually("two more upkeep passes on the next version's database", 30*time.Second, func() (bool, string) {
		now := strings.Count(c.recordsOf(`"event":"upkeep.retention.completed"`), "\n")
		return now >= passes+2, fmt.Sprintf("%d passes, %d when the wait began", now, passes)
	})
	if failed := c.recordsOf(`"event":"upkeep.pass.failed"`) + c.recordsOf(`"event":"schema.migration.failed"`); failed != "" {
		t.Fatalf("on the next version's database the programs recorded%s", failed)
	}
	if migrations := strings.Count(c.recordsOf(`"event":"schema.migration.started"`), "\n"); migrations != len(schemaidentity.History()) {
		t.Fatalf("the programs of this version began %d migrations; want one for each of the %d versions of the first init and none on the next version's database", migrations, len(schemaidentity.History()))
	}
	c.stop()

	if after := catalog(); !bytes.Equal(after, upgraded) || stamped() != stamps {
		t.Fatalf("the programs of this version changed the catalog or the stamps of the next version's database: stamps %q; want %q", stamped(), stamps)
	}
	if err := storage.MigrateSchemaWith(ctx, owner, next); err != nil {
		t.Fatalf("the upgrade again, after this version served the database: %v", err)
	}
	if after := catalog(); !bytes.Equal(after, upgraded) || stamped() != stamps {
		t.Fatalf("the upgrade again changed the catalog or the stamps: stamps %q; want %q", stamped(), stamps)
	}
	var note string
	var counted, sessions int
	if err := c.admin.QueryRowContext(ctx, `SELECT (SELECT body FROM session_notes WHERE session_id = $1), (SELECT note_count FROM sessions WHERE id = $1), (SELECT count(*) FROM sessions WHERE id IN ($1, $2))`, session, later).Scan(&note, &counted, &sessions); err != nil || note != "written by the next version" || counted != 1 || sessions != 2 {
		t.Fatalf("after this version served the database the next version's note is %q, its count %d and %d of the two Sessions are stored (%v)", note, counted, sessions, err)
	}
}
