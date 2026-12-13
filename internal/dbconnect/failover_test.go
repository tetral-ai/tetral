package dbconnect

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tetral-ai/tetral/internal/storage/storagetest"
)

func openedAsAProcessOpensIt(ctx context.Context, t *testing.T) (*Client, *sql.DB, *sql.DB) {
	t.Helper()
	db, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	opened, err := OpenPlainDSN(ctx, "TETRAL_DATABASE_URL", storagetest.RuntimeDatabaseURL(t, db))
	if err != nil {
		t.Fatalf("open the database as a process does: %v", err)
	}
	t.Cleanup(func() { _ = opened.Client.Close() })
	opened.RawDatabaseForExcludedStores.SetMaxOpenConns(1)
	return opened.Client, opened.RawDatabaseForExcludedStores, admin
}

func backendOf(ctx context.Context, t *testing.T, client *Client) int {
	t.Helper()
	var backend int
	if err := client.QueryRow(ctx, "test.backend", `SELECT pg_backend_pid()`).Scan(&backend); err != nil {
		t.Fatalf("read the pool's connection: %v", err)
	}
	return backend
}

func listenersOf(ctx context.Context, t *testing.T, admin *sql.DB, channel string) []int {
	t.Helper()
	rows, err := admin.QueryContext(ctx, `SELECT pid FROM pg_stat_activity WHERE datname = current_database() AND query = $1 ORDER BY pid`, "LISTEN "+channel)
	if err != nil {
		t.Fatalf("read the listening connections: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var backends []int
	for rows.Next() {
		var backend int
		if err := rows.Scan(&backend); err != nil {
			t.Fatal(err)
		}
		backends = append(backends, backend)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return backends
}

func awaitNoListener(ctx context.Context, t *testing.T, admin *sql.DB, channel string) {
	t.Helper()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for len(listenersOf(ctx, t, admin, channel)) != 0 {
		select {
		case <-ctx.Done():
			t.Fatalf("the connection that listened on %s is still open", channel)
		case <-tick.C:
		}
	}
}

func notify(ctx context.Context, t *testing.T, admin *sql.DB, channel string, count int) {
	t.Helper()
	if _, err := admin.ExecContext(ctx, `SELECT count(pg_notify($1, g::text)) FROM generate_series(1, $2::int) g`, channel, count); err != nil {
		t.Fatalf("notify %d times: %v", count, err)
	}
}

func TestAListenerUsesNoConnectionOfTheQueryPoolAndItsConnectionIsEndedWhenItStops(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, _, admin := openedAsAProcessOpensIt(ctx, t)
	listening, stop := context.WithCancel(ctx)
	defer stop()
	ready := make(chan struct{})
	heard := make(chan string, 1)
	ended := make(chan error, 1)
	go func() {
		ended <- client.Listen(listening, "test.listen", "pool_free", func() { close(ready) }, func(payload string) { heard <- payload })
	}()
	select {
	case <-ready:
	case err := <-ended:
		t.Fatalf("the listener ended before it listened: %v", err)
	}
	listeners := listenersOf(ctx, t, admin, "pool_free")
	if len(listeners) != 1 {
		t.Fatalf("%d connections listen; want one", len(listeners))
	}
	first := backendOf(ctx, t, client)
	if first == listeners[0] {
		t.Fatalf("the pool's one connection %d is the listener's", first)
	}
	notify(ctx, t, admin, "pool_free", 1)
	select {
	case payload := <-heard:
		if payload != "1" {
			t.Fatalf("the listener heard %q; want 1", payload)
		}
	case <-ctx.Done():
		t.Fatal("the listener heard nothing")
	}
	stop()
	if err := <-ended; !errors.Is(err, context.Canceled) {
		t.Fatalf("the stopped listener ended with %v; want its cancellation", err)
	}
	awaitNoListener(ctx, t, admin, "pool_free")
	if again := backendOf(ctx, t, client); again != first {
		t.Fatalf("the pool's connection changed from %d to %d while a listener came and went", first, again)
	}
}

func TestAListenerWhoseNotificationsAreNotTakenHoldsAFixedNumberAndEndsAtTheNextOne(t *testing.T) {
	t.Parallel()
	for _, extra := range []int{0, 1} {
		t.Run(strconv.Itoa(NotificationBacklog+extra)+" waiting", func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			client, _, admin := openedAsAProcessOpensIt(ctx, t)
			listening, stop := context.WithCancel(ctx)
			defer stop()
			ready := make(chan struct{})
			entered := make(chan struct{})
			release := make(chan struct{})
			all := make(chan struct{})
			var taken atomic.Int64
			ended := make(chan error, 1)
			go func() {
				ended <- client.Listen(listening, "test.listen", "backlog", func() { close(ready) }, func(string) {
					if taken.Add(1) == 1 {
						close(entered)
					}
					<-release
					if taken.Load() == NotificationBacklog+1 {
						close(all)
					}
				})
			}()
			<-ready
			notify(ctx, t, admin, "backlog", 1)
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("the first notification was not handed over")
			}
			notify(ctx, t, admin, "backlog", NotificationBacklog+extra)
			if extra == 0 {
				close(release)
				select {
				case <-all:
				case err := <-ended:
					t.Fatalf("with %d notifications waiting the listener ended: %v", NotificationBacklog, err)
				case <-ctx.Done():
					t.Fatalf("%d of %d notifications were handed over", taken.Load(), NotificationBacklog+1)
				}
				if listeners := listenersOf(ctx, t, admin, "backlog"); len(listeners) != 1 {
					t.Fatalf("%d connections listen after a full backlog was taken; want the one", len(listeners))
				}
				stop()
				<-ended
				return
			}
			awaitNoListener(ctx, t, admin, "backlog")
			close(release)
			if err := <-ended; !errors.Is(err, ErrNotificationsNotTaken) {
				t.Fatalf("the listener ended with %v; want it to say its notifications were not taken", err)
			}
			if got := taken.Load(); got != 1 {
				t.Fatalf("%d notifications were handed over after the listener gave up; want only the one in hand", got)
			}
		})
	}
}

func TestAConnectionAnsweredAsReadOnlyIsReplacedAtItsNextUseAndOneThatOnlyRanAReadOnlyTransactionOrAnUnsupportedStatementIsKept(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, raw, admin := openedAsAProcessOpensIt(ctx, t)
	seedWorkspaceAndVault(t, admin, "workspace_one", "vlt_seed")
	write := func(tx *Tx, vault string) error {
		_, err := tx.Exec(ctx, `INSERT INTO vaults (workspace_id, id, display_name, created_at, updated_at) VALUES ('workspace_one', $1, $1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`, vault)
		return err
	}
	code := func(err error) string {
		var answer *pgconn.PgError
		if errors.As(err, &answer) {
			return answer.Code
		}
		return ""
	}
	first := backendOf(ctx, t, client)

	err := client.WithWorkspaceReadOnlyTx(ctx, "workspace_one", "test.write", func(tx *Tx) error { return write(tx, "vlt_in_read_only") })
	if code(err) != "25006" {
		t.Fatalf("a write in a read-only transaction ended with %v; want 25006", err)
	}
	if kept := backendOf(ctx, t, client); kept != first {
		t.Fatalf("the connection %d was replaced by %d after a read-only transaction of our own refused a write", first, kept)
	}
	_, err = client.Exec(ctx, "test.unsupported", `SELECT 1 FROM another_database.public.nothing`)
	if code(err) != "0A000" {
		t.Fatalf("a statement the server does not support ended with %v; want 0A000", err)
	}
	if kept := backendOf(ctx, t, client); kept != first {
		t.Fatalf("the connection %d was replaced by %d after an unsupported statement", first, kept)
	}

	if _, err := raw.ExecContext(ctx, `SET default_transaction_read_only = on`); err != nil {
		t.Fatal(err)
	}
	err = client.WithWorkspaceTx(ctx, "workspace_one", "test.write", func(tx *Tx) error { return write(tx, "vlt_refused") })
	if code(err) != "25006" {
		t.Fatalf("a write on a connection that serves read-only ended with %v; want 25006", err)
	}
	if err := client.WithWorkspaceTx(ctx, "workspace_one", "test.write", func(tx *Tx) error { return write(tx, "vlt_written") }); err != nil {
		t.Fatalf("the write after the refused one: %v", err)
	}
	replaced := backendOf(ctx, t, client)
	if replaced == first {
		t.Fatalf("the connection %d that serves read-only was used again", first)
	}
	var open int
	if err := admin.QueryRowContext(ctx, `SELECT count(*) FROM pg_stat_activity WHERE pid = $1`, first).Scan(&open); err != nil || open != 0 {
		t.Fatalf("the read-only connection %d is still open (%d, %v)", first, open, err)
	}
	var written string
	if err := admin.QueryRowContext(ctx, `SELECT COALESCE(string_agg(id, ',' ORDER BY id), '') FROM vaults WHERE workspace_id = 'workspace_one'`).Scan(&written); err != nil || written != "vlt_seed,vlt_written" {
		t.Fatalf("the workspace holds the vaults %q (%v); want the seed and the one written after the replacement", written, err)
	}
}

func TestOnlyAnAnswerOfAReadOnlyOrRecoveringServerMarksItsConnection(t *testing.T) {
	t.Parallel()
	for _, answer := range []struct {
		code, message string
		marks         bool
	}{
		{"25006", "cannot execute INSERT in a read-only transaction", true},
		{"57P03", "the database system is starting up", true},
		{"0A000", "cannot set transaction read-write mode during recovery", true},
		{"0A000", "cross-database references are not implemented: \"a.b.c\"", false},
		{"0A000", "cannot use serializable mode in a hot standby", false},
		{"42501", "new row violates row-level security policy", false},
		{"40001", "could not serialize access due to concurrent update", false},
		{"57014", "canceling statement due to user request", false},
	} {
		if got := servedReadOnly(answer.code, answer.message); got != answer.marks {
			t.Errorf("%s %q marks its connection: %t; want %t", answer.code, answer.message, got, answer.marks)
		}
	}
}
