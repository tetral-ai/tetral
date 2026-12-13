package dbconnect

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"regexp"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/tetral-ai/tetral/internal/storage"
	"github.com/tetral-ai/tetral/internal/workload"
)

type Client struct {
	db         *sql.DB
	listeners  *sql.DB
	provider   Provider
	descriptor Descriptor

	closeOnce      sync.Once
	closeErr       error
	closeResources func() error
}

var notificationChannelPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)

const NotificationBacklog = 1024

var ErrNotificationsNotTaken = errors.New("dbconnect: the listener's notifications were not taken as fast as they arrived")

func newClient(db *sql.DB, provider Provider, descriptor Descriptor) *Client {
	return &Client{db: db, provider: provider, descriptor: descriptor}
}

func NewClientForTesting(db *sql.DB) *Client {
	return newClient(db, ProviderPlainDSN, Descriptor{Host: "<testing>", Database: "<testing>"})
}

type Row struct {
	row      *sql.Row
	classify func(error) error
	err      error
	done     func(error)
}

func (r *Row) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	err := r.row.Scan(dest...)
	if r.done != nil {
		r.done(err)
	}
	if err == nil || errors.Is(err, sql.ErrNoRows) || r.classify == nil {
		return err
	}
	return r.classify(err)
}

type Rows struct {
	rows     *sql.Rows
	classify func(error) error
	done     func(error)
}

func (r *Rows) Next() bool {
	next := r.rows.Next()
	if !next && r.done != nil {
		r.done(r.rows.Err())
	}
	return next
}

func (r *Rows) Scan(dest ...any) error {
	return r.rows.Scan(dest...)
}

func (r *Rows) Err() error {
	err := r.rows.Err()
	if err != nil && r.done != nil {
		r.done(err)
	}
	if err == nil || r.classify == nil {
		return err
	}
	return r.classify(err)
}

func (r *Rows) Close() error {
	err := r.rows.Close()
	if r.done != nil {
		r.done(errors.Join(err, r.rows.Err()))
	}
	return err
}

type Tx struct {
	tx          *sql.Tx
	client      *Client
	operation   string
	afterCommit []func()
	cut         error
}

func (tx *Tx) failure(ctx context.Context) func(error) error {
	return func(err error) error {
		if tx.cut == nil {
			tx.cut = ctx.Err()
		}
		if tx.cut != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			err = errors.Join(tx.cut, err)
		}
		return tx.client.classifyRuntimeError(tx.operation, err)
	}
}

func (tx *Tx) AfterCommit(then func()) {
	tx.afterCommit = append(tx.afterCommit, then)
}

func (tx *Tx) committed() {
	for _, then := range tx.afterCommit {
		then()
	}
}

func NewTxForTesting(sqlTx *sql.Tx, client *Client, operation string) *Tx {
	return &Tx{tx: sqlTx, client: client, operation: operation}
}

func (tx *Tx) Exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	ctx, done := observeStatement(ctx, tx.operation)
	result, err := tx.tx.ExecContext(ctx, query, args...)
	done(err)
	if err != nil {
		return nil, tx.failure(ctx)(err)
	}
	return result, nil
}

func (tx *Tx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return tx.Exec(ctx, query, args...)
}

func (tx *Tx) Query(ctx context.Context, query string, args ...any) (*Rows, error) {
	ctx, done := observeStatement(ctx, tx.operation)
	rows, err := tx.tx.QueryContext(ctx, query, args...)
	if err != nil {
		done(err)
		return nil, tx.failure(ctx)(err)
	}
	return &Rows{rows: rows, classify: tx.failure(ctx), done: done}, nil
}

func (tx *Tx) QueryRows(ctx context.Context, query string, args ...any) (interface {
	Next() bool
	Scan(dest ...any) error
	Err() error
	Close() error
}, error) {
	return tx.Query(ctx, query, args...)
}

func (tx *Tx) QueryRow(ctx context.Context, query string, args ...any) *Row {
	ctx, done := observeStatement(ctx, tx.operation)
	row := tx.tx.QueryRowContext(ctx, query, args...)
	return observedRow(row, tx.failure(ctx), done)
}

func (tx *Tx) QueryRowScanner(ctx context.Context, query string, args ...any) interface {
	Scan(dest ...any) error
} {
	return tx.QueryRow(ctx, query, args...)
}

func (c *Client) VerifySchema(ctx context.Context) error {
	if err := storage.VerifySchema(ctx, c.db); err != nil {
		var schemaErr *storage.SchemaMigrationError
		if errors.As(err, &schemaErr) && schemaErr.Kind == storage.SchemaErrorUnreachable {
			return workload.WithStartupFailureCause(workload.StartupFailureCauseDependencyReadiness,
				diagnostic(c.provider, c.descriptor, PhaseVerifySchema, KindEndpointUnreachable, "", "schema verification could not reach the database", err))
		}
		return diagnostic(c.provider, c.descriptor, PhaseVerifySchema, KindSchemaVerificationFailed, "", "schema verification failed", err)
	}
	return nil
}

func (c *Client) VerifyRuntimeRole(ctx context.Context) error {
	if err := storage.VerifyRuntimeRole(ctx, c.db); err != nil {
		var roleErr *storage.RuntimeRoleError
		if errors.As(err, &roleErr) {
			return diagnostic(c.provider, c.descriptor, PhaseVerifyRuntimeRole, KindRuntimeRoleInvalid, "", "runtime role invalid", err)
		}
		return err
	}
	return nil
}

func (c *Client) Exec(ctx context.Context, operation string, query string, args ...any) (sql.Result, error) {
	if err := c.validateOperation(operation); err != nil {
		return nil, err
	}
	ctx, done := observeStatement(ctx, operation)
	result, err := c.db.ExecContext(ctx, query, args...)
	done(err)
	if err != nil {
		return nil, c.classifyRuntimeError(operation, err)
	}
	return result, nil
}

func (c *Client) Query(ctx context.Context, operation string, query string, args ...any) (*Rows, error) {
	if err := c.validateOperation(operation); err != nil {
		return nil, err
	}
	ctx, done := observeStatement(ctx, operation)
	rows, err := c.db.QueryContext(ctx, query, args...)
	if err != nil {
		done(err)
		return nil, c.classifyRuntimeError(operation, err)
	}
	return &Rows{rows: rows, classify: c.classifier(operation), done: done}, nil
}

func (c *Client) QueryRow(ctx context.Context, operation string, query string, args ...any) *Row {
	if err := c.validateOperation(operation); err != nil {
		return &Row{err: err}
	}
	ctx, done := observeStatement(ctx, operation)
	row := c.db.QueryRowContext(ctx, query, args...)
	return observedRow(row, c.classifier(operation), done)
}

func (c *Client) Listen(ctx context.Context, operation string, channel string, onReady func(), onNotification func(string)) error {
	var deliver func(string, string)
	if onNotification != nil {
		deliver = func(_, payload string) { onNotification(payload) }
	}
	return c.ListenChannels(ctx, operation, []string{channel}, onReady, deliver)
}

func (c *Client) ListenChannels(ctx context.Context, operation string, channels []string, onReady func(), onNotification func(channel, payload string)) error {
	if err := c.validateOperation(operation); err != nil {
		return err
	}
	if len(channels) == 0 {
		return errors.New("dbconnect: a notification channel is required")
	}
	for _, channel := range channels {
		if !notificationChannelPattern.MatchString(channel) {
			return errors.New("dbconnect: invalid notification channel")
		}
	}
	pool := c.listeners
	if pool == nil {
		pool = c.db
	}
	conn, err := pool.Conn(ctx)
	if err != nil {
		return c.classifyRuntimeError(operation, err)
	}
	release := sync.OnceFunc(func() { discardConn(conn) })
	defer release()

	if err := conn.Raw(func(raw any) error {
		_, err := notificationDriverConnection(raw)
		return err
	}); err != nil {
		return c.classifyRuntimeError(operation, err)
	}
	for _, channel := range channels {
		if _, err := conn.ExecContext(ctx, "LISTEN "+channel); err != nil {
			return c.classifyRuntimeError(operation, err)
		}
	}
	if onReady != nil {
		onReady()
	}
	waiting := make(chan *pgconn.Notification, NotificationBacklog)
	handed := make(chan struct{})
	var ended atomic.Bool
	go func() {
		defer close(handed)
		for notification := range waiting {
			if onNotification != nil && !ended.Load() {
				onNotification(notification.Channel, notification.Payload)
			}
		}
	}()
	err = conn.Raw(func(raw any) error {
		stdlibConn, err := notificationDriverConnection(raw)
		if err != nil {
			return err
		}
		for {
			notification, waitErr := stdlibConn.Conn().WaitForNotification(ctx)
			if waitErr != nil {
				return waitErr
			}
			select {
			case waiting <- notification:
			default:
				return ErrNotificationsNotTaken
			}
		}
	})
	ended.Store(true)
	close(waiting)
	release()
	<-handed
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return c.classifyRuntimeError(operation, err)
}

func notificationDriverConnection(raw any) (*stdlib.Conn, error) {
	switch conn := raw.(type) {
	case *stdlib.Conn:
		if conn != nil {
			return conn, nil
		}
	case *protectedConnection:
		if conn != nil && conn.Conn != nil {
			return conn.Conn, nil
		}
	}
	return nil, errors.New("dbconnect: notification listener requires the pgx stdlib driver")
}

func (c *Client) WithTx(ctx context.Context, operation string, opts *sql.TxOptions, fn func(*Tx) error) error {
	if err := c.validateOperation(operation); err != nil {
		return err
	}
	tx, err := c.db.BeginTx(ctx, opts)
	if err != nil {
		return c.classifyRuntimeError(operation, err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	wrapped := &Tx{tx: tx, client: c, operation: operation}
	outcome := fn(wrapped)
	if rolledBack, ok := rolledBackRefusalOf(outcome); ok {
		_ = tx.Rollback()
		committed = true
		_ = rolledBack.then(ctx, c)
		return rolledBack.err
	}
	refusal, err := committedRefusalOf(outcome)
	if err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return wrapped.failure(ctx)(err)
	}
	committed = true
	wrapped.committed()
	return refusal
}

func (c *Client) WithAdvisoryLock(ctx context.Context, operation string, category int32, resource int32, fn func() error) error {
	if err := c.validateOperation(operation); err != nil {
		return err
	}
	conn, err := c.db.Conn(ctx)
	if err != nil {
		return c.classifyRuntimeError(operation, err)
	}
	defer func() { _ = conn.Close() }()
	lockCtx, acquired := observeStatement(ctx, operation)
	_, err = conn.ExecContext(lockCtx, "SELECT pg_advisory_lock($1, $2)", category, resource)
	acquired(err)
	if err != nil {
		return c.classifyRuntimeError(operation, err)
	}
	unlocked := false
	defer func() {
		if !unlocked {
			_, _ = conn.ExecContext(context.Background(), "SELECT pg_advisory_unlock($1, $2)", category, resource)
		}
	}()
	if err := fn(); err != nil {
		return err
	}
	if _, err := conn.ExecContext(context.Background(), "SELECT pg_advisory_unlock($1, $2)", category, resource); err != nil {
		return c.classifyRuntimeError(operation, err)
	}
	unlocked = true
	return nil
}

func (c *Client) TryWithAdvisoryLock(ctx context.Context, operation string, category int32, resource int32, fn func() error) (bool, error) {
	if err := c.validateOperation(operation); err != nil {
		return false, err
	}
	conn, err := c.db.Conn(ctx)
	if err != nil {
		return false, c.classifyRuntimeError(operation, err)
	}
	defer func() { _ = conn.Close() }()
	var locked bool
	lockCtx, acquired := observeStatement(ctx, operation)
	err = conn.QueryRowContext(lockCtx, "SELECT pg_try_advisory_lock($1, $2)", category, resource).Scan(&locked)
	acquired(err)
	if err != nil {
		return false, c.classifyRuntimeError(operation, err)
	}
	if !locked {
		return false, nil
	}
	unlocked := false
	defer func() {
		if !unlocked {
			_, _ = conn.ExecContext(context.Background(), "SELECT pg_advisory_unlock($1, $2)", category, resource)
		}
	}()
	if err := fn(); err != nil {
		return true, err
	}
	if _, err := conn.ExecContext(context.Background(), "SELECT pg_advisory_unlock($1, $2)", category, resource); err != nil {
		return true, c.classifyRuntimeError(operation, err)
	}
	unlocked = true
	return true, nil
}

type SessionLockConn struct {
	conn      *sql.Conn
	client    *Client
	operation string
}

func (c *SessionLockConn) QueryRow(ctx context.Context, query string, args ...any) *Row {
	ctx, done := observeStatement(ctx, c.operation)
	row := c.conn.QueryRowContext(ctx, query, args...)
	return observedRow(row, c.client.classifier(c.operation), done)
}

const sessionLockReleaseTimeout = time.Second

func (c *Client) TryWithSessionLock(ctx context.Context, operation string, name string, fn func(*SessionLockConn) error) (bool, error) {
	if err := c.validateOperation(operation); err != nil {
		return false, err
	}
	conn, err := c.db.Conn(ctx)
	if err != nil {
		return false, c.classifyRuntimeError(operation, err)
	}
	var locked bool
	lockCtx, acquired := observeStatement(ctx, operation)
	err = conn.QueryRowContext(lockCtx, "SELECT pg_catalog.pg_try_advisory_lock(pg_catalog.hashtextextended($1, 0))", name).Scan(&locked)
	acquired(err)
	if err != nil {

		discardConn(conn)
		return false, c.classifyRuntimeError(operation, err)
	}
	if !locked {
		_ = conn.Close()
		return false, nil
	}
	fnErr := fn(&SessionLockConn{conn: conn, client: c, operation: operation})
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sessionLockReleaseTimeout)
	defer cancel()
	var unlocked bool
	unlockErr := conn.QueryRowContext(releaseCtx, "SELECT pg_catalog.pg_advisory_unlock(pg_catalog.hashtextextended($1, 0))", name).Scan(&unlocked)
	if unlockErr != nil || !unlocked {
		discardConn(conn)
		if unlockErr == nil {
			unlockErr = errors.New("dbconnect: session advisory lock was not held at release")
		}
		return true, errors.Join(fnErr, c.classifyRuntimeError(operation, unlockErr))
	}
	_ = conn.Close()
	return true, fnErr
}

func discardConn(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = conn.Close()
}

func (c *Client) WithWorkspaceTx(ctx context.Context, workspaceID string, operation string, fn func(*Tx) error) error {
	return c.withWorkspaceTx(ctx, workspaceID, operation, nil, fn, nil)
}

func (c *Client) WithWorkspaceReadOnlyTx(ctx context.Context, workspaceID string, operation string, fn func(*Tx) error) error {
	return c.withWorkspaceTx(ctx, workspaceID, operation, &sql.TxOptions{ReadOnly: true}, fn, nil)
}

func (c *Client) WithWorkspaceReadOnlyRepeatableReadTx(ctx context.Context, workspaceID string, operation string, fn func(*Tx) error) error {
	return c.withWorkspaceTx(ctx, workspaceID, operation, &sql.TxOptions{
		ReadOnly:  true,
		Isolation: sql.LevelRepeatableRead,
	}, fn, nil)
}

func (c *Client) WithWorkspaceTxAndCleanup(ctx context.Context, workspaceID string, operation string, fn func(*Tx) error, onCommitFailure func()) error {
	return c.withWorkspaceTx(ctx, workspaceID, operation, nil, fn, onCommitFailure)
}

func (c *Client) withWorkspaceTx(ctx context.Context, workspaceID string, operation string, opts *sql.TxOptions, fn func(*Tx) error, onCommitFailure func()) error {
	if workspaceID == "" {
		return errors.New("dbconnect: WithWorkspaceTx requires a non-empty workspace_id")
	}
	if err := c.validateOperation(operation); err != nil {
		return err
	}
	tx, err := c.db.BeginTx(ctx, opts)
	if err != nil {
		return c.classifyRuntimeError(operation, err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	scopeCtx, scoped := observeStatement(ctx, operation)
	_, err = tx.ExecContext(scopeCtx, "SELECT set_config('tetral.workspace_id', $1, true)", workspaceID)
	scoped(err)
	if err != nil {
		return c.classifyRuntimeError(operation, err)
	}
	wrapped := &Tx{tx: tx, client: c, operation: operation}
	outcome := fn(wrapped)
	if rolledBack, ok := rolledBackRefusalOf(outcome); ok {
		_ = tx.Rollback()
		committed = true
		_ = rolledBack.then(ctx, c)
		return rolledBack.err
	}
	refusal, err := committedRefusalOf(outcome)
	if err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		if onCommitFailure != nil {
			onCommitFailure()
		}
		return wrapped.failure(ctx)(err)
	}
	committed = true
	wrapped.committed()
	return refusal
}

type committedRefusal struct{ err error }

func (r committedRefusal) Error() string { return r.err.Error() }
func (r committedRefusal) Unwrap() error { return r.err }

func CommitThenRefuse(err error) error {
	return committedRefusal{err: err}
}

type rolledBackRefusal struct {
	then func(context.Context, *Client) error
	err  error
}

func (r rolledBackRefusal) Error() string { return r.err.Error() }
func (r rolledBackRefusal) Unwrap() error { return r.err }

func RollbackThenRefuse(then func(context.Context, *Client) error, err error) error {
	return rolledBackRefusal{then: then, err: err}
}

func rolledBackRefusalOf(err error) (rolledBackRefusal, bool) {
	var refusal rolledBackRefusal
	if err != nil && errors.As(err, &refusal) {
		return refusal, true
	}
	return rolledBackRefusal{}, false
}

func committedRefusalOf(err error) (error, error) {
	var refusal committedRefusal
	if err != nil && errors.As(err, &refusal) {
		return refusal.err, nil
	}
	return nil, err
}

func (c *Client) Ping(ctx context.Context) error {
	if err := c.db.PingContext(ctx); err != nil {
		return diagnostic(c.provider, c.descriptor, PhasePing, classifyOpenOrPingKind(err), "", "ping failed", err)
	}
	return nil
}

func (c *Client) Stats() sql.DBStats {
	if c == nil || c.db == nil {
		return sql.DBStats{}
	}
	return c.db.Stats()
}

func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.closeErr = c.db.Close()
		if c.listeners != nil {
			c.closeErr = errors.Join(c.closeErr, c.listeners.Close())
		}
		if c.closeResources != nil {
			c.closeErr = errors.Join(c.closeErr, c.closeResources())
		}
	})
	return c.closeErr
}

func observeStatement(ctx context.Context, operation string) (context.Context, func(error)) {
	started := time.Now()
	var span *workload.Span
	if workload.ContextTraceSampled(ctx) {
		ctx, span = workload.StartSpan(ctx, operation)
		span.SetString("db.operation.name", operation)
	}
	var once sync.Once
	return ctx, func(err error) {
		once.Do(func() {
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				span.SetFailure("database_error", "statement_failed")
			} else {
				err = nil
			}
			span.End()
			workload.CurrentTelemetry().ObserveStatement(ctx, operation, started, err)
		})
	}
}

func observedRow(row *sql.Row, classify func(error) error, done func(error)) *Row {
	if err := row.Err(); err != nil {
		done(err)
	}
	return &Row{row: row, classify: classify, done: done}
}

func (c *Client) classifier(operation string) func(error) error {
	return func(err error) error { return c.classifyRuntimeError(operation, err) }
}

func (c *Client) validateOperation(operation string) error {
	if err := validateOperationLabel(operation); err != nil {
		return diagnostic(c.provider, c.descriptor, PhaseRuntimeQuery, KindInternalError, "", "invalid operation label", err)
	}
	return nil
}

func (c *Client) classifyRuntimeError(operation string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return err
	}
	switch {
	case errors.Is(err, context.Canceled):
		return diagnostic(c.provider, c.descriptor, PhaseRuntimeQuery, KindCanceled, operation, "runtime query canceled", err)
	case errors.Is(err, context.DeadlineExceeded):
		return diagnostic(c.provider, c.descriptor, PhaseRuntimeQuery, KindTimeout, operation, "runtime query timed out", err)
	case errors.Is(err, driver.ErrBadConn):
		return diagnostic(c.provider, c.descriptor, PhaseRuntimeQuery, KindEndpointUnreachable, operation, "runtime connection failed", err)
	default:
		return err
	}
}
