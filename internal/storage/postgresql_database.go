package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

const envProductionDatabaseURL = "TETRAL_DATABASE_URL"

type PostgreSQLConnectionError struct {
	EnvVarName string
	Stage      string
	HostHint   string
	DBHint     string
}

func (e *PostgreSQLConnectionError) Error() string {
	switch e.Stage {
	case stageMissingDSN:
		return fmt.Sprintf("postgresql: %s is not set; provide a real PostgreSQL DSN", e.EnvVarName)
	case stageParse:
		return fmt.Sprintf("postgresql: parse %s failed (host=%s database=%s)", e.EnvVarName, e.HostHint, e.DBHint)
	case stageOpen:
		return fmt.Sprintf("postgresql: open %s failed (host=%s database=%s)", e.EnvVarName, e.HostHint, e.DBHint)
	case stagePing:
		return fmt.Sprintf("postgresql: ping %s failed (host=%s database=%s)", e.EnvVarName, e.HostHint, e.DBHint)
	case stageMigrate:
		return fmt.Sprintf("postgresql: migrate %s failed (host=%s database=%s)", e.EnvVarName, e.HostHint, e.DBHint)
	default:
		return fmt.Sprintf("postgresql: %s failed for %s (host=%s database=%s)", e.Stage, e.EnvVarName, e.HostHint, e.DBHint)
	}
}

const (
	stageMissingDSN = "missing_dsn"
	stageParse      = "parse"
	stageOpen       = "open"
	stagePing       = "ping"
	stageMigrate    = "migrate"
)

const (
	hostHintUnknown = "<unknown>"
	dbHintUnknown   = "<unknown>"
)

func OpenPostgreSQLDatabaseFromEnv(ctx context.Context) (*sql.DB, error) {
	return OpenPostgreSQLDatabase(ctx, envProductionDatabaseURL, os.Getenv(envProductionDatabaseURL))
}

func OpenPostgreSQLDatabase(ctx context.Context, envVarName string, dsn string) (*sql.DB, error) {
	if dsn == "" {
		return nil, &PostgreSQLConnectionError{
			EnvVarName: envVarName,
			Stage:      stageMissingDSN,
		}
	}

	cfg, err := configurePostgreSQLConnection(dsn)
	if err != nil {
		return nil, &PostgreSQLConnectionError{
			EnvVarName: envVarName,
			Stage:      stageParse,
			HostHint:   hostHintUnknown,
			DBHint:     dbHintUnknown,
		}
	}

	connector := stdlib.GetConnector(*cfg)
	db := sql.OpenDB(connector)

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		host, database := safeHostAndDatabase(cfg)
		return nil, &PostgreSQLConnectionError{
			EnvVarName: envVarName,
			Stage:      stagePing,
			HostHint:   host,
			DBHint:     database,
		}
	}

	return db, nil
}

func configurePostgreSQLConnection(dsn string) (*pgx.ConnConfig, error) {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("parse failed")
	}
	return cfg, nil
}

func safeHostAndDatabase(cfg *pgx.ConnConfig) (host string, database string) {
	host = cfg.Host
	if host == "" {
		host = hostHintUnknown
	}
	database = cfg.Database
	if database == "" {
		database = dbHintUnknown
	}
	return host, database
}
