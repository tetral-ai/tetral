package dbconnect

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const readOnlyNote = "tetral.read_only_seen"

func servedReadOnly(code, message string) bool {
	switch code {
	case "25006", "57P03":
		return true
	case "0A000":
		return strings.Contains(message, "during recovery")
	}
	return false
}

func noteReadOnlyConnection(conn *pgconn.PgConn, failure *pgconn.PgError) bool {
	if servedReadOnly(failure.Code, failure.Message) {
		conn.CustomData()[readOnlyNote] = true
	}
	return !strings.EqualFold(failure.Severity, "FATAL")
}

func stillReadOnly(ctx context.Context, conn *pgx.Conn) bool {
	noted := conn.PgConn().CustomData()
	if noted[readOnlyNote] != true {
		return false
	}
	delete(noted, readOnlyNote)
	var readOnly string
	if err := conn.QueryRow(ctx, "SELECT pg_catalog.current_setting('transaction_read_only')").Scan(&readOnly); err != nil {
		return true
	}
	return readOnly != "off"
}
