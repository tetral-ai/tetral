package dbconnect

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

func IsNoRows(err error) bool {
	return errors.Is(err, sql.ErrNoRows)
}

func Transient(err error) bool {
	var diagnostic *DiagnosticError
	if errors.As(err, &diagnostic) {
		switch diagnostic.Kind {
		case KindEndpointUnreachable, KindTimeout, KindCanceled, KindTLSFailed:
			return true
		}
	}
	var pgError *pgconn.PgError
	if errors.As(err, &pgError) {
		switch {
		case strings.HasPrefix(pgError.Code, "08"), strings.HasPrefix(pgError.Code, "53"), strings.HasPrefix(pgError.Code, "57"):
			return true
		}
		switch pgError.Code {
		case "40001", "40P01", "55P03", "25006":
			return true
		}
		return false
	}
	return errors.Is(err, driver.ErrBadConn)
}
