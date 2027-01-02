package riverdriver

import (
	"errors"
	"strings"
)

// InterpretPostgresError makes an error from Postgres match ErrStatementRejected
// or ErrStatementTimeout if it's one of those, and returns any other unchanged.
// It works with errors from any package that exposes their SQLSTATE, like pgx and
// lib/pq.
//
// API is not stable. DO NOT USE.
func InterpretPostgresError(err error) error {
	postgresErr, ok := errors.AsType[interface {
		error
		SQLState() string
	}](err)
	if !ok {
		return err
	}

	state := postgresErr.SQLState()
	switch state {
	case "55P03", // lock_not_available, including from `lock_timeout`
		"57014": // query_canceled, including from `statement_timeout`
		return &statementError{error: err, kind: ErrStatementTimeout}
	}

	switch state[:min(len(state), 2)] { // error class
	case "22", // data exception, including a null character
		"23", // integrity constraint violation
		"44", // check option violation
		"54", // program limit exceeded, including JSON that's nested too deeply
		"P0": // raised by a trigger or function
		return &statementError{error: err, kind: ErrStatementRejected}
	}

	return err
}

// InterpretSQLiteError makes an error from SQLite match ErrStatementRejected if
// it's one, and returns any other unchanged. It works with errors from any package
// that exposes their result code, like modernc.org/sqlite, and with Turso's.
//
// API is not stable. DO NOT USE.
func InterpretSQLiteError(err error) error {
	sqliteErr, ok := errors.AsType[interface {
		error
		Code() int
	}](err)
	if !ok {
		if isTursoRejection(err) {
			return &statementError{error: err, kind: ErrStatementRejected}
		}
		return err
	}

	switch sqliteErr.Code() & 0xff { // primary result code
	case 1: // SQLITE_ERROR, including malformed JSON, but also an unknown table
		if strings.Contains(sqliteErr.Error(), "no such ") {
			return err
		}
		return &statementError{error: err, kind: ErrStatementRejected}
	case 18, // SQLITE_TOOBIG
		19, // SQLITE_CONSTRAINT
		20: // SQLITE_MISMATCH
		return &statementError{error: err, kind: ErrStatementRejected}
	}

	return err
}

// isTursoRejection returns whether an error is from Turso's driver, and for a
// rejected value. Turso's errors have no result code. Instead, each wraps one for
// its category, which is recognized by its text because importing the driver would
// also bring in its native libraries.
func isTursoRejection(err error) bool {
	for category := err; category != nil; category = errors.Unwrap(category) {
		switch category.Error() {
		case "turso: constraint failed": // ErrTursoConstraint
			return true
		case "turso: error": // ErrTursoGeneric, for anything without its own category
			return strings.HasSuffix(err.Error(), "malformed JSON")
		}
	}
	return false
}

// statementError makes a database's error match one of River's own as well,
// without changing its message.
type statementError struct {
	error

	kind error
}

func (e *statementError) Unwrap() []error { return []error{e.error, e.kind} }
