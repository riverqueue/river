package riverdriver

import (
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInterpretPostgresError(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		code string
		kind error
		name string
	}{
		{code: "22P05", kind: ErrStatementRejected, name: "NullCharacter"},
		{code: "23514", kind: ErrStatementRejected, name: "CheckViolation"},
		{code: "44000", kind: ErrStatementRejected, name: "CheckOptionViolation"},
		{code: "54001", kind: ErrStatementRejected, name: "JSONTooDeep"},
		{code: "P0001", kind: ErrStatementRejected, name: "RaisedByTrigger"},

		{code: "55P03", kind: ErrStatementTimeout, name: "LockTimeout"},
		{code: "57014", kind: ErrStatementTimeout, name: "StatementTimeout"},

		{code: "", name: "NoCode"},
		{code: "08006", name: "ConnectionFailure"},
		{code: "40P01", name: "Deadlock"},
		{code: "42P01", name: "UnknownTable"},
		{code: "57P01", name: "ShuttingDown"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			requireStatementErrorKind(t, tt.kind, postgresStubError(tt.code), InterpretPostgresError)
		})
	}

	t.Run("NotFromPostgres", func(t *testing.T) {
		t.Parallel()

		require.Equal(t, io.ErrUnexpectedEOF, InterpretPostgresError(io.ErrUnexpectedEOF))
		require.NoError(t, InterpretPostgresError(nil))
	})
}

func TestInterpretSQLiteError(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		err  sqliteStubError
		kind error
		name string
	}{
		{err: sqliteStubError{code: 1, message: "malformed JSON"}, kind: ErrStatementRejected, name: "MalformedJSON"},
		{err: sqliteStubError{code: 18}, kind: ErrStatementRejected, name: "TooBig"},
		{err: sqliteStubError{code: 19 | 1<<8}, kind: ErrStatementRejected, name: "CheckViolation"},
		{err: sqliteStubError{code: 20}, kind: ErrStatementRejected, name: "Mismatch"},

		{err: sqliteStubError{code: 1, message: "no such table: river_job"}, name: "UnknownTable"},
		{err: sqliteStubError{code: 5}, name: "Busy"},
		{err: sqliteStubError{code: 10 | 1<<8}, name: "ReadFailure"},
		{err: sqliteStubError{code: 13}, name: "Full"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			requireStatementErrorKind(t, tt.kind, tt.err, InterpretSQLiteError)
		})
	}

	for _, tt := range []struct {
		err  tursoStubError
		kind error
		name string
	}{
		{err: tursoStubError{"turso: constraint failed", "CHECK constraint failed"}, kind: ErrStatementRejected, name: "TursoCheckViolation"},
		{err: tursoStubError{"turso: error", "Parse error: malformed JSON"}, kind: ErrStatementRejected, name: "TursoMalformedJSON"},

		{err: tursoStubError{"turso: database is busy", "database is locked"}, name: "TursoBusy"},
		{err: tursoStubError{"turso: error", "Database schema changed"}, name: "TursoSchemaChanged"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			requireStatementErrorKind(t, tt.kind, tt.err, InterpretSQLiteError)
		})
	}

	t.Run("NotFromSQLite", func(t *testing.T) {
		t.Parallel()

		require.Equal(t, io.ErrUnexpectedEOF, InterpretSQLiteError(io.ErrUnexpectedEOF))
		require.NoError(t, InterpretSQLiteError(nil))
	})
}

// requireStatementErrorKind verifies that an interpreted error matches the given
// kind and no other, and still has the original's message and type.
func requireStatementErrorKind[TError error](t *testing.T, kind error, err TError, interpretFunc func(err error) error) {
	t.Helper()

	wrappedErr := fmt.Errorf("error setting job state: %w", err)

	interpretedErr := interpretFunc(wrappedErr)
	require.EqualError(t, interpretedErr, wrappedErr.Error())
	originalErr, ok := errors.AsType[TError](interpretedErr)
	require.True(t, ok)
	require.Equal(t, err, originalErr)

	require.Equal(t, kind == ErrStatementRejected, errors.Is(interpretedErr, ErrStatementRejected)) //nolint:errorlint
	require.Equal(t, kind == ErrStatementTimeout, errors.Is(interpretedErr, ErrStatementTimeout))   //nolint:errorlint
}

// postgresStubError is an error with a SQLSTATE, like pgx's and lib/pq's.
type postgresStubError string

func (e postgresStubError) Error() string    { return "SQLSTATE " + string(e) }
func (e postgresStubError) SQLState() string { return string(e) }

// sqliteStubError is an error with a SQLite result code, like modernc's.
type sqliteStubError struct {
	code    int
	message string
}

func (e sqliteStubError) Code() int     { return e.code }
func (e sqliteStubError) Error() string { return fmt.Sprintf("%s (%d)", e.message, e.code) }

// tursoStubError is an error that wraps one for its category, like Turso's.
type tursoStubError struct{ category, message string }

func (e tursoStubError) Error() string { return e.category + ": " + e.message }
func (e tursoStubError) Unwrap() error { return errors.New(e.category) }
