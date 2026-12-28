package riverdrivertest_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	_ "github.com/tursodatabase/libsql-client-go/libsql"
	_ "modernc.org/sqlite"
	_ "turso.tech/database/tursogo"

	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/riverdriver/riverdrivertest"
	"github.com/riverqueue/river/riverdriver/riversqlite"
	"github.com/riverqueue/river/rivermigrate"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivershared/util/randutil"
	"github.com/riverqueue/river/rivershared/util/testutil"
)

type sqliteOpenFunc func(context.Context, testing.TB, string) *sql.DB

// Migrate once per suite with the actual driver. Each test gets its own
// writable file, even if a previous test failed or left a transaction open.
func sqliteFixture(t *testing.T, openFunc sqliteOpenFunc) func(context.Context, *testing.T) (riverdriver.Driver[*sql.Tx], string) {
	t.Helper()

	dir, err := testutil.SQLiteTestDir()
	require.NoError(t, err)
	var (
		pool     *sql.DB
		template string
	)
	riverdbtest.TestSchema(t.Context(), t, riversqlite.New(nil), &riverdbtest.TestSchemaOpts{
		DisableReuse: true,
		ProcurePool: func(ctx context.Context, schema string) (any, string) {
			template = schema
			pool = openFunc(ctx, t, schema)
			return pool, ""
		},
	})

	// Turso can leave committed pages in the WAL after Close. Checkpoint
	// explicitly, then close before reading the file outside SQLite.
	path := filepath.Join(dir, template+".sqlite3")
	var busy, pages, checkpointed int
	require.NoError(t, pool.QueryRowContext(t.Context(), "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &pages, &checkpointed))
	require.Zero(t, busy)
	require.Equal(t, pages, checkpointed)
	require.NoError(t, pool.Close())
	if info, err := os.Stat(path + "-wal"); !os.IsNotExist(err) {
		require.NoError(t, err)
		require.Zero(t, info.Size())
	}
	data, err := os.ReadFile(path)
	require.NoError(t, err)

	return func(ctx context.Context, t *testing.T) (riverdriver.Driver[*sql.Tx], string) {
		t.Helper()

		file, err := os.CreateTemp(dir, template+"-*.sqlite3")
		require.NoError(t, err)
		// Register removal before opening the pool so cleanup closes it first.
		schema := strings.TrimSuffix(filepath.Base(file.Name()), ".sqlite3")
		driver := riversqlite.New(nil)
		t.Cleanup(func() {
			require.NoError(t, driver.GetExecutor().SchemaDrop(context.WithoutCancel(ctx), &riverdriver.SchemaDropParams{Schema: schema}))
		})

		_, err = file.Write(data)
		closeErr := file.Close()
		require.NoError(t, err)
		require.NoError(t, closeErr)
		require.NoError(t, driver.PoolSet(openFunc(ctx, t, schema)))
		return driver, ""
	}
}

func TestClientWithDriverRiverLibSQL(t *testing.T) {
	t.Parallel()

	riverdrivertest.ExerciseClient(context.Background(), t, sqliteFixture(t, riversharedtest.DBPoolLibSQL))
}

func TestClientWithDriverRiverSQLiteModernC(t *testing.T) {
	t.Parallel()

	riverdrivertest.ExerciseClient(context.Background(), t, sqliteFixture(t, riversharedtest.DBPoolSQLite))
}

func TestClientWithDriverRiverTurso(t *testing.T) {
	t.Parallel()

	riverdrivertest.ExerciseClient(context.Background(), t, sqliteFixture(t, riversharedtest.DBPoolTurso))
}

func TestDriverRiverLiteLibSQL(t *testing.T) {
	t.Parallel()

	exerciseSQLite(t, riversharedtest.DBPoolLibSQL)
}

func TestDriverRiverSQLiteModernC(t *testing.T) {
	t.Parallel()

	exerciseSQLite(t, riversharedtest.DBPoolSQLite)
}

func TestDriverRiverTurso(t *testing.T) {
	t.Parallel()

	exerciseSQLite(t, riversharedtest.DBPoolTurso)
}

func exerciseSQLite(t *testing.T, openFunc sqliteOpenFunc) {
	t.Helper()

	setup := sqliteFixture(t, openFunc)
	riverdrivertest.Exercise(context.Background(), t,
		func(ctx context.Context, t *testing.T, opts *riverdbtest.TestSchemaOpts) (riverdriver.Driver[*sql.Tx], string) {
			t.Helper()

			if opts == nil {
				return setup(ctx, t)
			}

			// Migration tests need the requested starting version, including
			// empty databases. Never check their files back into the idle pool.
			custom := *opts
			custom.DisableReuse = true
			custom.ProcurePool = func(ctx context.Context, schema string) (any, string) {
				return openFunc(ctx, t, schema), ""
			}
			driver := riversqlite.New(nil)
			return driver, riverdbtest.TestSchema(ctx, t, driver, &custom)
		},
		func(ctx context.Context, t *testing.T) (riverdriver.Executor, riverdriver.Driver[*sql.Tx]) {
			t.Helper()

			driver, _ := setup(ctx, t)
			tx, err := driver.GetExecutor().Begin(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, tx.Rollback(context.WithoutCancel(ctx))) })
			return driver.UnwrapExecutor(driver.UnwrapTx(tx)), driver
		})
}

func TestSQLiteFixture(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name     string
		openFunc sqliteOpenFunc
	}{
		{"LibSQL", riversharedtest.DBPoolLibSQL},
		{"ModernC", riversharedtest.DBPoolSQLite},
		{"Turso", riversharedtest.DBPoolTurso},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			setup := sqliteFixture(t, testCase.openFunc)
			first, _ := setup(ctx, t)

			require.NoError(t, first.GetExecutor().Exec(ctx, "CREATE TABLE fixture (value INTEGER)"))

			second, _ := setup(ctx, t)
			exec := second.GetExecutor()
			var result string
			require.NoError(t, exec.QueryRow(ctx, "PRAGMA integrity_check").Scan(&result))
			require.Equal(t, "ok", result)
			require.NoError(t, exec.QueryRow(ctx, "PRAGMA journal_mode").Scan(&result))
			require.Equal(t, "wal", result)
			exists, err := exec.TableExists(ctx, &riverdriver.TableExistsParams{Table: "fixture"})
			require.NoError(t, err)
			require.False(t, exists)

			migrator, err := rivermigrate.New(second, nil)
			require.NoError(t, err)
			applied, err := migrator.Migrate(ctx, rivermigrate.DirectionUp, nil)
			require.NoError(t, err)
			require.Empty(t, applied.Versions)
		})
	}
}

func TestSQLiteSchemaDrop(t *testing.T) {
	t.Parallel()

	dir, err := testutil.SQLiteTestDir()
	require.NoError(t, err)
	schema := "drop_" + randutil.Hex(8)
	path := filepath.Join(dir, schema+".sqlite3")
	suffixes := []string{"", "-journal", "-shm", "-wal"}
	for _, suffix := range suffixes {
		require.NoError(t, os.WriteFile(path+suffix, nil, 0o600))
	}

	exec := riversqlite.New(nil).GetExecutor()
	require.NoError(t, exec.SchemaDrop(t.Context(), &riverdriver.SchemaDropParams{Schema: schema}))
	for _, suffix := range suffixes {
		require.NoFileExists(t, path+suffix)
	}
}

func TestSQLiteTestPool(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name     string
		openFunc sqliteOpenFunc
	}{
		{"LibSQL", riversharedtest.DBPoolLibSQL},
		{"ModernC", riversharedtest.DBPoolSQLite},
		{"Turso", riversharedtest.DBPoolTurso},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()

			// A temporary directory can contain characters reserved in file URLs.
			schema := "fixture % #" + randutil.Hex(8)
			checkPool := func(pool *sql.DB) {
				t.Helper()

				require.Equal(t, 1, pool.Stats().MaxOpenConnections)
				var journalMode string
				require.NoError(t, pool.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&journalMode))
				require.Equal(t, "wal", journalMode)
				var synchronous int
				require.NoError(t, pool.QueryRowContext(ctx, "PRAGMA synchronous").Scan(&synchronous))
				require.Zero(t, synchronous)
			}

			open := func() *sql.DB {
				t.Helper()

				pool := testCase.openFunc(ctx, t, schema)
				checkPool(pool)
				return pool
			}

			requireCommittedOnly := func() {
				t.Helper()

				reader := open()
				var sum int
				require.NoError(t, reader.QueryRowContext(ctx, "SELECT sum(value) FROM fixture").Scan(&sum))
				require.Equal(t, 1, sum)
				require.NoError(t, reader.Close())
			}

			pool := open()
			conn, err := pool.Conn(ctx)
			require.NoError(t, err)
			require.ErrorIs(t, conn.Raw(func(any) error { return driver.ErrBadConn }), driver.ErrBadConn)
			checkPool(pool)

			_, err = pool.ExecContext(ctx, "CREATE TABLE fixture (value INTEGER)")
			require.NoError(t, err)
			_, err = pool.ExecContext(ctx, "INSERT INTO fixture VALUES (1)")
			require.NoError(t, err)
			tx, err := pool.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer tx.Rollback()
			_, err = tx.ExecContext(ctx, "INSERT INTO fixture VALUES (2)")
			require.NoError(t, err)

			// An independent WAL reader can see the committed row even
			// while the writer holds the transaction open.
			requireCommittedOnly()

			// A competing writer must wait for the transaction to end.
			contender := open()
			_, err = contender.ExecContext(ctx, "PRAGMA busy_timeout = 0")
			require.NoError(t, err)
			const update = "UPDATE fixture SET value = value"
			_, err = contender.ExecContext(ctx, update)
			require.Error(t, err)
			require.NoError(t, tx.Rollback())
			_, err = contender.ExecContext(ctx, update)
			require.NoError(t, err)
			require.NoError(t, contender.Close())
			require.NoError(t, pool.Close())

			// Committed data persists across pool closes.
			requireCommittedOnly()
		})
	}
}
