package riverdrivertest_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	_ "github.com/tursodatabase/libsql-client-go/libsql"
	"golang.org/x/sync/errgroup"
	_ "modernc.org/sqlite"
	_ "turso.tech/database/tursogo"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/riverdriver/riverdrivertest"
	"github.com/riverqueue/river/riverdriver/riversqlite"
	"github.com/riverqueue/river/rivermigrate"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivershared/util/randutil"
	"github.com/riverqueue/river/rivershared/util/testutil"
	"github.com/riverqueue/river/rivertype"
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

// Clients of a SQLite database take turns writing. With a busy timeout, a claim
// has to wait for its turn instead of failing, and never claim a job that another
// client already has.
func TestDriverRiverSQLiteJobGetAvailableConcurrentClients(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name     string
		openFunc sqliteOpenFunc
	}{
		{"ModernC", riversharedtest.DBPoolSQLite},
		{"Turso", riversharedtest.DBPoolTurso},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			const (
				numClients = 4
				numJobs    = 200
			)

			ctx := t.Context()

			// Each client gets its own connection, as if it were in its own process.
			var schema string
			riverdbtest.TestSchema(ctx, t, riversqlite.New(nil), &riverdbtest.TestSchemaOpts{
				DisableReuse: true,
				ProcurePool: func(ctx context.Context, newSchema string) (any, string) {
					schema = newSchema
					return testCase.openFunc(ctx, t, schema), ""
				},
			})
			execs := make([]riverdriver.Executor, numClients)
			for i := range execs {
				dbPool := testCase.openFunc(ctx, t, schema)
				_, err := dbPool.ExecContext(ctx, "PRAGMA busy_timeout = 10000")
				require.NoError(t, err)
				execs[i] = riversqlite.New(dbPool).GetExecutor()
			}

			require.NoError(t, execs[0].Exec(ctx, `
				WITH RECURSIVE numbers(number) AS (
					SELECT 1 UNION ALL SELECT number + 1 FROM numbers WHERE number < ?
				)
				INSERT INTO river_job (kind, scheduled_at)
				SELECT 'kind', datetime('now', '-1 hour') FROM numbers
			`, numJobs))

			var (
				claimedJobs = make([][]*rivertype.JobRow, numClients)
				errGroup    errgroup.Group
			)
			for i, exec := range execs {
				errGroup.Go(func() error {
					for {
						res, err := exec.JobGetAvailable(ctx, &riverdriver.JobGetAvailableParams{
							ClientID:       "client" + strconv.Itoa(i),
							MaxAttemptedBy: 10,
							MaxToLock:      3,
							Queue:          river.QueueDefault,
						})
						if err != nil || len(res.Jobs) < 1 {
							return err
						}
						claimedJobs[i] = append(claimedJobs[i], res.Jobs...)
					}
				})
			}
			require.NoError(t, errGroup.Wait())

			jobIDs := make(map[int64]struct{}, numJobs)
			for i, jobs := range claimedJobs {
				for _, job := range jobs {
					require.Equal(t, 1, job.Attempt)
					require.Equal(t, []string{"client" + strconv.Itoa(i)}, job.AttemptedBy)
					require.NotContains(t, jobIDs, job.ID)
					jobIDs[job.ID] = struct{}{}
				}
			}
			require.Len(t, jobIDs, numJobs)
		})
	}
}

// Checks that claiming jobs reads a bounded number of rows. SQLite chooses plans
// using statistics from ANALYZE, so check without them, with current ones, and
// with ones from before the table grew.
func TestDriverRiverSQLiteJobGetAvailableQueryPlan(t *testing.T) {
	t.Parallel()

	// The generated query is checked against its source by `make verify/sqlc`.
	source, err := os.ReadFile("../riversqlite/internal/dbsqlc/river_job.sql")
	require.NoError(t, err)
	_, query, found := strings.Cut(string(source), "-- name: JobGetAvailable :many\n")
	require.True(t, found)
	query, _, found = strings.Cut(query, ";")
	require.True(t, found)
	query = strings.ReplaceAll(query, "sqlc.narg('now')", "@now")

	// The driver replaces the value of `attempted_by`, so do the same.
	driverSource, err := os.ReadFile("../riversqlite/river_sqlite_driver.go")
	require.NoError(t, err)
	_, attemptedBySQL, found := strings.Cut(string(driverSource), "var jobGetAvailableAttemptedBySQL = strings.TrimSpace(`")
	require.True(t, found)
	attemptedBySQL, _, found = strings.Cut(attemptedBySQL, "`)")
	require.True(t, found)
	beforeClause, afterClause, found := strings.Cut(query, "/* TEMPLATE_BEGIN: attempted_by_clause */")
	require.True(t, found)
	_, afterClause, found = strings.Cut(afterClause, "/* TEMPLATE_END */")
	require.True(t, found)
	query = beforeClause + attemptedBySQL + afterClause

	setup := sqliteFixture(t, riversharedtest.DBPoolSQLite)

	for _, testCase := range []struct {
		name          string
		analyzeAfter  bool
		analyzeBefore bool
	}{
		{name: "CurrentStatistics", analyzeAfter: true},
		{name: "NoStatistics"},
		{name: "OutdatedStatistics", analyzeBefore: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			driver, _ := setup(ctx, t)
			exec := driver.GetExecutor()

			if testCase.analyzeBefore {
				// Distinct due times make the statistics say that a due time
				// identifies a job, which stops being true below.
				require.NoError(t, exec.Exec(ctx, `
					INSERT INTO river_job (finalized_at, kind, scheduled_at, state)
					SELECT datetime('now'), 'kind', datetime('now', '-' || value || ' seconds'), 'completed'
					FROM json_each('[1, 2, 3, 4, 5]')
				`))
				require.NoError(t, exec.Exec(ctx, "ANALYZE"))
			}

			// Completed jobs, more urgent jobs that aren't due yet, and due
			// jobs. Each group shares a due time.
			require.NoError(t, exec.Exec(ctx, `
				WITH RECURSIVE numbers(number) AS (
					SELECT 1 UNION ALL SELECT number + 1 FROM numbers WHERE number < 1000
				)
				INSERT INTO river_job (finalized_at, kind, priority, scheduled_at, state)
				SELECT datetime('now'), 'kind', 1, datetime('now', '-1 hour'), 'completed' FROM numbers
				UNION ALL
				SELECT NULL, 'kind', 1, datetime('now', '+1 hour'), 'available' FROM numbers
				UNION ALL
				SELECT NULL, 'kind', 2, datetime('now', '-1 hour'), 'available' FROM numbers
			`))
			if testCase.analyzeAfter {
				require.NoError(t, exec.Exec(ctx, "ANALYZE"))
			}

			tx, err := exec.Begin(ctx)
			require.NoError(t, err)
			defer tx.Rollback(ctx)
			rows, err := driver.UnwrapTx(tx).QueryContext(ctx, "EXPLAIN QUERY PLAN "+query,
				sql.Named("attempted_by", "client"),
				sql.Named("kind", []byte(`["kind"]`)),
				sql.Named("kind_filter", true),
				sql.Named("max_attempted_by", 10),
				sql.Named("max_to_lock", 10),
				sql.Named("now", nil),
				sql.Named("queue", river.QueueDefault),
			)
			require.NoError(t, err)
			defer rows.Close()

			var plan []string
			for rows.Next() {
				var (
					detail               string
					id, parentID, unused int
				)
				require.NoError(t, rows.Scan(&id, &parentID, &unused, &detail))
				// Leaves out reading the list of kinds, which is a parameter, and
				// subqueries that trim and sort one job's attempted_by.
				if strings.Contains(detail, "river_job") || (parentID == 0 && strings.Contains(detail, "TEMP B-TREE")) {
					plan = append(plan, detail)
				}
			}
			require.NoError(t, rows.Err())

			// Jobs are only read by due time within each priority, and in order,
			// so that reading stops at the limit.
			require.Equal(t, []string{
				"SEARCH river_job USING INDEX river_job_prioritized_fetching_index (state=? AND queue=? AND priority=? AND scheduled_at<?)",
			}, plan)
		})
	}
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
