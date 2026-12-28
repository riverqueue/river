package riversharedtest

import (
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/riverqueue/river/rivershared/baseservice"
	"github.com/riverqueue/river/rivershared/slogtest"
	"github.com/riverqueue/river/rivershared/util/testutil"
)

// BaseServiceArchetype returns a new base service suitable for use in tests.
// Returns a new instance so that it's not possible to accidentally taint a
// shared object.
func BaseServiceArchetype(tb testing.TB) *baseservice.Archetype {
	tb.Helper()

	return &baseservice.Archetype{
		Logger: Logger(tb),
		Time:   &TimeStub{},
	}
}

// A pool and sync.Once to initialize it, invoked by TestTx. Once open, this
// pool is never explicitly closed, instead closing implicitly as the package
// tests finish.
var (
	dbPool     *pgxpool.Pool //nolint:gochecknoglobals
	dbPoolOnce sync.Once     //nolint:gochecknoglobals
)

// DBPool gets a lazily initialized database pool for `TEST_DATABASE_URL` or
// `river_test` if the former isn't specified.
func DBPool(ctx context.Context, tb testing.TB) *pgxpool.Pool {
	tb.Helper()

	dbPoolOnce.Do(func() {
		config, err := pgxpool.ParseConfig(TestDatabaseURL())
		require.NoError(tb, err)

		config.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
			// Empty the search path so that tests using riverdbtest are
			// forced to pass a schema to clients and any other database
			// operations they invoke. Calls do not accidentally fall back to a
			// default schema, which would potentially hide bugs where we
			// weren't properly referencing a schema explicitly.
			_, err := conn.Exec(ctx, "SET search_path TO ''")

			// This should not be a `require` because the callback may run long
			// after the original test has completed.
			if err != nil && !errors.Is(err, context.Canceled) {
				panic(err)
			}

			return nil
		}

		dbPool, err = pgxpool.NewWithConfig(ctx, config)
		require.NoError(tb, err)
	})
	require.NotNil(tb, dbPool) // die in case initial connect from another test failed

	return dbPool
}

// DBPoolClone returns a disposable clone of DBPool. Share resources by using
// DBPool when possible, but this is useless for areas like stress tests where
// context cancellations are likely to end up closing the pool.
//
// Unlike DBPool, adds a test cleanup hook that closes the pool after run.
func DBPoolClone(ctx context.Context, tb testing.TB) *pgxpool.Pool {
	tb.Helper()

	dbPool := DBPool(ctx, tb)

	config := dbPool.Config()
	config.MaxConns = 4 // dramatically reduce max allowed conns for clones so we they don't clobber the database server

	var err error
	dbPool, err = pgxpool.NewWithConfig(ctx, config)
	require.NoError(tb, err)

	tb.Cleanup(dbPool.Close)

	return dbPool
}

// DBPoolLibSQL gets a database pool appropriate for use with libSQL (a SQLite
// fork) in testing.
func DBPoolLibSQL(ctx context.Context, tb testing.TB, schema string) *sql.DB {
	tb.Helper()

	return dbPoolSQLite(tb, schema, "libsql")
}

// DBPoolSQLite gets a database pool appropriate for use with SQLite in testing.
func DBPoolSQLite(ctx context.Context, tb testing.TB, schema string) *sql.DB {
	tb.Helper()

	return dbPoolSQLite(tb, schema, "sqlite")
}

// DBPoolTurso gets a database pool appropriate for use with Turso in testing.
func DBPoolTurso(ctx context.Context, tb testing.TB, schema string) *sql.DB {
	tb.Helper()

	return dbPoolSQLite(tb, schema, "turso")
}

func dbPoolSQLite(tb testing.TB, schema, driverName string) *sql.DB {
	tb.Helper()

	// Keep file-backed WAL databases for locking, rollback, and persistence
	// across pool opens. These disposable fixtures don't need power-loss
	// durability. Syncing each commit and checkpoint can stall the whole
	// suite on slow CI disks.
	dir, err := testutil.SQLiteTestDir()
	require.NoError(tb, err)
	dsn := filepath.Join(dir, schema+".sqlite3")
	if driverName != "turso" {
		// libSQL delegates file URLs to the registered SQLite driver. Apply
		// both pragmas on every connection, including after cancellation.
		// ModernC sorts _pragma values, then applies _journal_mode.
		// Disable sync before the initial switch to WAL, which also writes.
		fileURL := url.URL{Path: filepath.ToSlash(dsn), RawQuery: "_pragma=synchronous(OFF)&_journal_mode=WAL", Scheme: "file"}
		dsn = fileURL.String()
	}

	dbPool, err := sql.Open(driverName, dsn)
	require.NoError(tb, err)
	if driverName == "turso" {
		// Turso ignores DSN pragmas. Use the registered driver so this
		// package doesn't need to import the native Turso bindings.
		connector := &tursoTestConnector{driver: dbPool.Driver(), dsn: dsn}
		require.NoError(tb, dbPool.Close())
		dbPool = sql.OpenDB(connector)
	}
	tb.Cleanup(func() { require.NoError(tb, dbPool.Close()) })

	// River does enough concurrent work that given multiple active SQLite
	// connections, it'll immediately start erroring with "database is locked
	// (5) (SQLITE_BUSY)" because SQLite can only handle one operation at a time
	// and explicitly errors if another is in flight. To prevent this problem,
	// we constrain the maximum pool size to 1 so it limits concurrent access
	// for us.
	//
	// I've seen some broad recommendations that it might be better to
	// always set maximum connections for a single SQLite database to 1
	// anyway. See for example:
	//
	// https://news.ycombinator.com/item?id=30369095
	//
	// An alternative approach is to increase `PRAGMA busy_timeout`, but I've
	// found that we still run into `SQLITE_BUSY` errors with that at higher
	// iteration counts like `-run TestClientWithDriverRiverSQLite -count 100`.
	dbPool.SetMaxOpenConns(1)

	return dbPool
}

// Turso can discard a connection after a canceled BEGIN. Apply the fixture
// setting to each replacement before database/sql can hand it to a test.
type tursoTestConnector struct {
	driver driver.Driver
	dsn    string
}

func (c *tursoTestConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.driver.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	exec, ok := conn.(driver.ExecerContext)
	if !ok {
		_ = conn.Close()
		return nil, errors.New("test connection for Turso does not support ExecContext")
	}
	if _, err := exec.ExecContext(ctx, "PRAGMA synchronous = OFF", nil); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

func (c *tursoTestConnector) Driver() driver.Driver { return c.driver }

// Logger returns a logger suitable for use in tests.
//
// Defaults to informational verbosity. If env is set with `RIVER_DEBUG=true`,
// debug level verbosity is activated.
func Logger(tb testing.TB) *slog.Logger {
	tb.Helper()

	if os.Getenv("RIVER_DEBUG") == "1" || os.Getenv("RIVER_DEBUG") == "true" {
		return slogtest.NewLogger(tb, &slog.HandlerOptions{Level: slog.LevelDebug})
	}

	return slogtest.NewLogger(tb, nil)
}

// LoggerWarn returns a logger suitable for use in tests which outputs only at
// warn or above. Useful in tests where particularly noisy log output is
// expected.
func LoggerWarn(tb testutil.TestingTB) *slog.Logger {
	tb.Helper()
	return slogtest.NewLogger(tb, &slog.HandlerOptions{Level: slog.LevelWarn})
}

// TestDatabaseURL returns `TEST_DATABASE_URL` or a default URL pointing to
// `river_test` and with suitable connection configuration defaults.
func TestDatabaseURL() string {
	return cmp.Or(
		os.Getenv("TEST_DATABASE_URL"),

		// 100 conns is the default maximum for Homebrew.
		//
		// It'd be nice to be able to set this number really high because it'd
		// mean less waiting time acquiring connections in tests, but with
		// default settings, contention between tests/test packages leading to
		// exhausion on the Postgres server is definitely a problem. At numbers
		// >75 I started seeing a lot of errors between tests within a single
		// package, and worse yet, at numbers >=20 I saw major problems between
		// packages (i.e. as parallel packages run at the same time).
		//
		// 15 is about as high as I found I could set it while keeping test runs
		// stable. This could be much higher in areas where we know Postgres is
		// configured with more allowed max connections.
		"postgres://localhost:5432/river_test?pool_max_conns=15&sslmode=disable",
	)
}

// TimeStub implements baseservice.TimeGeneratorWithStub to allow time to be
// stubbed in tests.
//
// It exists separately from rivertest.TimeStub to avoid a circular dependency.
type TimeStub struct {
	mu  sync.RWMutex
	now *time.Time
}

func (t *TimeStub) Now() time.Time {
	t.mu.RLock()
	defer t.mu.RUnlock()

	if t.now == nil {
		return time.Now()
	}

	return *t.now
}

func (t *TimeStub) NowOrNil() *time.Time {
	t.mu.RLock()
	defer t.mu.RUnlock()

	return t.now
}

func (t *TimeStub) StubNow(now time.Time) time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.now = &now
	return now
}

// WaitOrTimeout tries to wait on the given channel for a value to come through,
// and returns it if one does, but times out after a reasonable amount of time.
// Useful to guarantee that test cases don't hang forever, even in the event of
// something wrong.
func WaitOrTimeout[T any](tb testing.TB, waitChan <-chan T) T {
	tb.Helper()

	timeout := WaitTimeout()

	select {
	case value := <-waitChan:
		return value
	case <-time.After(timeout):
		require.FailNowf(tb, "WaitOrTimeout timed out",
			"WaitOrTimeout timed out after waiting %s", timeout)
	}
	return *new(T) // unreachable
}

// WaitOrTimeoutN tries to wait on the given channel for N values to come
// through, and returns it if they do, but times out after a reasonable amount
// of time.  Useful to guarantee that test cases don't hang forever, even in the
// event of something wrong.
func WaitOrTimeoutN[T any](tb testutil.TestingTB, waitChan <-chan T, numValues int) []T {
	tb.Helper()

	var (
		timeout  = WaitTimeout()
		deadline = time.Now().Add(timeout)
		values   = make([]T, 0, numValues)
	)

	for {
		select {
		case value := <-waitChan:
			values = append(values, value)

			if len(values) >= numValues {
				return values
			}

		case <-time.After(time.Until(deadline)):
			require.FailNowf(tb, "WaitOrTimeout timed out",
				"WaitOrTimeout timed out after waiting %s (received %d value(s), wanted %d)", timeout, len(values), numValues)
			return nil
		}
	}
}

// WaitTimeout returns a duration broadly appropriate for waiting on an expected
// event in a test, and which is used for `TestSignal.WaitOrTimeout` in the main
// package and `WaitOrTimeout` above. Its main purpose is to allow a little
// extra leeway in GitHub Actions where we occasionally seem to observe subpar
// performance which leads to timeouts and test intermittency, while still
// keeping a tight a timeout for local test runs where this is never a problem.
//
// The implementation lives in testutil so that testsignal, which is compiled
// into production binaries, can use it without importing this package.
func WaitTimeout() time.Duration {
	return testutil.WaitTimeout()
}

var IgnoredKnownGoroutineLeaks = []goleak.Option{ //nolint:gochecknoglobals
	// This goroutine contains a 500 ms uninterruptible sleep that may still be
	// running by the time the test suite finishes and cause a failure. This
	// might be something that should be fixed in pgx, but ignore it for the
	// time being lest we have intermittent tests.
	//
	// We opened an issue on pgx, but it may or may not be one that gets fixed:
	//
	// https://github.com/jackc/pgx/issues/1641
	goleak.IgnoreTopFunction("github.com/jackc/pgx/v5/pgxpool.(*Pool).backgroundHealthCheck"),

	// Similar to the above, may be sitting in a sleep when the program finishes
	// and there's not much we can do about it.
	goleak.IgnoreAnyFunction("github.com/jackc/pgx/v5/pgxpool.(*Pool).triggerHealthCheck.func1"),

	goleak.IgnoreAnyFunction("database/sql.(*DB).connectionOpener"),
}

// WrapTestMain performs some common setup and teardown that should be shared
// amongst all packages. e.g. Configures a manager for test databases on setup,
// and checks for no goroutine leaks on teardown.
func WrapTestMain(m *testing.M) {
	status := m.Run()
	if dbPool != nil {
		dbPool.Close()
	}

	if status == 0 {
		if err := goleak.Find(IgnoredKnownGoroutineLeaks...); err != nil {
			fmt.Fprintf(os.Stderr, "goleak: Errors on successful test run: %v\n", err)
			status = 1
		}
	}

	os.Exit(status)
}
