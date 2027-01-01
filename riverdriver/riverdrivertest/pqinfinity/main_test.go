// Package pqinfinity_test tests queries that are sent Go's zero time for a missing
// one with lib/pq configured to encode it as `-infinity`, as some applications do.
// It's a separate package because that affects a whole process and can't be undone.
package pqinfinity_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/riverdriver/riverdatabasesql"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivershared/util/urlutil"
)

func TestMain(m *testing.M) {
	pq.EnableInfinityTs(time.Time{}, time.Date(10_000, 1, 1, 0, 0, 0, 0, time.UTC))
	m.Run()
}

// testTx returns an executor for a transaction on lib/pq, and its schema.
func testTx(ctx context.Context, t *testing.T) (riverdriver.Executor, string) {
	t.Helper()

	connector, err := pq.NewConnector(urlutil.DatabaseSQLCompatibleURL(riversharedtest.TestDatabaseURL()))
	require.NoError(t, err)

	stdPool := sql.OpenDB(connector)
	t.Cleanup(func() { require.NoError(t, stdPool.Close()) })

	driver := riverdatabasesql.New(stdPool)
	tx, schema := riverdbtest.TestTx(ctx, t, driver, nil)
	return driver.UnwrapExecutor(tx), schema
}
