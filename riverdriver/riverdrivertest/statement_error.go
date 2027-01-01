package riverdrivertest

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivershared/testfactory"
	"github.com/riverqueue/river/rivershared/util/dbutil"
	"github.com/riverqueue/river/rivertype"
)

// exerciseStatementError exercises that a driver's errors match River's own for a
// statement that failed because of its values or a timeout.
func exerciseStatementError[TTx any](ctx context.Context, t *testing.T,
	driverWithSchema func(ctx context.Context, t *testing.T, opts *riverdbtest.TestSchemaOpts) (riverdriver.Driver[TTx], string),
) {
	t.Helper()

	type testBundle struct {
		driver    riverdriver.Driver[TTx]
		setParams *riverdriver.JobSetStateIfRunningManyParams // completes a running job
		schema    string
	}

	setup := func(ctx context.Context, t *testing.T) (riverdriver.Executor, *testBundle) {
		t.Helper()

		var (
			driver, schema = driverWithSchema(ctx, t, nil)
			exec           = driver.GetExecutor()
			job            = testfactory.Job(ctx, t, exec, &testfactory.JobOpts{Schema: schema, State: new(rivertype.JobStateRunning)})
		)

		return exec, &testBundle{
			driver: driver,
			schema: schema,
			setParams: &riverdriver.JobSetStateIfRunningManyParams{
				ID:              []int64{job.ID},
				Attempt:         []*int{nil},
				ErrData:         [][]byte{nil},
				FinalizedAt:     []*time.Time{new(time.Now())},
				MetadataDoMerge: []bool{true},
				MetadataUpdates: [][]byte{[]byte("{}")},
				ScheduledAt:     []*time.Time{nil},
				Schema:          schema,
				State:           []rivertype.JobState{rivertype.JobStateCompleted},
			},
		}
	}

	begin := func(ctx context.Context, t *testing.T, exec riverdriver.Executor) riverdriver.ExecutorTx {
		t.Helper()

		tx, err := exec.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = dbutil.RollbackWithoutCancel(ctx, tx) })
		return tx
	}

	skipUnlessPostgres := func(t *testing.T, bundle *testBundle) {
		t.Helper()

		if bundle.driver.DatabaseName() != riverdriver.DatabaseNamePostgres {
			t.Skip("requires Postgres")
		}
	}

	t.Run("RejectedValue", func(t *testing.T) {
		t.Parallel()

		exec, bundle := setup(ctx, t)

		bundle.setParams.MetadataUpdates[0] = []byte(`{"output":"\u0000"}`)
		if bundle.driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
			const depth = 2_000 // SQLite allows 1,000
			bundle.setParams.MetadataUpdates[0] = []byte(`{"output":` + strings.Repeat("[", depth) + strings.Repeat("]", depth) + `}`)
		}

		_, err := exec.JobSetStateIfRunningMany(ctx, bundle.setParams)
		require.ErrorIs(t, err, riverdriver.ErrStatementRejected)
		require.NotErrorIs(t, err, riverdriver.ErrStatementTimeout)
	})

	t.Run("RejectedByConstraint", func(t *testing.T) {
		t.Parallel()

		exec, bundle := setup(ctx, t)

		bundle.setParams.FinalizedAt[0] = nil // required for a completed job
		_, err := exec.JobSetStateIfRunningMany(ctx, bundle.setParams)
		require.ErrorIs(t, err, riverdriver.ErrStatementRejected)
	})

	t.Run("RejectedOnCommit", func(t *testing.T) {
		t.Parallel()

		exec, bundle := setup(ctx, t)
		skipUnlessPostgres(t, bundle)

		tx := begin(ctx, t, exec)
		table := dbutil.SafeIdentifier(bundle.schema) + ".deferred_constraint"
		require.NoError(t, tx.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id bigint UNIQUE DEFERRABLE INITIALLY DEFERRED)", table)))
		require.NoError(t, tx.Exec(ctx, fmt.Sprintf("INSERT INTO %s (id) VALUES (1), (1)", table)))
		require.ErrorIs(t, tx.Commit(ctx), riverdriver.ErrStatementRejected)
	})

	t.Run("LockTimeout", func(t *testing.T) {
		t.Parallel()

		exec, bundle := setup(ctx, t)
		skipUnlessPostgres(t, bundle)

		_, err := begin(ctx, t, exec).JobSetStateIfRunningMany(ctx, bundle.setParams)
		require.NoError(t, err)

		tx := begin(ctx, t, exec)
		require.NoError(t, tx.Exec(ctx, "SET LOCAL lock_timeout = '10ms'"))
		_, err = tx.JobSetStateIfRunningMany(ctx, bundle.setParams)
		require.ErrorIs(t, err, riverdriver.ErrStatementTimeout)
		require.NotErrorIs(t, err, riverdriver.ErrStatementRejected)
	})

	// The client gave up on the statement in this case, and not the database.
	t.Run("ContextTimeout", func(t *testing.T) {
		t.Parallel()

		exec, bundle := setup(ctx, t)
		skipUnlessPostgres(t, bundle)

		_, err := begin(ctx, t, exec).JobSetStateIfRunningMany(ctx, bundle.setParams)
		require.NoError(t, err)

		timeoutCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		_, err = exec.JobSetStateIfRunningMany(timeoutCtx, bundle.setParams)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NotErrorIs(t, err, riverdriver.ErrStatementTimeout)
	})
}
