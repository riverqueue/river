package riverdrivertest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivershared/testfactory"
	"github.com/riverqueue/river/rivertype"
)

// exerciseJobDeleteRetryRace exercises deleting and retrying a job while another
// transaction is changing it. The operation waits for that transaction, and must
// then see the job as it is now, and not as it was before the wait.
func exerciseJobDeleteRetryRace[TTx any](ctx context.Context, t *testing.T,
	driverWithSchema func(ctx context.Context, t *testing.T) (riverdriver.Driver[TTx], string),
) {
	t.Helper()

	driver, schema := driverWithSchema(ctx, t)
	if driver.DatabaseName() != riverdriver.DatabaseNamePostgres {
		t.Skip("the race requires Postgres row locking and statement snapshots")
	}

	exec := driver.GetExecutor()

	deleteJob := func(ctx context.Context, exec riverdriver.Executor, id int64) (*rivertype.JobRow, error) {
		return exec.JobDelete(ctx, &riverdriver.JobDeleteParams{ID: id, Schema: schema})
	}
	retryJob := func(ctx context.Context, exec riverdriver.Executor, id int64) (*rivertype.JobRow, error) {
		return exec.JobRetry(ctx, &riverdriver.JobRetryParams{ID: id, Schema: schema})
	}

	// Changes made by the other transaction.
	claim := func(t *testing.T, exec riverdriver.Executor, id int64) {
		t.Helper()
		_, err := exec.JobUpdateFull(ctx, &riverdriver.JobUpdateFullParams{
			ID:                  id,
			AttemptDoUpdate:     true,
			Attempt:             1,
			AttemptedAtDoUpdate: true,
			AttemptedAt:         new(time.Now()),
			Schema:              schema,
			StateDoUpdate:       true,
			State:               rivertype.JobStateRunning,
		})
		require.NoError(t, err)
	}
	finish := func(t *testing.T, exec riverdriver.Executor, id int64) {
		t.Helper()
		_, err := exec.JobUpdateFull(ctx, &riverdriver.JobUpdateFullParams{
			ID:                  id,
			FinalizedAtDoUpdate: true,
			FinalizedAt:         new(time.Now()),
			Schema:              schema,
			StateDoUpdate:       true,
			State:               rivertype.JobStateCompleted,
		})
		require.NoError(t, err)
	}
	remove := func(t *testing.T, exec riverdriver.Executor, id int64) {
		t.Helper()
		_, err := deleteJob(ctx, exec, id)
		require.NoError(t, err)
	}

	// Deleting many jobs skips locked ones instead of waiting for them. To change a
	// job after the statement started, but before it gets to the job, its filter
	// waits for an advisory lock that the other transaction holds.
	retryHoldingLock := func(t *testing.T, exec riverdriver.Executor, id int64) {
		t.Helper()
		require.NoError(t, exec.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", schema))
		_, err := retryJob(ctx, exec, id)
		require.NoError(t, err)
	}
	deleteManyAfterLock := func(ctx context.Context, exec riverdriver.Executor, id int64) (*rivertype.JobRow, error) {
		jobs, err := exec.JobDeleteMany(ctx, &riverdriver.JobDeleteManyParams{
			Max:           100,
			NamedArgs:     map[string]any{"job_id": id, "schema_name": schema},
			OrderByClause: "id",
			Schema:        schema,
			WhereClause:   "id = @job_id AND (SELECT pg_advisory_xact_lock(hashtextextended(@schema_name, 0))::text) = ''",
		})
		if err != nil {
			return nil, err
		}
		if len(jobs) != 1 {
			return nil, fmt.Errorf("expected one deleted job, got %d", len(jobs))
		}
		return jobs[0], nil
	}

	// Runs an operation on a job while another transaction that's changing it is
	// still open, which commits once the operation is waiting.
	race := func(t *testing.T, state rivertype.JobState,
		change func(t *testing.T, exec riverdriver.Executor, id int64),
		operation func(ctx context.Context, exec riverdriver.Executor, id int64) (*rivertype.JobRow, error),
	) (*rivertype.JobRow, int64, error) {
		t.Helper()

		job := testfactory.Job(ctx, t, exec, &testfactory.JobOpts{
			ScheduledAt: new(time.Now().Add(-time.Hour)),
			Schema:      schema,
			State:       &state,
		})

		changeTx, err := exec.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = changeTx.Rollback(ctx) })
		change(t, changeTx, job.ID)

		operationTx, err := exec.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = operationTx.Rollback(ctx) })

		var operationPID int
		require.NoError(t, operationTx.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&operationPID))

		type operationResult struct {
			err error
			job *rivertype.JobRow
		}
		operationDone := make(chan operationResult, 1)
		operationCtx, cancelOperation := context.WithTimeout(ctx, riversharedtest.WaitTimeout())
		defer cancelOperation()
		go func() {
			job, err := operation(operationCtx, operationTx, job.ID)
			operationDone <- operationResult{err: err, job: job}
		}()

		require.Eventually(t, func() bool {
			var waiting bool
			err := changeTx.QueryRow(ctx, "SELECT cardinality(pg_blocking_pids($1)) > 0", operationPID).Scan(&waiting)
			return err == nil && waiting
		}, riversharedtest.WaitTimeout(), 10*time.Millisecond, "the operation never waited for the other transaction")

		require.NoError(t, changeTx.Commit(ctx))

		result := riversharedtest.WaitOrTimeout(t, operationDone)
		if result.err == nil {
			require.NoError(t, operationTx.Commit(ctx))
		}
		return result.job, job.ID, result.err
	}

	// Not parallel so that the transactions of all cases together can't use up the
	// connections of the pool that's shared between tests.
	t.Run("DeleteClaimed", func(t *testing.T) {
		_, _, err := race(t, rivertype.JobStateAvailable, claim, deleteJob)
		require.ErrorIs(t, err, rivertype.ErrJobRunning)
	})

	t.Run("DeleteDeleted", func(t *testing.T) {
		_, _, err := race(t, rivertype.JobStateAvailable, remove, deleteJob)
		require.ErrorIs(t, err, rivertype.ErrNotFound)
	})

	t.Run("DeleteFinished", func(t *testing.T) {
		job, id, err := race(t, rivertype.JobStateRunning, finish, deleteJob)
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateCompleted, job.State)

		_, err = exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: id, Schema: schema})
		require.ErrorIs(t, err, rivertype.ErrNotFound)
	})

	t.Run("DeleteManyRetried", func(t *testing.T) {
		job, id, err := race(t, rivertype.JobStateCompleted, retryHoldingLock, deleteManyAfterLock)
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateAvailable, job.State)
		require.Nil(t, job.FinalizedAt)

		_, err = exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: id, Schema: schema})
		require.ErrorIs(t, err, rivertype.ErrNotFound)
	})

	t.Run("RetryClaimed", func(t *testing.T) {
		job, id, err := race(t, rivertype.JobStateScheduled, claim, retryJob)
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateRunning, job.State)

		stored, err := exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: id, Schema: schema})
		require.NoError(t, err)
		require.Equal(t, stored, job)
	})

	t.Run("RetryDeleted", func(t *testing.T) {
		_, _, err := race(t, rivertype.JobStateScheduled, remove, retryJob)
		require.ErrorIs(t, err, rivertype.ErrNotFound)
	})

	t.Run("RetryFinished", func(t *testing.T) {
		job, id, err := race(t, rivertype.JobStateRunning, finish, retryJob)
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateAvailable, job.State)
		require.Nil(t, job.FinalizedAt)

		stored, err := exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: id, Schema: schema})
		require.NoError(t, err)
		require.Equal(t, stored, job)
	})
}
