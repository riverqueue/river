package river

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/internal/execution"
	"github.com/riverqueue/river/internal/jobexecutor"
	"github.com/riverqueue/river/internal/rivercommon"
	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivershared/testfactory"
	"github.com/riverqueue/river/rivershared/util/testutil"
	"github.com/riverqueue/river/rivertype"
)

func TestJobCompleteTx(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	type JobArgs struct {
		testutil.JobArgsReflectKind[JobArgs]
	}

	type testBundle struct {
		client *Client[pgx.Tx]
		exec   riverdriver.Executor
		tx     pgx.Tx
	}

	setup := func(ctx context.Context, t *testing.T) (context.Context, *testBundle) {
		t.Helper()

		tx := riverdbtest.TestTxPgx(ctx, t)
		client, err := NewClient(riverpgxv5.New(nil), &Config{
			Logger: riversharedtest.Logger(t),
		})
		require.NoError(t, err)
		ctx = context.WithValue(ctx, rivercommon.ContextKeyClient{}, client)

		return ctx, &testBundle{
			client: client,
			exec:   riverpgxv5.New(nil).UnwrapExecutor(tx),
			tx:     tx,
		}
	}

	t.Run("CompletesJob", func(t *testing.T) {
		t.Parallel()

		ctx, bundle := setup(ctx, t)

		job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{
			State: new(rivertype.JobStateRunning),
		})

		completedJob, err := JobCompleteTx[*riverpgxv5.Driver](ctx, bundle.tx, &Job[JobArgs]{JobRow: job})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateCompleted, completedJob.State)
		require.WithinDuration(t, time.Now(), *completedJob.FinalizedAt, 2*time.Second)

		updatedJob, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     job.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateCompleted, updatedJob.State)
	})

	t.Run("CompletesJobWithMetadataUpdates", func(t *testing.T) {
		t.Parallel()

		ctx, bundle := setup(ctx, t)

		// Inject valid metadata updates into context
		metadataUpdates := map[string]any{"foo": "bar"}
		ctx = context.WithValue(ctx, jobexecutor.ContextKeyMetadataUpdates, metadataUpdates)

		job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{
			State: new(rivertype.JobStateRunning),
		})

		completedJob, err := JobCompleteTx[*riverpgxv5.Driver](ctx, bundle.tx, &Job[JobArgs]{JobRow: job})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateCompleted, completedJob.State)

		updatedJob, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     job.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateCompleted, updatedJob.State)
	})

	t.Run("ErrorIfMetadataMarshallingFails", func(t *testing.T) {
		t.Parallel()

		ctx, bundle := setup(ctx, t)

		// Inject invalid metadata updates into context (using a channel which is not JSON marshalable)
		ctx = context.WithValue(ctx, jobexecutor.ContextKeyMetadataUpdates, map[string]any{"foo": make(chan int)})

		job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{
			State: new(rivertype.JobStateRunning),
		})

		_, err := JobCompleteTx[*riverpgxv5.Driver](ctx, bundle.tx, &Job[JobArgs]{JobRow: job})
		require.ErrorContains(t, err, "unsupported type: chan int")
	})

	t.Run("ErrorIfNotRunning", func(t *testing.T) {
		t.Parallel()

		ctx, bundle := setup(ctx, t)

		job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{})

		_, err := JobCompleteTx[*riverpgxv5.Driver](ctx, bundle.tx, &Job[JobArgs]{JobRow: job})
		require.EqualError(t, err, "job must be running")
	})

	t.Run("ErrorIfJobDoesntExist", func(t *testing.T) {
		t.Parallel()

		ctx, bundle := setup(ctx, t)

		job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{
			State: new(rivertype.JobStateAvailable),
		})

		// delete the job
		_, err := bundle.exec.JobDelete(ctx, &riverdriver.JobDeleteParams{ID: job.ID})
		require.NoError(t, err)

		// fake the job's state to work around the check:
		job.State = rivertype.JobStateRunning
		_, err = JobCompleteTx[*riverpgxv5.Driver](ctx, bundle.tx, &Job[JobArgs]{JobRow: job})
		require.ErrorIs(t, err, rivertype.ErrNotFound)
	})

	t.Run("PanicsIfCalledInTestWorkerWithoutInsertingJob", func(t *testing.T) {
		t.Parallel()

		ctx, bundle := setup(ctx, t)
		ctx = context.WithValue(ctx, execution.ContextKeyInsideTestWorker{}, true)

		job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{State: new(rivertype.JobStateAvailable)})
		// delete the job as though it was never inserted:
		_, err := bundle.client.JobDeleteTx(ctx, bundle.tx, job.ID)
		require.NoError(t, err)
		job.State = rivertype.JobStateRunning

		require.PanicsWithValue(t, "to use JobCompleteTx in a rivertest.Worker, the job must be inserted into the database first", func() {
			_, err := JobCompleteTx[*riverpgxv5.Driver](ctx, bundle.tx, &Job[JobArgs]{JobRow: job})
			require.NoError(t, err)
		})
	})

	// #1599 case 2: a stale attempt's JobCompleteTx must not clobber a newer
	// running attempt, and must not panic when the fence rejects the write.
	t.Run("StaleAttemptedAtDoesNotOverwriteNewerRunningAttempt", func(t *testing.T) {
		t.Parallel()

		ctx, bundle := setup(ctx, t)

		ctx = context.WithValue(ctx, jobexecutor.ContextKeyMetadataUpdates, map[string]any{
			"output": map[string]any{"checkpoint": "step1", "token": "stale", "worker": "worker_0"},
		})

		job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{
			Metadata: []byte(`{"keep":true,"output":{"token":"tok-v1","worker":"worker_0"}}`),
			State:    new(rivertype.JobStateRunning),
		})
		require.NotNil(t, job.AttemptedAt)

		newerAttemptedAt := job.AttemptedAt.Add(time.Minute)
		_, err := bundle.exec.JobUpdateFull(ctx, &riverdriver.JobUpdateFullParams{
			ID:                  job.ID,
			AttemptedAt:         &newerAttemptedAt,
			AttemptedAtDoUpdate: true,
			Metadata:            []byte(`{"keep":true,"output":{"token":"tok-v2","worker":"worker_1"},"river:rescue_count":1}`),
			MetadataDoUpdate:    true,
		})
		require.NoError(t, err)

		// The in-memory job still carries the attempt that fetched it.
		completedJob, err := JobCompleteTx[*riverpgxv5.Driver](ctx, bundle.tx, &Job[JobArgs]{JobRow: job})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateRunning, completedJob.State)
		require.JSONEq(t, `{"keep":true,"output":{"token":"tok-v2","worker":"worker_1"},"river:rescue_count":1}`, string(completedJob.Metadata))

		updatedJob, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: job.ID})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateRunning, updatedJob.State)
		require.JSONEq(t, `{"keep":true,"output":{"token":"tok-v2","worker":"worker_1"},"river:rescue_count":1}`, string(updatedJob.Metadata))
		require.WithinDuration(t, newerAttemptedAt, *updatedJob.AttemptedAt, time.Millisecond)
	})

	// A stale attempt must also leave a newer finalized row untouched and
	// return that row. SQLite and database/sql return the same unchanged row
	// from JobSetStateIfRunningMany; this covers the JobCompleteTx contract.
	t.Run("StaleAttemptedAtDoesNotOverwriteNewerCompletedJob", func(t *testing.T) {
		t.Parallel()

		ctx, bundle := setup(ctx, t)

		ctx = context.WithValue(ctx, jobexecutor.ContextKeyMetadataUpdates, map[string]any{
			"output": map[string]any{"checkpoint": "step1", "token": "stale", "worker": "worker_0"},
		})

		job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{
			Metadata: []byte(`{"keep":true,"output":{"token":"tok-v1","worker":"worker_0"}}`),
			State:    new(rivertype.JobStateRunning),
		})
		require.NotNil(t, job.AttemptedAt)

		newerAttemptedAt := job.AttemptedAt.Add(time.Minute)
		finalizedAt := time.Now().UTC()
		_, err := bundle.exec.JobUpdateFull(ctx, &riverdriver.JobUpdateFullParams{
			ID:                  job.ID,
			AttemptedAt:         &newerAttemptedAt,
			AttemptedAtDoUpdate: true,
			FinalizedAt:         &finalizedAt,
			FinalizedAtDoUpdate: true,
			Metadata:            []byte(`{"keep":true,"output":{"token":"tok-v2","worker":"worker_1"},"river:rescue_count":1}`),
			MetadataDoUpdate:    true,
			State:               rivertype.JobStateCompleted,
			StateDoUpdate:       true,
		})
		require.NoError(t, err)

		completedJob, err := JobCompleteTx[*riverpgxv5.Driver](ctx, bundle.tx, &Job[JobArgs]{JobRow: job})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateCompleted, completedJob.State)
		require.JSONEq(t, `{"keep":true,"output":{"token":"tok-v2","worker":"worker_1"},"river:rescue_count":1}`, string(completedJob.Metadata))
		require.WithinDuration(t, newerAttemptedAt, *completedJob.AttemptedAt, time.Millisecond)

		updatedJob, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: job.ID})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateCompleted, updatedJob.State)
		require.JSONEq(t, `{"keep":true,"output":{"token":"tok-v2","worker":"worker_1"},"river:rescue_count":1}`, string(updatedJob.Metadata))
		require.WithinDuration(t, newerAttemptedAt, *updatedJob.AttemptedAt, time.Millisecond)
	})
}
