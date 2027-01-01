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

	t.Run("ErrorIfAttemptSuperseded", func(t *testing.T) {
		t.Parallel()

		for _, state := range []rivertype.JobState{rivertype.JobStateCompleted, rivertype.JobStateRunning} {
			t.Run(string(state), func(t *testing.T) {
				t.Parallel()

				ctx, bundle := setup(ctx, t)
				ctx = context.WithValue(ctx, jobexecutor.ContextKeyMetadataUpdates, map[string]any{"foo": "bar"})

				job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{
					Attempt: new(1),
					State:   new(rivertype.JobStateRunning),
				})
				attempt2, err := bundle.exec.JobUpdateFull(ctx, &riverdriver.JobUpdateFullParams{
					ID:                  job.ID,
					AttemptDoUpdate:     true,
					Attempt:             2,
					FinalizedAtDoUpdate: state == rivertype.JobStateCompleted,
					FinalizedAt:         new(time.Now()),
					StateDoUpdate:       true,
					State:               state,
				})
				require.NoError(t, err)

				_, err = JobCompleteTx[*riverpgxv5.Driver](ctx, bundle.tx, &Job[JobArgs]{JobRow: job})
				require.EqualError(t, err, "job attempt is no longer current")

				updatedJob, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: job.ID})
				require.NoError(t, err)
				require.Equal(t, attempt2, updatedJob)
			})
		}
	})

	// Something other than the worker, like a hook, can refresh the job's row while
	// a later attempt is running.
	t.Run("ErrorIfAttemptSupersededAndRowRefreshed", func(t *testing.T) {
		t.Parallel()

		ctx, bundle := setup(ctx, t)

		attempt2 := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{
			Attempt:     new(2),
			AttemptedAt: new(time.Now()),
			State:       new(rivertype.JobStateRunning),
		})
		ctx = context.WithValue(ctx, jobexecutor.ContextKeyClaimed, &rivertype.JobRow{
			ID:          attempt2.ID,
			Attempt:     1,
			AttemptedAt: new(attempt2.AttemptedAt.Add(-time.Hour)),
		})

		_, err := JobCompleteTx[*riverpgxv5.Driver](ctx, bundle.tx, &Job[JobArgs]{JobRow: attempt2})
		require.EqualError(t, err, "job attempt is no longer current")

		// Doesn't apply to other jobs.
		job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{State: new(rivertype.JobStateRunning)})
		completedJob, err := JobCompleteTx[*riverpgxv5.Driver](ctx, bundle.tx, &Job[JobArgs]{JobRow: job})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateCompleted, completedJob.State)
	})

	t.Run("ErrorIfAttemptSupersededWithoutTime", func(t *testing.T) {
		t.Parallel()

		ctx, bundle := setup(ctx, t)

		attempt2 := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{
			Attempt:     new(2),
			FinalizedAt: new(time.Now()),
			State:       new(rivertype.JobStateCompleted),
		})
		attempt2, err := bundle.exec.JobUpdateFull(ctx, &riverdriver.JobUpdateFullParams{ID: attempt2.ID, AttemptedAtDoUpdate: true})
		require.NoError(t, err)
		require.Nil(t, attempt2.AttemptedAt)

		_, err = JobCompleteTx[*riverpgxv5.Driver](ctx, bundle.tx, &Job[JobArgs]{JobRow: &rivertype.JobRow{
			ID:          attempt2.ID,
			Attempt:     1,
			AttemptedAt: new(time.Now()),
			State:       rivertype.JobStateRunning,
		}})
		require.EqualError(t, err, "job attempt is no longer current")
	})

	// Two attempts can have the same number and be claimed almost at once.
	t.Run("ErrorIfAttemptSupersededWithSameNumber", func(t *testing.T) {
		t.Parallel()

		for _, state := range []rivertype.JobState{rivertype.JobStateCompleted, rivertype.JobStateRunning} {
			t.Run(string(state), func(t *testing.T) {
				t.Parallel()

				ctx, bundle := setup(ctx, t)

				opts := &testfactory.JobOpts{
					Attempt:     new(1),
					AttemptedAt: new(time.Date(2025, 1, 2, 3, 4, 5, 123_456_000, time.UTC)),
					State:       &state,
				}
				if state == rivertype.JobStateCompleted {
					opts.FinalizedAt = new(time.Now())
				}
				attempt2 := testfactory.Job(ctx, t, bundle.exec, opts)

				attempt1 := *attempt2
				attempt1.AttemptedAt = new(attempt2.AttemptedAt.Add(-10 * time.Microsecond))
				attempt1.State = rivertype.JobStateRunning

				_, err := JobCompleteTx[*riverpgxv5.Driver](ctx, bundle.tx, &Job[JobArgs]{JobRow: &attempt1})
				require.EqualError(t, err, "job attempt is no longer current")
			})
		}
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

	// Tests may build a job by hand and set only what they need.
	t.Run("HandBuiltJob", func(t *testing.T) {
		t.Parallel()

		ctx, bundle := setup(ctx, t)

		job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{
			Attempt: new(1),
			State:   new(rivertype.JobStateRunning),
		})

		completedJob, err := JobCompleteTx[*riverpgxv5.Driver](ctx, bundle.tx, &Job[JobArgs]{JobRow: &rivertype.JobRow{
			ID:    job.ID,
			State: rivertype.JobStateRunning,
		}})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateCompleted, completedJob.State)
	})

	// Same as above, but the inserted job was never made running.
	t.Run("HandBuiltJobNeverClaimed", func(t *testing.T) {
		t.Parallel()

		ctx, bundle := setup(ctx, t)

		job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{})

		updatedJob, err := JobCompleteTx[*riverpgxv5.Driver](ctx, bundle.tx, &Job[JobArgs]{JobRow: &rivertype.JobRow{
			ID:          job.ID,
			Attempt:     1,
			AttemptedAt: new(time.Now()),
			State:       rivertype.JobStateRunning,
		}})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateAvailable, updatedJob.State)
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
}
