package riverdrivertest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivershared/testfactory"
	"github.com/riverqueue/river/rivershared/testsignal"
	"github.com/riverqueue/river/rivershared/util/testutil"
	"github.com/riverqueue/river/rivertype"
)

type supersededAttemptArgs struct {
	testutil.JobArgsReflectKind[supersededAttemptArgs]
}

type supersededAttemptSentinelArgs struct {
	testutil.JobArgsReflectKind[supersededAttemptSentinelArgs]
}

// exerciseClientSupersededAttempt exercises a client working two attempts of a
// job at once, after the first one hangs and is rescued. The first attempt's
// result must not change the job, no matter how it ends.
func exerciseClientSupersededAttempt[TTx any](ctx context.Context, t *testing.T,
	driverWithSchema func(ctx context.Context, t *testing.T) (riverdriver.Driver[TTx], string),
) {
	t.Helper()

	for _, test := range []struct {
		firstAttemptErr error
		name            string
	}{
		{firstAttemptErr: river.JobCancel(errors.New("cancelled")), name: "Cancelled"},
		{name: "Completed"},
		{firstAttemptErr: errors.New("job error"), name: "Errored"},
		{firstAttemptErr: river.JobSnooze(time.Hour), name: "Snoozed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			driver, schema := driverWithSchema(ctx, t)

			config := newTestConfig(t, schema)

			var (
				attemptStarted testsignal.TestSignal[int]
				release1       = make(chan struct{})
				release2       = make(chan struct{})
			)
			attemptStarted.Init(t)

			// Ignores its context like a worker that's stuck.
			river.AddWorker(config.Workers, river.WorkFunc(func(ctx context.Context, job *river.Job[supersededAttemptArgs]) error {
				attemptStarted.Signal(job.Attempt)
				if job.Attempt == 1 {
					<-release1
					if err := river.RecordOutput(ctx, "attempt 1"); err != nil {
						return err
					}
					return test.firstAttemptErr
				}
				<-release2
				return river.RecordOutput(ctx, "attempt 2")
			}))
			river.AddWorker(config.Workers, river.WorkFunc(func(ctx context.Context, job *river.Job[supersededAttemptSentinelArgs]) error {
				return nil
			}))

			client, err := river.NewClient(driver, config)
			require.NoError(t, err)

			events := subscribe(t, client)
			startClient(ctx, t, client)

			insertRes, err := client.Insert(ctx, &supersededAttemptArgs{}, nil)
			require.NoError(t, err)
			require.Equal(t, 1, attemptStarted.WaitOrTimeout())

			// What the rescuer does, except that the job is available right away.
			_, err = driver.GetExecutor().JobUpdateFull(ctx, &riverdriver.JobUpdateFullParams{
				ID:            insertRes.Job.ID,
				Schema:        schema,
				StateDoUpdate: true,
				State:         rivertype.JobStateAvailable,
			})
			require.NoError(t, err)
			require.Equal(t, 2, attemptStarted.WaitOrTimeout())

			attempt2, err := client.JobGet(ctx, insertRes.Job.ID)
			require.NoError(t, err)
			require.Equal(t, rivertype.JobStateRunning, attempt2.State)

			// Completes another job afterward to know that the result was handled.
			close(release1)
			time.Sleep(100 * time.Millisecond)
			sentinelRes, err := client.Insert(ctx, &supersededAttemptSentinelArgs{}, nil)
			require.NoError(t, err)
			event := riversharedtest.WaitOrTimeout(t, events)
			require.Equal(t, sentinelRes.Job.ID, event.Job.ID)

			job, err := client.JobGet(ctx, insertRes.Job.ID)
			require.NoError(t, err)
			require.Equal(t, attempt2, job)

			close(release2)
			event = riversharedtest.WaitOrTimeout(t, events)
			require.Equal(t, river.EventKindJobCompleted, event.Kind)
			require.Equal(t, insertRes.Job.ID, event.Job.ID)
			require.Equal(t, 2, event.Job.Attempt)
			require.Equal(t, `"attempt 2"`, string(event.Job.Output()))
		})
	}
}

// exerciseSupersededAttemptRace exercises an attempt's result arriving while
// another transaction is changing the job. The result waits for it, and must then
// see the job as it is now, and not as it was before the wait.
func exerciseSupersededAttemptRace[TTx any](ctx context.Context, t *testing.T,
	driverWithSchema func(ctx context.Context, t *testing.T) (riverdriver.Driver[TTx], string),
) {
	t.Helper()

	driver, schema := driverWithSchema(ctx, t)
	if driver.DatabaseName() != riverdriver.DatabaseNamePostgres {
		t.Skip("the race requires Postgres row locking and statement snapshots")
	}

	exec := driver.GetExecutor()

	t.Run("ClaimedAgain", func(t *testing.T) {
		t.Parallel()

		// The first attempt was rescued, so its metadata is still merged unless
		// the job is claimed again.
		attempt1, changed, returned, params := raceSetState(ctx, t, exec, schema, rivertype.JobStateAvailable, []byte(`{"output":1}`), &riverdriver.JobUpdateFullParams{
			AttemptDoUpdate:     true,
			Attempt:             2,
			AttemptedAtDoUpdate: true,
			AttemptedAt:         new(time.Now()),
			StateDoUpdate:       true,
			State:               rivertype.JobStateRunning,
		})
		require.NotEqual(t, attempt1, changed)
		require.Equal(t, changed, returned)
		require.True(t, params.IsSuperseded(returned))
	})

	t.Run("Rescued", func(t *testing.T) {
		t.Parallel()

		attempt1, changed, returned, params := raceSetState(ctx, t, exec, schema, rivertype.JobStateRunning, nil, &riverdriver.JobUpdateFullParams{
			StateDoUpdate: true,
			State:         rivertype.JobStateRetryable,
		})
		require.NotEqual(t, attempt1, changed)
		require.Equal(t, changed, returned)
		require.False(t, params.IsSuperseded(returned))
	})
}

// raceSetState completes a job's first attempt while another transaction that's
// changing the job is still open, which commits once the completion is waiting.
// Returns the job from before the change, after it, and from the completion.
func raceSetState(ctx context.Context, t *testing.T, exec riverdriver.Executor, schema string,
	state rivertype.JobState, metadataUpdates []byte, change *riverdriver.JobUpdateFullParams,
) (*rivertype.JobRow, *rivertype.JobRow, *rivertype.JobRow, *riverdriver.JobSetStateIfRunningParams) {
	t.Helper()

	attempt1 := testfactory.Job(ctx, t, exec, &testfactory.JobOpts{
		Attempt:     new(1),
		AttemptedAt: new(time.Now().Add(-time.Hour)),
		Schema:      schema,
		State:       &state,
	})

	changeTx, err := exec.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = changeTx.Rollback(ctx) })

	change.ID = attempt1.ID
	change.Schema = schema
	changed, err := changeTx.JobUpdateFull(ctx, change)
	require.NoError(t, err)

	resultTx, err := exec.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resultTx.Rollback(ctx) })

	var resultPID int
	require.NoError(t, resultTx.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&resultPID))

	type setStateResult struct {
		err  error
		jobs []*rivertype.JobRow
	}
	var (
		params     = riverdriver.JobSetStateCompleted(attempt1.ID, time.Now(), metadataUpdates).ForAttemptOf(attempt1)
		resultDone = make(chan setStateResult, 1)
	)
	resultCtx, cancelResult := context.WithTimeout(ctx, riversharedtest.WaitTimeout())
	defer cancelResult()
	go func() {
		jobs, err := resultTx.JobSetStateIfRunningMany(resultCtx, &riverdriver.JobSetStateIfRunningManyParams{
			ID:                  []int64{params.ID},
			Attempt:             []*int{params.Attempt},
			ErrData:             [][]byte{params.ErrData},
			ExpectedAttempt:     []*int{params.ExpectedAttempt},
			ExpectedAttemptedAt: []*time.Time{params.ExpectedAttemptedAt},
			FinalizedAt:         []*time.Time{params.FinalizedAt},
			MetadataDoMerge:     []bool{params.MetadataDoMerge},
			MetadataUpdates:     [][]byte{params.MetadataUpdates},
			ScheduledAt:         []*time.Time{params.ScheduledAt},
			Schema:              schema,
			State:               []rivertype.JobState{params.State},
		})
		resultDone <- setStateResult{err: err, jobs: jobs}
	}()

	pool := riversharedtest.DBPool(ctx, t)
	require.Eventually(t, func() bool {
		var waitEventType string
		err := pool.QueryRow(ctx, "SELECT COALESCE(wait_event_type, '') FROM pg_stat_activity WHERE pid = $1", resultPID).Scan(&waitEventType)
		return err == nil && waitEventType == "Lock"
	}, riversharedtest.WaitTimeout(), 10*time.Millisecond, "the result never waited for the other transaction")

	require.NoError(t, changeTx.Commit(ctx))

	result := riversharedtest.WaitOrTimeout(t, resultDone)
	require.NoError(t, result.err)
	require.Len(t, result.jobs, 1)
	return attempt1, changed, result.jobs[0], params
}
