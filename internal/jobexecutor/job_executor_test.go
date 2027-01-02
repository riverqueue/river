package jobexecutor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/internal/jobcompleter"
	"github.com/riverqueue/river/internal/pluginlookup"
	"github.com/riverqueue/river/internal/rivercommon"
	"github.com/riverqueue/river/internal/riverinternaltest"
	"github.com/riverqueue/river/internal/riverinternaltest/retrypolicytest"
	"github.com/riverqueue/river/internal/workunit"
	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivershared/baseservice"
	"github.com/riverqueue/river/rivershared/riverpilot"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivershared/testfactory"
	"github.com/riverqueue/river/rivertype"
)

// customizableWorkUnit is a wrapper around a workUnit that allows for customization
// of the workUnit.  Unlike in other packages, this one does not make use of any
// types from the top level river package (like `river.Job[T]`).
type customizableWorkUnit struct {
	middleware   []rivertype.WorkerMiddleware
	nextRetry    func() time.Time
	timeout      time.Duration
	unmarshalErr error
	work         func() error
}

func (w *customizableWorkUnit) PluginLookup(lookup *pluginlookup.JobPluginLookup) *pluginlookup.PluginLookup {
	return pluginlookup.NewPluginLookup(nil)
}

func (w *customizableWorkUnit) Middleware() []rivertype.WorkerMiddleware {
	return w.middleware
}

func (w *customizableWorkUnit) NextRetry() time.Time {
	if w.nextRetry != nil {
		return w.nextRetry()
	}
	return time.Time{}
}

func (w *customizableWorkUnit) Timeout() time.Duration {
	return w.timeout
}

func (w *customizableWorkUnit) UnmarshalJob() error {
	return w.unmarshalErr
}

func (w *customizableWorkUnit) Work(ctx context.Context) error {
	return w.work()
}

type workUnitFactory struct {
	workUnit *customizableWorkUnit
}

func (w *workUnitFactory) MakeUnit(jobRow *rivertype.JobRow) workunit.WorkUnit {
	return w.workUnit
}

// Makes a workerInfo using the real workerWrapper with a job that uses a
// callback Work func and allows for customizable maxAttempts and nextRetry.
func newWorkUnitFactoryWithCustomRetry(f func() error, nextRetry func() time.Time) workunit.WorkUnitFactory {
	return &workUnitFactory{
		workUnit: &customizableWorkUnit{
			work:      f,
			nextRetry: nextRetry,
		},
	}
}

type testErrorHandler struct {
	HandleErrorCalled bool
	HandleErrorFunc   func(ctx context.Context, job *rivertype.JobRow, err error) *ErrorHandlerResult

	HandlePanicCalled bool
	HandlePanicFunc   func(ctx context.Context, job *rivertype.JobRow, panicVal any, trace string) *ErrorHandlerResult
}

// Test handler with no-ops for both error handling functions.
func newTestErrorHandler() *testErrorHandler {
	return &testErrorHandler{
		HandleErrorFunc: func(ctx context.Context, job *rivertype.JobRow, err error) *ErrorHandlerResult { return nil },
		HandlePanicFunc: func(ctx context.Context, job *rivertype.JobRow, panicVal any, trace string) *ErrorHandlerResult {
			return nil
		},
	}
}

func (h *testErrorHandler) HandleError(ctx context.Context, job *rivertype.JobRow, err error) *ErrorHandlerResult {
	h.HandleErrorCalled = true
	return h.HandleErrorFunc(ctx, job, err)
}

func (h *testErrorHandler) HandlePanic(ctx context.Context, job *rivertype.JobRow, panicVal any, trace string) *ErrorHandlerResult {
	h.HandlePanicCalled = true
	return h.HandlePanicFunc(ctx, job, panicVal, trace)
}

func TestIsSoftStopCancelError(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	stopCtx, stopCancel := context.WithCancelCause(ctx)
	stopCancel(rivercommon.ErrStop)

	deadlineCtx, deadlineCancel := context.WithDeadlineCause(ctx, time.Now().Add(-time.Second), rivercommon.ErrStop)
	defer deadlineCancel()

	require.True(t, isSoftStopCancelError(stopCtx, context.Canceled))
	require.True(t, isSoftStopCancelError(deadlineCtx, context.DeadlineExceeded))
	require.False(t, isSoftStopCancelError(stopCtx, context.DeadlineExceeded))
	require.False(t, isSoftStopCancelError(ctx, context.Canceled))
}

func TestJobExecutor_Execute(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	type testBundle struct {
		completer    *jobcompleter.InlineCompleter
		exec         riverdriver.Executor
		errorHandler *testErrorHandler
		jobRow       *rivertype.JobRow
		updateCh     <-chan []jobcompleter.CompleterJobUpdated
	}

	setup := func(t *testing.T) (*JobExecutor, *testBundle) {
		t.Helper()

		var (
			tx        = riverdbtest.TestTxPgx(ctx, t)
			archetype = riversharedtest.BaseServiceArchetype(t)
			exec      = riverpgxv5.New(nil).UnwrapExecutor(tx)
			updateCh  = make(chan []jobcompleter.CompleterJobUpdated, 10)
			completer = jobcompleter.NewInlineCompleter(archetype, "", exec, &riverpilot.StandardPilot{}, updateCh)
		)

		t.Cleanup(completer.Stop)

		workUnitFactory := newWorkUnitFactoryWithCustomRetry(func() error { return nil }, nil)

		now := time.Now().UTC()
		results, err := exec.JobInsertFastMany(ctx, &riverdriver.JobInsertFastManyParams{
			Jobs: []*riverdriver.JobInsertFastParams{
				{
					EncodedArgs: []byte("{}"),
					Kind:        "jobexecutor_test",
					MaxAttempts: rivercommon.MaxAttemptsDefault,
					Priority:    rivercommon.PriorityDefault,
					Queue:       rivercommon.QueueDefault,
					// Needs to be explicitly set to a "now" horizon that's aligned with the
					// JobGetAvailable call. InsertMany applies a default scheduled_at in Go
					// so it can't pick up the Postgres-level `now()` default.
					ScheduledAt: new(now),
					State:       rivertype.JobStateAvailable,
				},
			},
		})
		require.NoError(t, err)

		// Fetch the job to make sure it's marked as running:
		res, err := exec.JobGetAvailable(ctx, &riverdriver.JobGetAvailableParams{
			MaxToLock: 1,
			Now:       new(now),
			Queue:     rivercommon.QueueDefault,
		})
		require.NoError(t, err)

		jobs := res.Jobs
		require.Len(t, jobs, 1)
		require.Equal(t, results[0].Job.ID, jobs[0].ID)
		job := jobs[0]

		bundle := &testBundle{
			completer:    completer,
			exec:         exec,
			errorHandler: newTestErrorHandler(),
			jobRow:       job,
			updateCh:     updateCh,
		}

		// allocate this context just so we can set the CancelFunc:
		_, cancel := context.WithCancelCause(ctx)
		t.Cleanup(func() { cancel(nil) })

		executor := baseservice.Init(archetype, &JobExecutor{
			CancelFunc:               cancel,
			ClientRetryPolicy:        &retrypolicytest.RetryPolicyNoJitter{},
			Completer:                bundle.completer,
			DefaultClientRetryPolicy: &retrypolicytest.RetryPolicyNoJitter{},
			ErrorHandler:             bundle.errorHandler,
			PluginLookupByJob:        pluginlookup.NewJobPluginLookup(nil),
			PluginLookupGlobal:       pluginlookup.NewPluginLookup(nil),
			JobRow:                   bundle.jobRow,
			ProducerCallbacks: struct {
				JobDone func(jobRow *rivertype.JobRow)
				Stuck   func(ctx context.Context, jobRow *rivertype.JobRow)
				Unstuck func()
			}{
				JobDone: func(jobRow *rivertype.JobRow) {},
				Stuck:   func(ctx context.Context, jobRow *rivertype.JobRow) {},
				Unstuck: func() {},
			},
			SchedulerInterval: riverinternaltest.SchedulerShortInterval,
			WorkUnit:          workUnitFactory.MakeUnit(bundle.jobRow),
		})

		return executor, bundle
	}

	// Sets the job's attempt in the database along with the executor's copy, since
	// a result is only stored if the two match.
	setAttempt := func(t *testing.T, bundle *testBundle, attempt int) {
		t.Helper()

		_, err := bundle.exec.JobUpdateFull(ctx, &riverdriver.JobUpdateFullParams{
			ID:              bundle.jobRow.ID,
			AttemptDoUpdate: true,
			Attempt:         attempt,
		})
		require.NoError(t, err)
		bundle.jobRow.Attempt = attempt
	}

	t.Run("Success", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		// A simple `return nil` occasionally clocks in at exactly 0s of run
		// duration and fails the assertion on non-zero below. To avoid that,
		// make sure we sleep a tiny amount of time.
		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error {
			time.Sleep(1 * time.Microsecond)
			return nil
		}, nil).MakeUnit(bundle.jobRow)

		executor.Execute(ctx)
		jobUpdates := riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateCompleted, job.State)

		require.Len(t, jobUpdates, 1)
		jobUpdate := jobUpdates[0]
		t.Logf("Job statistics: %+v", jobUpdate.JobStats)
		require.NotZero(t, jobUpdate.JobStats.CompleteDuration)
		require.NotZero(t, jobUpdate.JobStats.QueueWaitDuration)
		require.NotZero(t, jobUpdate.JobStats.RunDuration)

		select {
		case <-bundle.updateCh:
			t.Fatalf("unexpected job update: %+v", jobUpdate)
		default:
		}
	})

	t.Run("FirstError", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		now := executor.Time.StubNow(time.Now().UTC())

		workerErr := errors.New("job error")
		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { return workerErr }, nil).MakeUnit(bundle.jobRow)

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.WithinDuration(t, executor.ClientRetryPolicy.NextRetry(bundle.jobRow), job.ScheduledAt, 1*time.Second)
		require.Equal(t, rivertype.JobStateRetryable, job.State)
		require.Len(t, job.Errors, 1)
		require.Equal(t, now.Truncate(1*time.Microsecond), job.Errors[0].At.Truncate(1*time.Microsecond))
		require.Equal(t, 1, job.Errors[0].Attempt)
		require.Equal(t, "job error", job.Errors[0].Error)
		require.Empty(t, job.Errors[0].Trace)
	})

	t.Run("ErrorAgainAfterRetry", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		setAttempt(t, bundle, 2)

		workerErr := errors.New("job error")
		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { return workerErr }, nil).MakeUnit(bundle.jobRow)

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.WithinDuration(t, executor.ClientRetryPolicy.NextRetry(bundle.jobRow), job.ScheduledAt, 1*time.Second)
		require.Equal(t, rivertype.JobStateRetryable, job.State)
	})

	t.Run("ErrorSetsJobAvailableBelowSchedulerIntervalThreshold", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		executor.SchedulerInterval = 3 * time.Second

		workerErr := errors.New("job error")
		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { return workerErr }, nil).MakeUnit(bundle.jobRow)

		{
			executor.Execute(ctx)
			riversharedtest.WaitOrTimeout(t, bundle.updateCh)

			job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
				ID:     bundle.jobRow.ID,
				Schema: "",
			})
			require.NoError(t, err)
			require.WithinDuration(t, executor.ClientRetryPolicy.NextRetry(bundle.jobRow), job.ScheduledAt, 1*time.Second)
			require.Equal(t, rivertype.JobStateAvailable, job.State)
		}

		_, err := bundle.exec.JobUpdateFull(ctx, &riverdriver.JobUpdateFullParams{
			ID:            bundle.jobRow.ID,
			StateDoUpdate: true,
			State:         rivertype.JobStateRunning,
		})
		require.NoError(t, err)

		setAttempt(t, bundle, 2)

		{
			executor.Execute(ctx)
			riversharedtest.WaitOrTimeout(t, bundle.updateCh)

			job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
				ID:     bundle.jobRow.ID,
				Schema: "",
			})
			require.NoError(t, err)
			require.WithinDuration(t, executor.ClientRetryPolicy.NextRetry(bundle.jobRow), job.ScheduledAt, 16*time.Second)
			require.Equal(t, rivertype.JobStateRetryable, job.State)
		}
	})

	t.Run("ErrorDiscardsJobAfterTooManyAttempts", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		setAttempt(t, bundle, bundle.jobRow.MaxAttempts)

		workerErr := errors.New("job error")
		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { return workerErr }, nil).MakeUnit(bundle.jobRow)

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.WithinDuration(t, time.Now(), *job.FinalizedAt, 1*time.Second)
		require.Equal(t, rivertype.JobStateDiscarded, job.State)
	})

	// "Decrements attempt" means restoring attempt to the value it had before
	// JobGetAvailable incremented it for this run.
	t.Run("ErrorUsesChangedMaxAttempts", func(t *testing.T) {
		t.Parallel()

		var (
			errJob  = errors.New("job error")
			nothing = func(jobRow *rivertype.JobRow, maxAttempts int) {}
			change  = func(jobRow *rivertype.JobRow, maxAttempts int) { jobRow.MaxAttempts = maxAttempts }
		)

		for _, changedBy := range []struct {
			name                       string
			errorHandler, panicHandler func(jobRow *rivertype.JobRow, maxAttempts int)
			worker                     func(jobRow *rivertype.JobRow, maxAttempts int)
			workerPanics               bool
		}{
			{name: "ErrorHandler", errorHandler: change, panicHandler: nothing, worker: nothing},
			{name: "PanicHandler", errorHandler: nothing, panicHandler: change, worker: nothing, workerPanics: true},
			{name: "Worker", errorHandler: nothing, panicHandler: nothing, worker: change},
		} {
			for _, test := range []struct {
				maxAttempts, newMaxAttempts int
				state                       rivertype.JobState
			}{
				{maxAttempts: 1, newMaxAttempts: 3, state: rivertype.JobStateRetryable},
				{maxAttempts: 3, newMaxAttempts: 1, state: rivertype.JobStateDiscarded},
			} {
				t.Run(changedBy.name+"/"+string(test.state), func(t *testing.T) {
					t.Parallel()

					executor, bundle := setup(t)

					// Make sure the retry isn't soon enough to be made available.
					executor.ClientRetryPolicy = &retrypolicytest.RetryPolicyCustom{}
					executor.SchedulerInterval = 0
					bundle.jobRow.MaxAttempts = test.maxAttempts
					bundle.errorHandler.HandleErrorFunc = func(ctx context.Context, job *rivertype.JobRow, err error) *ErrorHandlerResult {
						changedBy.errorHandler(job, test.newMaxAttempts)
						return nil
					}
					bundle.errorHandler.HandlePanicFunc = func(ctx context.Context, job *rivertype.JobRow, panicVal any, trace string) *ErrorHandlerResult {
						changedBy.panicHandler(job, test.newMaxAttempts)
						return nil
					}
					executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error {
						changedBy.worker(bundle.jobRow, test.newMaxAttempts)
						if changedBy.workerPanics {
							panic("job panic")
						}
						return errJob
					}, nil).MakeUnit(bundle.jobRow)

					executor.Execute(ctx)
					riversharedtest.WaitOrTimeout(t, bundle.updateCh)

					job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: bundle.jobRow.ID})
					require.NoError(t, err)
					require.Equal(t, test.state, job.State)
				})
			}
		}
	})

	// Lets workers and error handlers identify their attempt even if a hook refreshes its row.
	t.Run("ContextKeepsClaimedAttempt", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		var (
			attempt     = bundle.jobRow.Attempt
			attemptedAt = *bundle.jobRow.AttemptedAt
			claimed     []*rivertype.JobRow
		)
		bundle.errorHandler.HandleErrorFunc = func(ctx context.Context, job *rivertype.JobRow, err error) *ErrorHandlerResult {
			claimed = append(claimed, ClaimedFromWorkContext(ctx))
			return nil
		}
		executor.PluginLookupGlobal = pluginlookup.NewPluginLookup([]any{
			HookWorkBeginFunc(func(ctx context.Context, job *rivertype.JobRow) error {
				job.Attempt++
				*job.AttemptedAt = attemptedAt.Add(time.Hour)

				claimed = append(claimed, ClaimedFromWorkContext(ctx))
				return nil
			}),
		})
		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { return errors.New("job error") }, nil).MakeUnit(bundle.jobRow)

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		require.Len(t, claimed, 2) // from the hook and the error handler
		for _, claimed := range claimed {
			require.Equal(t, bundle.jobRow.ID, claimed.ID)
			require.Equal(t, attempt, claimed.Attempt)
			require.Equal(t, attemptedAt, *claimed.AttemptedAt)
		}

		require.Nil(t, ClaimedFromWorkContext(ctx))
	})

	t.Run("SoftStopCancelMakesJobAvailableAndDecrementsAttempt", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		setAttempt(t, bundle, bundle.jobRow.MaxAttempts)

		workCtx, cancel := context.WithCancelCause(ctx)
		cancel(rivercommon.ErrStop)

		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { return context.Canceled }, nil).MakeUnit(bundle.jobRow)

		executor.Execute(workCtx)
		updates := riversharedtest.WaitOrTimeout(t, bundle.updateCh)
		require.Len(t, updates, 1)
		require.Equal(t, riverdriver.JobSetStateReasonInterrupted, updates[0].Reason)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.Nil(t, job.FinalizedAt)
		require.Equal(t, bundle.jobRow.Attempt-1, job.Attempt)
		require.Equal(t, bundle.jobRow.MaxAttempts, job.MaxAttempts)
		require.Equal(t, rivertype.JobStateAvailable, job.State)
		require.WithinDuration(t, time.Now(), job.ScheduledAt, 2*time.Second)
		require.Empty(t, job.Errors)
	})

	t.Run("JobCancelErrorCancelsJobEvenWithRemainingAttempts", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		// ensure we still have remaining attempts:
		require.Greater(t, bundle.jobRow.MaxAttempts, bundle.jobRow.Attempt)

		// add a unique key so we can verify it's cleared
		var err error
		bundle.jobRow, err = bundle.exec.JobUpdateFull(ctx, &riverdriver.JobUpdateFullParams{
			ID:    bundle.jobRow.ID,
			State: rivertype.JobStateAvailable, // required for encoding but ignored
		})
		require.NoError(t, err)

		cancelErr := rivertype.JobCancel(errors.New("throw away this job"))
		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { return cancelErr }, nil).MakeUnit(bundle.jobRow)

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.WithinDuration(t, time.Now(), *job.FinalizedAt, 2*time.Second)
		require.Equal(t, rivertype.JobStateCancelled, job.State)
		require.Nil(t, job.UniqueKey)
		require.Len(t, job.Errors, 1)
		require.WithinDuration(t, time.Now(), job.Errors[0].At, 2*time.Second)
		require.Equal(t, 1, job.Errors[0].Attempt)
		require.Equal(t, "JobCancelError: throw away this job", job.Errors[0].Error)
		require.Empty(t, job.Errors[0].Trace)
	})

	t.Run("JobSnoozeErrorReschedulesJobAndDecrementsAttempt", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)
		attemptBefore := bundle.jobRow.Attempt

		cancelErr := &rivertype.JobSnoozeError{Duration: 30 * time.Minute}
		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { return cancelErr }, nil).MakeUnit(bundle.jobRow)

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateScheduled, job.State)
		require.WithinDuration(t, time.Now().Add(30*time.Minute), job.ScheduledAt, 2*time.Second)
		require.Equal(t, attemptBefore-1, job.Attempt)
		require.Empty(t, job.Errors)
	})

	t.Run("JobSnoozeErrorInNearFutureMakesJobAvailableAndDecrementsAttempt", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)
		attemptBefore := bundle.jobRow.Attempt

		cancelErr := &rivertype.JobSnoozeError{Duration: time.Millisecond}
		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { return cancelErr }, nil).MakeUnit(bundle.jobRow)

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateAvailable, job.State)
		require.WithinDuration(t, time.Now(), job.ScheduledAt, 2*time.Second)
		require.Equal(t, attemptBefore-1, job.Attempt)
		require.Empty(t, job.Errors)
	})

	t.Run("ErrorWithCustomRetryPolicy", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)
		executor.ClientRetryPolicy = &retrypolicytest.RetryPolicyCustom{}

		workerErr := errors.New("job error")
		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { return workerErr }, nil).MakeUnit(bundle.jobRow)

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.WithinDuration(t, executor.ClientRetryPolicy.NextRetry(bundle.jobRow), job.ScheduledAt, 1*time.Second)
		require.Equal(t, rivertype.JobStateRetryable, job.State)
	})

	t.Run("ErrorWithCustomNextRetryReturnedFromWorker", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		workerErr := errors.New("job error")
		nextRetryAt := time.Now().Add(1 * time.Hour).UTC()
		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { return workerErr }, func() time.Time {
			return nextRetryAt
		}).MakeUnit(bundle.jobRow)

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateRetryable, job.State)
		require.WithinDuration(t, nextRetryAt, job.ScheduledAt, time.Microsecond)
	})

	t.Run("ErrorUnmarshalingUsesClientRetryPolicy", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)
		executor.ClientRetryPolicy = &retrypolicytest.RetryPolicyCustom{}

		var nextRetryCalled, workCalled bool
		unmarshalErr := errors.New("invalid job args")
		executor.WorkUnit = &customizableWorkUnit{
			nextRetry: func() time.Time {
				nextRetryCalled = true
				return time.Now().Add(1 * time.Hour)
			},
			unmarshalErr: unmarshalErr,
			work: func() error {
				workCalled = true
				return nil
			},
		}
		expectedRetryAt := executor.ClientRetryPolicy.NextRetry(bundle.jobRow)

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateRetryable, job.State)
		require.Equal(t, unmarshalErr.Error(), job.Errors[0].Error)
		require.WithinDuration(t, expectedRetryAt, job.ScheduledAt, time.Microsecond)
		require.False(t, nextRetryCalled)
		require.False(t, workCalled)
	})

	// A job whose row couldn't be decoded isn't worked. Its attempt fails with
	// the decode error and goes through normal error handling.
	t.Run("JobRowDecodeErrFailsAttemptWithoutWorking", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)
		executor.ClientRetryPolicy = &retrypolicytest.RetryPolicyCustom{}

		var workCalled bool
		executor.WorkUnit = &customizableWorkUnit{
			work: func() error {
				workCalled = true
				return nil
			},
		}

		decodeErr := errors.New("error unmarshaling `tags`")
		executor.JobRowDecodeErr = decodeErr

		bundle.errorHandler.HandleErrorFunc = func(ctx context.Context, job *rivertype.JobRow, err error) *ErrorHandlerResult {
			require.ErrorIs(t, err, decodeErr)
			return nil
		}

		expectedRetryAt := executor.ClientRetryPolicy.NextRetry(bundle.jobRow)

		executor.Execute(ctx)
		jobUpdates := riversharedtest.WaitOrTimeout(t, bundle.updateCh)
		require.Len(t, jobUpdates, 1)
		require.Equal(t, riverdriver.JobSetStateReasonFailed, jobUpdates[0].Reason)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateRetryable, job.State)
		require.Len(t, job.Errors, 1)
		require.Equal(t, bundle.jobRow.Attempt, job.Errors[0].Attempt)
		require.Equal(t, "job row couldn't be decoded: error unmarshaling `tags`", job.Errors[0].Error)
		require.WithinDuration(t, expectedRetryAt, job.ScheduledAt, time.Microsecond)
		require.True(t, bundle.errorHandler.HandleErrorCalled)
		require.False(t, workCalled)
	})

	t.Run("JobRowDecodeErrDiscardsJobAfterTooManyAttempts", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		setAttempt(t, bundle, bundle.jobRow.MaxAttempts)
		executor.JobRowDecodeErr = errors.New("error unmarshaling `tags`")

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateDiscarded, job.State)
		require.Equal(t, "job row couldn't be decoded: error unmarshaling `tags`", job.Errors[0].Error)
	})

	for _, test := range []struct {
		name              string
		nextRetry         func() time.Time
		expectedNextRetry time.Time // default policy's if zero
	}{
		{name: "NextRetryOutOfRange", nextRetry: func() time.Time { return time.Unix(math.MaxInt64, 0) }, expectedNextRetry: latestRetry},
		{name: "NextRetryInPast", nextRetry: func() time.Time { return time.Now().Add(-time.Hour) }},
		{name: "NextRetryPanics", nextRetry: func() time.Time { panic("retry policy panic") }},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			executor, bundle := setup(t)

			// Slow so that a slow test doesn't make the job available right away.
			executor.DefaultClientRetryPolicy = &retrypolicytest.RetryPolicySlow{}
			executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { return errors.New("job error") }, test.nextRetry).MakeUnit(bundle.jobRow)

			executor.Execute(ctx)
			riversharedtest.WaitOrTimeout(t, bundle.updateCh)

			job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: bundle.jobRow.ID})
			require.NoError(t, err)
			require.Equal(t, "job error", job.Errors[0].Error)
			expectedNextRetry := test.expectedNextRetry
			if expectedNextRetry.IsZero() {
				expectedNextRetry = executor.DefaultClientRetryPolicy.NextRetry(bundle.jobRow)
			}
			require.WithinDuration(t, expectedNextRetry, job.ScheduledAt, 1*time.Second)
			require.Equal(t, rivertype.JobStateRetryable, job.State)
		})
	}

	t.Run("InvalidNextRetryAt", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)
		executor.ClientRetryPolicy = &retrypolicytest.RetryPolicyInvalid{}

		workerErr := errors.New("job error")
		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { return workerErr }, nil).MakeUnit(bundle.jobRow)

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.WithinDuration(t, executor.DefaultClientRetryPolicy.NextRetry(bundle.jobRow), job.ScheduledAt, 1*time.Second)
		require.Equal(t, rivertype.JobStateRetryable, job.State)
	})

	t.Run("ErrorWithErrorHandler", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		workerErr := errors.New("job error")
		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { return workerErr }, nil).MakeUnit(bundle.jobRow)
		bundle.errorHandler.HandleErrorFunc = func(ctx context.Context, job *rivertype.JobRow, err error) *ErrorHandlerResult {
			require.Equal(t, workerErr, err)
			return nil
		}

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateRetryable, job.State)

		require.True(t, bundle.errorHandler.HandleErrorCalled)
	})

	t.Run("ErrorWithErrorHandlerSetCancelled", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		workerErr := errors.New("job error")
		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { return workerErr }, nil).MakeUnit(bundle.jobRow)
		bundle.errorHandler.HandleErrorFunc = func(ctx context.Context, job *rivertype.JobRow, err error) *ErrorHandlerResult {
			return &ErrorHandlerResult{SetCancelled: true}
		}

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateCancelled, job.State)

		require.True(t, bundle.errorHandler.HandleErrorCalled)
	})

	t.Run("ErrorWithErrorHandlerPanic", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		workerErr := errors.New("job error")
		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { return workerErr }, nil).MakeUnit(bundle.jobRow)
		bundle.errorHandler.HandleErrorFunc = func(ctx context.Context, job *rivertype.JobRow, err error) *ErrorHandlerResult {
			panic("error handled panicked!")
		}

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateRetryable, job.State)

		require.True(t, bundle.errorHandler.HandleErrorCalled)
	})

	for _, test := range []struct {
		name            string
		err             error
		expectedAttempt int
		expectedState   rivertype.JobState
	}{
		{name: "WorkerClearsRow", expectedAttempt: 2, expectedState: rivertype.JobStateCompleted},
		{name: "WorkerClearsRowAndErrors", err: errors.New("job error"), expectedAttempt: 2, expectedState: rivertype.JobStateRetryable},
		{name: "WorkerClearsRowAndSnoozes", err: &rivertype.JobSnoozeError{Duration: time.Hour}, expectedAttempt: 1, expectedState: rivertype.JobStateScheduled},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			executor, bundle := setup(t)
			jobID := bundle.jobRow.ID

			_, err := bundle.exec.JobUpdateFull(ctx, &riverdriver.JobUpdateFullParams{ID: jobID, AttemptDoUpdate: true, Attempt: 2})
			require.NoError(t, err)
			bundle.jobRow.Attempt = 2

			executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error {
				*bundle.jobRow = rivertype.JobRow{}
				return test.err
			}, func() time.Time { return time.Now().Add(time.Hour) }).MakeUnit(bundle.jobRow)

			executor.Execute(ctx)
			riversharedtest.WaitOrTimeout(t, bundle.updateCh)

			job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: jobID})
			require.NoError(t, err)
			require.Equal(t, test.expectedAttempt, job.Attempt)
			require.Equal(t, test.expectedState, job.State)
		})
	}

	t.Run("ExpandableErrorsApplyToMultipleJobsIndividually", func(t *testing.T) {
		t.Parallel()

		makeExtraRunningJobs := func(t *testing.T, exec riverdriver.Executor) []*rivertype.JobRow {
			t.Helper()

			now := time.Now().UTC()
			_, err := exec.JobInsertFullMany(ctx, &riverdriver.JobInsertFullManyParams{
				Jobs: []*riverdriver.JobInsertFullParams{
					testfactory.Job_Build(t, &testfactory.JobOpts{Kind: new("jobexecutor_test"), ScheduledAt: &now}),
					testfactory.Job_Build(t, &testfactory.JobOpts{Kind: new("jobexecutor_test"), ScheduledAt: &now}),
					testfactory.Job_Build(t, &testfactory.JobOpts{Kind: new("jobexecutor_test"), ScheduledAt: &now}),
				},
			})
			require.NoError(t, err)

			locked, err := exec.JobGetAvailable(ctx, &riverdriver.JobGetAvailableParams{
				MaxToLock: 3,
				Now:       &now,
				Queue:     rivercommon.QueueDefault,
			})
			require.NoError(t, err)
			require.Len(t, locked.Jobs, 3)
			return locked.Jobs
		}
		// startSecondAttempt acts as though a job were rescued and claimed again
		// while its first attempt is still running, then refreshes its row.
		startSecondAttempt := func(t *testing.T, exec riverdriver.Executor, job *rivertype.JobRow) *rivertype.JobRow {
			t.Helper()

			secondAttempt, err := exec.JobUpdateFull(ctx, &riverdriver.JobUpdateFullParams{
				ID:                  job.ID,
				AttemptDoUpdate:     true,
				Attempt:             job.Attempt + 1,
				AttemptedAtDoUpdate: true,
				AttemptedAt:         new(job.AttemptedAt.Add(time.Minute)),
			})
			require.NoError(t, err)
			*job = *secondAttempt
			return secondAttempt
		}
		requireOnlyLeaderReported := func(t *testing.T, bundle *testBundle, secondAttempt *rivertype.JobRow) {
			t.Helper()

			updates := riversharedtest.WaitOrTimeout(t, bundle.updateCh)
			require.Len(t, updates, 1)
			require.Equal(t, bundle.jobRow.ID, updates[0].Job.ID)
			select {
			case updates := <-bundle.updateCh:
				require.Failf(t, "Unexpected update", "Got: %+v", updates)
			default:
			}

			job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: secondAttempt.ID})
			require.NoError(t, err)
			require.Equal(t, secondAttempt, job)
		}

		t.Run("SnoozeCountStaysOnSnoozedJob", func(t *testing.T) {
			t.Parallel()

			executor, bundle := setup(t)
			extraJob := makeExtraRunningJobs(t, bundle.exec)[0]

			executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error {
				return &errorBundle{
					errorsByID: map[int64]error{bundle.jobRow.ID: &rivertype.JobSnoozeError{Duration: time.Hour}},
					jobs:       []*rivertype.JobRow{bundle.jobRow, extraJob},
				}
			}, nil).MakeUnit(bundle.jobRow)

			executor.Execute(ctx)
			riversharedtest.WaitOrTimeoutN(t, bundle.updateCh, 2)

			snoozedJob, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: bundle.jobRow.ID})
			require.NoError(t, err)
			require.Equal(t, rivertype.JobStateScheduled, snoozedJob.State)
			require.JSONEq(t, `{"snoozes":1}`, string(snoozedJob.Metadata))

			completedJob, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: extraJob.ID})
			require.NoError(t, err)
			require.Equal(t, rivertype.JobStateCompleted, completedJob.State)
			require.JSONEq(t, `{}`, string(completedJob.Metadata))
		})

		// Its error is still found, instead of the job being completed.
		t.Run("WorkEndHookClearsRow", func(t *testing.T) {
			t.Parallel()

			executor, bundle := setup(t)
			extraJob := makeExtraRunningJobs(t, bundle.exec)[0]
			jobID := bundle.jobRow.ID

			executor.PluginLookupGlobal = pluginlookup.NewPluginLookup([]any{
				HookWorkEndFunc(func(ctx context.Context, job *rivertype.JobRow, err error) error {
					*job = rivertype.JobRow{}
					return err
				}),
			})
			executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error {
				return &errorBundle{
					errorsByID: map[int64]error{jobID: errors.New("job error")},
					jobs:       []*rivertype.JobRow{bundle.jobRow, extraJob},
				}
			}, func() time.Time { return time.Now().Add(time.Hour) }).MakeUnit(bundle.jobRow)

			executor.Execute(ctx)
			riversharedtest.WaitOrTimeoutN(t, bundle.updateCh, 2)

			job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: jobID})
			require.NoError(t, err)
			require.Equal(t, rivertype.JobStateRetryable, job.State)
			require.Len(t, job.Errors, 1)

			completedJob, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: extraJob.ID})
			require.NoError(t, err)
			require.Equal(t, rivertype.JobStateCompleted, completedJob.State)
		})

		t.Run("ErrorHandlerRefreshesSupersededJob", func(t *testing.T) {
			t.Parallel()

			executor, bundle := setup(t)
			extraJob := makeExtraRunningJobs(t, bundle.exec)[0]

			var secondAttempt *rivertype.JobRow
			bundle.errorHandler.HandleErrorFunc = func(ctx context.Context, job *rivertype.JobRow, err error) *ErrorHandlerResult {
				secondAttempt = startSecondAttempt(t, bundle.exec, job)
				return &ErrorHandlerResult{SetCancelled: true}
			}
			executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error {
				return &errorBundle{
					errorsByID: map[int64]error{extraJob.ID: errors.New("job error")},
					jobs:       []*rivertype.JobRow{bundle.jobRow, extraJob},
				}
			}, nil).MakeUnit(bundle.jobRow)

			executor.Execute(ctx)
			requireOnlyLeaderReported(t, bundle, secondAttempt)
		})

		t.Run("ErrorHandlerRefreshesOtherSupersededJob", func(t *testing.T) {
			t.Parallel()

			executor, bundle := setup(t)
			extraJob := makeExtraRunningJobs(t, bundle.exec)[0]

			// The first job's error is handled before the second's result is
			// reported.
			var secondAttempt *rivertype.JobRow
			bundle.errorHandler.HandleErrorFunc = func(ctx context.Context, job *rivertype.JobRow, err error) *ErrorHandlerResult {
				require.Equal(t, bundle.jobRow.ID, job.ID)
				secondAttempt = startSecondAttempt(t, bundle.exec, extraJob)
				return nil
			}
			executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error {
				return &errorBundle{
					errorsByID: map[int64]error{bundle.jobRow.ID: errors.New("job error")},
					jobs:       []*rivertype.JobRow{bundle.jobRow, extraJob},
				}
			}, nil).MakeUnit(bundle.jobRow)

			executor.Execute(ctx)
			requireOnlyLeaderReported(t, bundle, secondAttempt)
		})

		for _, test := range []struct {
			name           string
			errorsFromHook bool // another hook, rather than the worker, adds the other job
		}{
			{name: "WorkEndHookRefreshesSupersededJob"},
			{name: "WorkEndHookRefreshesSupersededJobFromOtherHook", errorsFromHook: true},
		} {
			t.Run(test.name, func(t *testing.T) {
				t.Parallel()

				executor, bundle := setup(t)
				extraJob := makeExtraRunningJobs(t, bundle.exec)[0]

				var (
					multiJobErr   = &errorBundle{jobs: []*rivertype.JobRow{bundle.jobRow, extraJob}}
					secondAttempt *rivertype.JobRow
				)
				refreshHook := HookWorkEndFunc(func(ctx context.Context, job *rivertype.JobRow, err error) error {
					secondAttempt = startSecondAttempt(t, bundle.exec, extraJob)
					return err
				})
				hooks := []any{refreshHook}
				if test.errorsFromHook {
					hooks = []any{
						HookWorkEndFunc(func(ctx context.Context, job *rivertype.JobRow, err error) error { return multiJobErr }),
						refreshHook,
					}
				}
				executor.PluginLookupGlobal = pluginlookup.NewPluginLookup(hooks)
				executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error {
					if test.errorsFromHook {
						return nil
					}
					return multiJobErr
				}, nil).MakeUnit(bundle.jobRow)

				executor.Execute(ctx)
				requireOnlyLeaderReported(t, bundle, secondAttempt)
			})
		}

		runRemoteCancel := func(t *testing.T, executor *JobExecutor, bundle *testBundle, jobs []*rivertype.JobRow, errorsByID map[int64]error, numResults int) {
			t.Helper()

			workCtx, cancelFunc := context.WithCancelCause(ctx)
			t.Cleanup(func() { cancelFunc(nil) })
			executor.CancelFunc = cancelFunc
			executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error {
				executor.Cancel(ctx)
				return &errorBundle{errorsByID: errorsByID, jobs: jobs}
			}, nil).MakeUnit(bundle.jobRow)

			executor.Execute(workCtx)
			riversharedtest.WaitOrTimeoutN(t, bundle.updateCh, numResults)
		}
		requireJobResult := func(t *testing.T, exec riverdriver.Executor, jobRow *rivertype.JobRow, state rivertype.JobState, errorText string) {
			t.Helper()

			job, err := exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: jobRow.ID, Schema: ""})
			require.NoError(t, err)
			require.Equal(t, state, job.State)
			if errorText == "" {
				require.Empty(t, job.Errors)
				return
			}
			require.Len(t, job.Errors, 1)
			require.Equal(t, errorText, job.Errors[0].Error)
		}

		t.Run("AllJobsShareSameNormalError", func(t *testing.T) {
			t.Parallel()

			executor, bundle := setup(t)
			allJobs := append([]*rivertype.JobRow{bundle.jobRow}, makeExtraRunningJobs(t, bundle.exec)...)

			errAll := errors.New("job error")
			perJob := map[int64]error{
				allJobs[0].ID: errAll,
				allJobs[1].ID: errAll,
				allJobs[2].ID: errAll,
				allJobs[3].ID: errAll,
			}
			executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error {
				return &errorBundle{errorsByID: perJob, jobs: allJobs}
			}, nil).MakeUnit(bundle.jobRow)

			executor.Execute(ctx)
			riversharedtest.WaitOrTimeoutN(t, bundle.updateCh, len(allJobs))

			for i, j := range allJobs {
				got, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: j.ID, Schema: ""})
				require.NoError(t, err)
				require.Equal(t, rivertype.JobStateRetryable, got.State, "expected job %d to be retryable, got %s", i, got.State)
				require.Len(t, got.Errors, 1)
				require.Equal(t, "job error", got.Errors[0].Error)
			}
		})

		t.Run("OnlySomeJobsHaveErrors", func(t *testing.T) {
			t.Parallel()

			executor, bundle := setup(t)
			allJobs := append([]*rivertype.JobRow{bundle.jobRow}, makeExtraRunningJobs(t, bundle.exec)...)

			errSome := errors.New("job error")
			perJob := map[int64]error{
				allJobs[0].ID: errSome,
				// allJobs[1] omitted -> success
				allJobs[2].ID: errSome,
				allJobs[3].ID: nil, // explicit nil: success
			}
			executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error {
				return &errorBundle{errorsByID: perJob, jobs: allJobs}
			}, nil).MakeUnit(bundle.jobRow)

			executor.Execute(ctx)
			riversharedtest.WaitOrTimeoutN(t, bundle.updateCh, len(allJobs))

			// errored jobs -> retryable with 1 error
			for _, idx := range []int{0, 2} {
				got, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: allJobs[idx].ID, Schema: ""})
				require.NoError(t, err)
				require.Equal(t, rivertype.JobStateRetryable, got.State)
				require.Len(t, got.Errors, 1)
				require.Equal(t, "job error", got.Errors[0].Error)
			}

			// successful jobs -> completed, no errors
			for _, idx := range []int{1, 3} {
				got, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: allJobs[idx].ID, Schema: ""})
				require.NoError(t, err)
				require.Equal(t, rivertype.JobStateCompleted, got.State)
				require.Empty(t, got.Errors)
			}
		})

		t.Run("AllJobsHaveErrorsViaBundle", func(t *testing.T) {
			t.Parallel()

			executor, bundle := setup(t)
			allJobs := append([]*rivertype.JobRow{bundle.jobRow}, makeExtraRunningJobs(t, bundle.exec)...)

			perJob := map[int64]error{
				allJobs[0].ID: errors.New("job error 0"),
				allJobs[1].ID: errors.New("job error 1"),
				allJobs[2].ID: errors.New("job error 2"),
				allJobs[3].ID: errors.New("job error 3"),
			}
			executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error {
				return &errorBundle{errorsByID: perJob, jobs: allJobs}
			}, nil).MakeUnit(bundle.jobRow)

			executor.Execute(ctx)
			riversharedtest.WaitOrTimeoutN(t, bundle.updateCh, len(allJobs))

			for i, j := range allJobs {
				got, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: j.ID, Schema: ""})
				require.NoError(t, err)
				require.Equal(t, rivertype.JobStateRetryable, got.State)
				require.Len(t, got.Errors, 1)
				require.Equal(t, fmt.Sprintf("job error %d", i), got.Errors[0].Error)
			}
		})

		t.Run("ErrorHandlerReceivesEachJob", func(t *testing.T) {
			t.Parallel()

			executor, bundle := setup(t)
			allJobs := append([]*rivertype.JobRow{bundle.jobRow}, makeExtraRunningJobs(t, bundle.exec)...)
			perJob := make(map[int64]error, len(allJobs))
			for _, job := range allJobs {
				perJob[job.ID] = errors.New("job error")
			}
			executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error {
				return &errorBundle{errorsByID: perJob, jobs: allJobs}
			}, nil).MakeUnit(bundle.jobRow)

			var handledJobs []*rivertype.JobRow
			bundle.errorHandler.HandleErrorFunc = func(ctx context.Context, job *rivertype.JobRow, err error) *ErrorHandlerResult {
				handledJobs = append(handledJobs, job)
				return nil
			}

			executor.Execute(ctx)
			riversharedtest.WaitOrTimeoutN(t, bundle.updateCh, len(allJobs))

			// The executor starts with allJobs[0]; later handler calls must
			// receive their own job rows.
			require.Len(t, handledJobs, len(allJobs))
			for i, job := range handledJobs {
				require.Same(t, allJobs[i], job)
			}
		})

		t.Run("RemoteCancellationPreservesSuccessfulPeers", func(t *testing.T) {
			t.Parallel()

			// Successful peers must complete even when the leader's context is
			// cancelled. Both an explicit nil and a missing error mean success.
			executor, bundle := setup(t)
			allJobs := append([]*rivertype.JobRow{bundle.jobRow}, makeExtraRunningJobs(t, bundle.exec)...)
			errorsByID := map[int64]error{
				allJobs[0].ID: nil,
				allJobs[1].ID: errors.New("peer error"),
				allJobs[2].ID: nil,
			}

			runRemoteCancel(t, executor, bundle, allJobs, errorsByID, len(allJobs))

			requireJobResult(t, bundle.exec, allJobs[0], rivertype.JobStateCancelled, rivertype.ErrJobCancelledRemotely.Error())
			requireJobResult(t, bundle.exec, allJobs[1], rivertype.JobStateRetryable, "peer error")
			for _, peer := range allJobs[2:] {
				requireJobResult(t, bundle.exec, peer, rivertype.JobStateCompleted, "")
			}
		})

		t.Run("RemoteCancellationReportsEachJob", func(t *testing.T) {
			t.Parallel()

			// A remote cancel targets the leader; each peer keeps its own error
			// and enters the normal retry path.
			executor, bundle := setup(t)
			allJobs := append([]*rivertype.JobRow{bundle.jobRow}, makeExtraRunningJobs(t, bundle.exec)...)
			errorsByID := map[int64]error{
				allJobs[0].ID: errors.New("leader error"),
				allJobs[1].ID: errors.New("peer error 1"),
				allJobs[2].ID: errors.New("peer error 2"),
				allJobs[3].ID: errors.New("peer error 3"),
			}

			runRemoteCancel(t, executor, bundle, allJobs, errorsByID, len(allJobs))

			requireJobResult(t, bundle.exec, allJobs[0], rivertype.JobStateCancelled, rivertype.ErrJobCancelledRemotely.Error())
			for _, peer := range allJobs[1:] {
				requireJobResult(t, bundle.exec, peer, rivertype.JobStateRetryable, errorsByID[peer.ID].Error())
			}
		})

		t.Run("RemoteCancellationReportsLeaderMissingFromJobs", func(t *testing.T) {
			t.Parallel()

			// The cancelled leader must still be reported when a worker's job
			// list contains only the peers it claimed.
			executor, bundle := setup(t)
			peers := makeExtraRunningJobs(t, bundle.exec)
			errorsByID := make(map[int64]error, len(peers))
			for i, peer := range peers {
				errorsByID[peer.ID] = fmt.Errorf("peer error %d", i)
			}

			runRemoteCancel(t, executor, bundle, peers, errorsByID, len(peers)+1)

			requireJobResult(t, bundle.exec, bundle.jobRow, rivertype.JobStateCancelled, rivertype.ErrJobCancelledRemotely.Error())
			for i, peer := range peers {
				requireJobResult(t, bundle.exec, peer, rivertype.JobStateRetryable, fmt.Sprintf("peer error %d", i))
			}
		})
	})

	configureStuckDetection := func(executor *JobExecutor) {
		executor.ClientJobTimeout = 5 * time.Millisecond
		executor.StuckThresholdOverride = 1 * time.Nanosecond // must be greater than 0 to take effect
	}

	t.Run("StuckDetectionActivatesForClientTimeout", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		configureStuckDetection(executor)

		var (
			informProducerStuckReceived   = make(chan struct{})
			informProducerUnstuckReceived = make(chan struct{})
		)
		executor.ProducerCallbacks.Stuck = func(ctx context.Context, jobRow *rivertype.JobRow) {
			t.Log("Job executor reported stuck")
			close(informProducerStuckReceived)
		}
		executor.ProducerCallbacks.Unstuck = func() {
			t.Log("Job executor reported unstuck (after being stuck)")
			close(informProducerUnstuckReceived)
		}

		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error {
			riversharedtest.WaitOrTimeout(t, informProducerStuckReceived)

			select {
			case <-informProducerUnstuckReceived:
				require.FailNow(t, "Executor should not have reported unstuck immediately")
			case <-time.After(10 * time.Millisecond):
				t.Log("Job executor still stuck after wait (this is expected)")
			}

			return nil
		}, nil).MakeUnit(bundle.jobRow)

		executor.Execute(ctx)
		_ = riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		riversharedtest.WaitOrTimeout(t, informProducerUnstuckReceived)
	})

	t.Run("StuckDetectionActivatesForWorkerTimeout", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		// Does not use configureStuckDetection to avoid ClientJobTimeout being
		// set. Instead, customizableWorkUnit.timeout is set below instead.
		executor.StuckThresholdOverride = 1 * time.Nanosecond // must be greater than 0 to take effect

		var (
			informProducerStuckReceived   = make(chan struct{})
			informProducerUnstuckReceived = make(chan struct{})
		)
		executor.ProducerCallbacks.Stuck = func(ctx context.Context, jobRow *rivertype.JobRow) {
			t.Log("Job executor reported stuck")
			close(informProducerStuckReceived)
		}
		executor.ProducerCallbacks.Unstuck = func() {
			t.Log("Job executor reported unstuck (after being stuck)")
			close(informProducerUnstuckReceived)
		}

		workUnit := &customizableWorkUnit{
			timeout: 5 * time.Millisecond,
			work: func() error {
				riversharedtest.WaitOrTimeout(t, informProducerStuckReceived)

				select {
				case <-informProducerUnstuckReceived:
					require.FailNow(t, "Executor should not have reported unstuck immediately")
				case <-time.After(10 * time.Millisecond):
					t.Log("Job executor still stuck after wait (this is expected)")
				}

				return nil
			},
		}

		executor.WorkUnit = (&workUnitFactory{
			workUnit: workUnit,
		}).MakeUnit(bundle.jobRow)

		executor.Execute(ctx)
		_ = riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		riversharedtest.WaitOrTimeout(t, informProducerUnstuckReceived)
	})

	// Checks that even if a work context is cancelled immediately, stuck
	// detection still works as expected.
	t.Run("StuckDetectionIgnoresParentContextCancellation", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		configureStuckDetection(executor)

		var (
			informProducerStuckReceived   = make(chan struct{})
			informProducerUnstuckReceived = make(chan struct{})
		)
		executor.ProducerCallbacks.Stuck = func(ctx context.Context, jobRow *rivertype.JobRow) {
			t.Log("Job executor reported stuck")
			close(informProducerStuckReceived)
		}
		executor.ProducerCallbacks.Unstuck = func() {
			t.Log("Job executor reported unstuck (after being stuck)")
			close(informProducerUnstuckReceived)
		}

		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error {
			riversharedtest.WaitOrTimeout(t, informProducerStuckReceived)

			select {
			case <-informProducerUnstuckReceived:
				require.FailNow(t, "Executor should not have reported unstuck immediately")
			case <-time.After(10 * time.Millisecond):
				t.Log("Job executor still stuck after wait (this is expected)")
			}

			return nil
		}, nil).MakeUnit(bundle.jobRow)

		ctx, cancel := context.WithCancel(ctx)
		cancel() // cancel immediately

		executor.Execute(ctx)
		_ = riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		riversharedtest.WaitOrTimeout(t, informProducerUnstuckReceived)
	})

	t.Run("StuckDetectionLogsWorkerTimeout", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		// A client timeout long enough that stuck detection can't be firing on
		// it, so the logged timeout below can only have come from the work unit.
		executor.ClientJobTimeout = 1 * time.Minute
		executor.StuckThresholdOverride = 1 * time.Nanosecond // must be greater than 0 to take effect

		var logBuf bytes.Buffer
		executor.Logger = slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))

		var (
			informProducerStuckReceived   = make(chan struct{})
			informProducerUnstuckReceived = make(chan struct{})
		)
		executor.ProducerCallbacks.Stuck = func(ctx context.Context, jobRow *rivertype.JobRow) {
			close(informProducerStuckReceived)
		}
		executor.ProducerCallbacks.Unstuck = func() {
			close(informProducerUnstuckReceived)
		}

		workUnit := &customizableWorkUnit{
			timeout: 5 * time.Millisecond,
			work: func() error {
				riversharedtest.WaitOrTimeout(t, informProducerStuckReceived)
				return nil
			},
		}

		executor.WorkUnit = (&workUnitFactory{
			workUnit: workUnit,
		}).MakeUnit(bundle.jobRow)

		executor.Execute(ctx)
		_ = riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		// The unstuck callback runs after the stuck log line is written, so
		// the buffer is safe to read from here.
		riversharedtest.WaitOrTimeout(t, informProducerUnstuckReceived)

		require.Contains(t, logBuf.String(), "Job appears to be stuck")
		require.Contains(t, logBuf.String(), "timeout=5ms")
	})

	t.Run("SupersededAttemptResultDropped", func(t *testing.T) {
		t.Parallel()

		for _, test := range []struct {
			name       string
			refreshRow bool // worker replaces its row with the second attempt's
			sameNumber bool // the first attempt was given back, like by a snooze
			workErr    error
		}{
			{name: "Cancelled", workErr: rivertype.JobCancel(errors.New("cancelled"))},
			{name: "Completed"},
			{name: "CompletedWithRefreshedRow", refreshRow: true},
			{name: "CompletedWithRefreshedRowAndSameNumber", refreshRow: true, sameNumber: true},
			{name: "CompletedWithSameNumber", sameNumber: true},
			{name: "Errored", workErr: errors.New("job error")},
			{name: "Snoozed", workErr: &rivertype.JobSnoozeError{Duration: 30 * time.Minute}},
		} {
			t.Run(test.name, func(t *testing.T) {
				t.Parallel()

				executor, bundle := setup(t)

				// The job is rescued and claimed again while the first attempt
				// is still working.
				var secondAttempt *rivertype.JobRow
				executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error {
					_, err := bundle.exec.JobUpdateFull(ctx, &riverdriver.JobUpdateFullParams{
						ID:            bundle.jobRow.ID,
						StateDoUpdate: true,
						State:         rivertype.JobStateAvailable,
					})
					require.NoError(t, err)

					res, err := bundle.exec.JobGetAvailable(ctx, &riverdriver.JobGetAvailableParams{
						MaxToLock: 1,
						Now:       new(time.Now().Add(time.Hour)),
						Queue:     rivercommon.QueueDefault,
					})
					require.NoError(t, err)
					require.Len(t, res.Jobs, 1)
					secondAttempt = res.Jobs[0]
					require.Equal(t, 2, secondAttempt.Attempt)

					if test.sameNumber {
						secondAttempt, err = bundle.exec.JobUpdateFull(ctx, &riverdriver.JobUpdateFullParams{
							ID:              bundle.jobRow.ID,
							AttemptDoUpdate: true,
							Attempt:         1,
						})
						require.NoError(t, err)
					}

					if test.refreshRow {
						attemptedAt := bundle.jobRow.AttemptedAt
						*attemptedAt = *secondAttempt.AttemptedAt
						*bundle.jobRow = *secondAttempt
						bundle.jobRow.AttemptedAt = attemptedAt
					}

					return test.workErr
				}, nil).MakeUnit(bundle.jobRow)

				executor.Execute(ctx)

				job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: bundle.jobRow.ID})
				require.NoError(t, err)
				require.Equal(t, secondAttempt, job)

				select {
				case updates := <-bundle.updateCh:
					t.Fatalf("unexpected job updates: %+v", updates)
				default:
				}
			})
		}
	})

	t.Run("Panic", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)
		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { panic("panic val") }, nil).MakeUnit(bundle.jobRow)

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.WithinDuration(t, executor.ClientRetryPolicy.NextRetry(bundle.jobRow), job.ScheduledAt, 1*time.Second)
		require.Equal(t, rivertype.JobStateRetryable, job.State)
		require.Len(t, job.Errors, 1)
		// Sufficient enough to ensure that the stack trace is included:
		require.Contains(t, job.Errors[0].Trace, "internal/jobexecutor/job_executor.go")
	})

	t.Run("PanicAgainAfterRetry", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		setAttempt(t, bundle, 2)

		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { panic("panic val") }, nil).MakeUnit(bundle.jobRow)

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.WithinDuration(t, executor.ClientRetryPolicy.NextRetry(bundle.jobRow), job.ScheduledAt, 1*time.Second)
		require.Equal(t, rivertype.JobStateRetryable, job.State)
	})

	t.Run("PanicDiscardsJobAfterTooManyAttempts", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		setAttempt(t, bundle, bundle.jobRow.MaxAttempts)

		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { panic("panic val") }, nil).MakeUnit(bundle.jobRow)

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.WithinDuration(t, time.Now(), *job.FinalizedAt, 1*time.Second)
		require.Equal(t, rivertype.JobStateDiscarded, job.State)
	})

	t.Run("PanicWithPanicHandler", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		// Add a middleware so we can verify it's in the trace too:
		executor.PluginLookupGlobal = pluginlookup.NewPluginLookup([]any{
			&testMiddleware{
				work: func(ctx context.Context, job *rivertype.JobRow, next func(context.Context) error) error {
					return next(ctx)
				},
			},
		})

		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error {
			panic("panic val")
		}, nil).MakeUnit(bundle.jobRow)
		bundle.errorHandler.HandlePanicFunc = func(ctx context.Context, job *rivertype.JobRow, panicVal any, trace string) *ErrorHandlerResult {
			require.Equal(t, "panic val", panicVal)
			require.NotContains(t, trace, "runtime/debug.Stack()\n")
			require.Contains(t, trace, "(*testMiddleware).Work")
			// Ensure that the first frame (i.e. the file and line info) corresponds
			// to the code that raised the panic. This ensures we've stripped out
			// irrelevant frames like the ones from the runtime package which
			// generated the trace, or the panic rescuing code.
			lines := strings.Split(trace, "\n")
			require.GreaterOrEqual(t, len(lines), 2, "expected at least one frame in the stack trace")
			firstFrame := lines[1] // this line contains the file and line of the panic origin
			require.Contains(t, firstFrame, "job_executor_test.go")

			return nil
		}

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateRetryable, job.State)

		require.True(t, bundle.errorHandler.HandlePanicCalled)
	})

	t.Run("PanicWithPanicHandlerSetCancelled", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { panic("panic val") }, nil).MakeUnit(bundle.jobRow)
		bundle.errorHandler.HandlePanicFunc = func(ctx context.Context, job *rivertype.JobRow, panicVal any, trace string) *ErrorHandlerResult {
			return &ErrorHandlerResult{SetCancelled: true}
		}

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateCancelled, job.State)

		require.True(t, bundle.errorHandler.HandlePanicCalled)
	})

	t.Run("PanicWithPanicHandlerPanic", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { panic("panic val") }, nil).MakeUnit(bundle.jobRow)
		bundle.errorHandler.HandlePanicFunc = func(ctx context.Context, job *rivertype.JobRow, panicVal any, trace string) *ErrorHandlerResult {
			panic("panic handler panicked!")
		}

		executor.Execute(ctx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateRetryable, job.State)

		require.True(t, bundle.errorHandler.HandlePanicCalled)
	})

	t.Run("CancelFuncCleanedUpEvenWithoutCancel", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { return nil }, nil).MakeUnit(bundle.jobRow)

		workCtx, cancelFunc := context.WithCancelCause(ctx)
		executor.CancelFunc = cancelFunc

		executor.Execute(workCtx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		require.ErrorIs(t, context.Cause(workCtx), errExecutorDefaultCancel)
	})

	runCancelTest := func(t *testing.T, returnErr error) *rivertype.JobRow { //nolint:thelper
		executor, bundle := setup(t)

		// ensure we still have remaining attempts:
		require.Greater(t, bundle.jobRow.MaxAttempts, bundle.jobRow.Attempt)

		jobStarted := make(chan struct{})
		haveCancelled := make(chan struct{})
		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error {
			close(jobStarted)
			<-haveCancelled
			return returnErr
		}, nil).MakeUnit(bundle.jobRow)

		go func() {
			<-jobStarted
			executor.Cancel(ctx)
			close(haveCancelled)
		}()

		workCtx, cancelFunc := context.WithCancelCause(ctx)
		executor.CancelFunc = cancelFunc
		t.Cleanup(func() { cancelFunc(nil) })

		executor.Execute(workCtx)
		riversharedtest.WaitOrTimeout(t, bundle.updateCh)

		jobRow, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{
			ID:     bundle.jobRow.ID,
			Schema: "",
		})
		require.NoError(t, err)
		return jobRow
	}

	t.Run("RemoteCancellationViaCancel", func(t *testing.T) {
		t.Parallel()

		job := runCancelTest(t, errors.New("a non-nil error"))

		require.WithinDuration(t, time.Now(), *job.FinalizedAt, 2*time.Second)
		require.Equal(t, rivertype.JobStateCancelled, job.State)
		require.Len(t, job.Errors, 1)
		require.WithinDuration(t, time.Now(), job.Errors[0].At, 2*time.Second)
		require.Equal(t, 1, job.Errors[0].Attempt)
		require.Equal(t, "JobCancelError: job cancelled remotely", job.Errors[0].Error)
		require.Equal(t, rivertype.ErrJobCancelledRemotely.Error(), job.Errors[0].Error)
		require.Empty(t, job.Errors[0].Trace)
	})

	t.Run("RemoteCancellationJobNotCancelledIfNoErrorReturned", func(t *testing.T) {
		t.Parallel()

		job := runCancelTest(t, nil)

		require.WithinDuration(t, time.Now(), *job.FinalizedAt, 2*time.Second)
		require.Equal(t, rivertype.JobStateCompleted, job.State)
		require.Empty(t, job.Errors)
	})

	t.Run("WorkHooks", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		var (
			workBeginCalled bool
			workEndCalled   bool
		)
		executor.PluginLookupGlobal = pluginlookup.NewPluginLookup([]any{
			HookWorkBeginFunc(func(ctx context.Context, job *rivertype.JobRow) error {
				workBeginCalled = true
				return nil
			}),
			HookWorkEndFunc(func(ctx context.Context, job *rivertype.JobRow, err error) error {
				workEndCalled = true
				return err
			}),
		})
		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error { return nil }, nil).MakeUnit(bundle.jobRow)

		executor.Execute(ctx)
		jobsUpdated := riversharedtest.WaitOrTimeout(t, bundle.updateCh)
		require.Len(t, jobsUpdated, 1)
		require.Empty(t, jobsUpdated[0].Job.Errors)

		require.True(t, workBeginCalled)
		require.True(t, workEndCalled)
	})

	t.Run("WorkEndErrorPassThrough", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		var (
			workEnd1Called bool
			workEnd2Called bool
		)
		executor.PluginLookupGlobal = pluginlookup.NewPluginLookup([]any{
			HookWorkEndFunc(func(ctx context.Context, job *rivertype.JobRow, err error) error {
				workEnd1Called = true
				require.EqualError(t, err, "job error")
				return err
			}),
			HookWorkEndFunc(func(ctx context.Context, job *rivertype.JobRow, err error) error {
				workEnd2Called = true
				require.EqualError(t, err, "job error")
				return err
			}),
		})
		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error {
			return errors.New("job error")
		}, nil).MakeUnit(bundle.jobRow)

		executor.Execute(ctx)
		jobsUpdated := riversharedtest.WaitOrTimeout(t, bundle.updateCh)
		require.Len(t, jobsUpdated, 1)
		require.Equal(t, "job error", jobsUpdated[0].Job.Errors[0].Error)

		require.True(t, workEnd1Called)
		require.True(t, workEnd2Called)
	})

	t.Run("WorkEndErrorSuppression", func(t *testing.T) {
		t.Parallel()

		executor, bundle := setup(t)

		var (
			workEnd1Called bool
			workEnd2Called bool
		)
		executor.PluginLookupGlobal = pluginlookup.NewPluginLookup([]any{
			HookWorkEndFunc(func(ctx context.Context, job *rivertype.JobRow, err error) error {
				workEnd1Called = true
				require.EqualError(t, err, "job error")
				return err
			}),
			HookWorkEndFunc(func(ctx context.Context, job *rivertype.JobRow, err error) error {
				workEnd2Called = true
				require.EqualError(t, err, "job error")
				return nil // second hook suppresses the error
			}),
		})
		executor.WorkUnit = newWorkUnitFactoryWithCustomRetry(func() error {
			return errors.New("job error")
		}, nil).MakeUnit(bundle.jobRow)

		executor.Execute(ctx)
		jobsUpdated := riversharedtest.WaitOrTimeout(t, bundle.updateCh)
		require.Len(t, jobsUpdated, 1)
		require.Empty(t, jobsUpdated[0].Job.Errors)

		require.True(t, workEnd1Called)
		require.True(t, workEnd2Called)
	})
}

func TestNextSnoozeCount_InvalidCounters(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name  string
		value string
	}{
		{name: "Array", value: `[3]`},
		{name: "Boolean", value: `true`},
		{name: "ExcessiveInteger", value: `9223372036854775808`},
		{name: "ExcessiveNumber", value: `1e400`},
		{name: "ExponentString", value: `"1e3"`},
		{name: "FractionalNumber", value: `2.9`},
		{name: "FractionalString", value: `"4.5"`},
		{name: "MaxInteger", value: `9223372036854775807`},
		{name: "NegativeInteger", value: `-2`},
		{name: "Null", value: `null`},
		{name: "NumericString", value: `"4"`},
		{name: "Object", value: `{"count":3}`},
		{name: "String", value: `"abc"`},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			metadata := []byte(`{"snoozes":` + testCase.value + `}`)
			require.NotPanics(t, func() {
				// The return type guarantees an integer. Invalid-value coercion
				// is intentionally not pinned to a particular result.
				_ = NextSnoozeCount(metadata)
			})
		})
	}
}

//
// *Func types are copied from the top level River package because they can't be
// accessed from here.
//

type HookWorkBeginFunc func(ctx context.Context, job *rivertype.JobRow) error

func (f HookWorkBeginFunc) WorkBegin(ctx context.Context, job *rivertype.JobRow) error {
	return f(ctx, job)
}

func (f HookWorkBeginFunc) IsHook() bool   { return true }
func (f HookWorkBeginFunc) IsPlugin() bool { return true }

type HookWorkEndFunc func(ctx context.Context, job *rivertype.JobRow, err error) error

func (f HookWorkEndFunc) WorkEnd(ctx context.Context, job *rivertype.JobRow, err error) error {
	return f(ctx, job, err)
}

func (f HookWorkEndFunc) IsHook() bool   { return true }
func (f HookWorkEndFunc) IsPlugin() bool { return true }

type testMiddleware struct {
	work func(ctx context.Context, job *rivertype.JobRow, next func(context.Context) error) error
}

func (m *testMiddleware) IsMiddleware() bool { return true }
func (m *testMiddleware) IsPlugin() bool     { return true }

func (m *testMiddleware) Work(ctx context.Context, job *rivertype.JobRow, next func(context.Context) error) error {
	return m.work(ctx, job, next)
}

// errorBundle is for testing withJobAndErrorsByID.
type errorBundle struct { //nolint:errname
	errorsByID map[int64]error
	jobs       []*rivertype.JobRow
}

func (eb *errorBundle) Error() string { return "error bundle" }

func (eb *errorBundle) ErrorsByID() map[int64]error { return eb.errorsByID }
func (eb *errorBundle) Jobs() []*rivertype.JobRow   { return eb.jobs }

var _ withJobsAndErrorsByID = (*errorBundle)(nil)
