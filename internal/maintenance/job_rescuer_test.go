package maintenance

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/internal/pluginlookup"
	"github.com/riverqueue/river/internal/riverinternaltest/retrypolicytest"
	"github.com/riverqueue/river/internal/workunit"
	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivershared/riverpilot"
	"github.com/riverqueue/river/rivershared/riversharedmaintenance"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivershared/startstoptest"
	"github.com/riverqueue/river/rivershared/testfactory"
	"github.com/riverqueue/river/rivershared/util/timeutil"
	"github.com/riverqueue/river/rivertype"
)

// callbackWorkUnitFactory wraps a Worker to implement workUnitFactory.
type callbackWorkUnitFactory struct {
	Callback     func(ctx context.Context, jobRow *rivertype.JobRow) error
	nextRetry    func() time.Time // defaults to 30 seconds from now
	timeout      time.Duration    // defaults to 0, which signals default timeout
	timeoutPanic any              // panics with this value if set
	unmarshalErr error
}

func (w *callbackWorkUnitFactory) MakeUnit(jobRow *rivertype.JobRow) workunit.WorkUnit {
	return &callbackWorkUnit{
		callback:     w.Callback,
		jobRow:       jobRow,
		nextRetry:    w.nextRetry,
		timeout:      w.timeout,
		timeoutPanic: w.timeoutPanic,
		unmarshalErr: w.unmarshalErr,
	}
}

// callbackWorkUnit implements workUnit for a job and Worker.
type callbackWorkUnit struct {
	callback     func(ctx context.Context, jobRow *rivertype.JobRow) error
	jobRow       *rivertype.JobRow
	nextRetry    func() time.Time
	timeout      time.Duration // defaults to 0, which signals default timeout
	timeoutPanic any
	unmarshalErr error
}

func (w *callbackWorkUnit) PluginLookup(cache *pluginlookup.JobPluginLookup) *pluginlookup.PluginLookup {
	return nil
}
func (w *callbackWorkUnit) Middleware() []rivertype.WorkerMiddleware { return nil }
func (w *callbackWorkUnit) NextRetry() time.Time {
	if w.unmarshalErr != nil {
		panic("NextRetry must not be called after UnmarshalJob returns an error")
	}
	if w.nextRetry != nil {
		return w.nextRetry()
	}
	return time.Now().Add(30 * time.Second)
}

func (w *callbackWorkUnit) Timeout() time.Duration {
	if w.unmarshalErr != nil {
		panic("Timeout must not be called after UnmarshalJob returns an error")
	}
	if w.timeoutPanic != nil {
		panic(w.timeoutPanic)
	}
	return w.timeout
}
func (w *callbackWorkUnit) Work(ctx context.Context) error { return w.callback(ctx, w.jobRow) }
func (w *callbackWorkUnit) UnmarshalJob() error            { return w.unmarshalErr }

type SimpleClientRetryPolicy struct{}

func (p *SimpleClientRetryPolicy) NextRetry(job *rivertype.JobRow) time.Time {
	errorCount := len(job.Errors) + 1
	retrySeconds := math.Pow(float64(errorCount), 4)
	return job.AttemptedAt.Add(timeutil.SecondsAsDuration(retrySeconds))
}

type jobRescuerPilotSpy struct {
	riverpilot.StandardPilot

	jobGetStuckCalls    atomic.Int64
	jobGetStuckParams   *riverdriver.JobGetStuckParams
	jobRescueManyCalls  atomic.Int64
	jobRescueManyParams *riverdriver.JobRescueManyParams
}

func (p *jobRescuerPilotSpy) JobGetStuck(ctx context.Context, exec riverdriver.Executor, params *riverdriver.JobGetStuckParams) ([]*rivertype.JobRow, error) {
	p.jobGetStuckCalls.Add(1)
	p.jobGetStuckParams = params
	return p.StandardPilot.JobGetStuck(ctx, exec, params)
}

func (p *jobRescuerPilotSpy) JobRescueMany(ctx context.Context, exec riverdriver.Executor, params *riverdriver.JobRescueManyParams) (*struct{}, error) {
	p.jobRescueManyCalls.Add(1)
	p.jobRescueManyParams = params
	return p.StandardPilot.JobRescueMany(ctx, exec, params)
}

type jobRescuerPilotWithoutJobRescuer struct {
	riverpilot.Pilot
}

func TestJobRescuer(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	const (
		rescuerJobKind            = "rescuer"
		rescuerJobKindLongTimeout = "rescuer_long_timeout"
		rescuerJobKindNoTimeout   = "rescuer_no_timeout"
	)

	type testBundle struct {
		exec          riverdriver.Executor
		rescueHorizon time.Time
	}

	setup := func(t *testing.T) (*JobRescuer, *testBundle) {
		t.Helper()

		tx := riverdbtest.TestTxPgx(ctx, t)
		bundle := &testBundle{
			exec:          riverpgxv5.New(nil).UnwrapExecutor(tx),
			rescueHorizon: time.Now().Add(-JobRescuerRescueAfterDefault),
		}

		rescuer := NewRescuer(
			riversharedtest.BaseServiceArchetype(t),
			&JobRescuerConfig{
				ClientRetryPolicy: &SimpleClientRetryPolicy{},
				Interval:          JobRescuerIntervalDefault,
				RescueAfter:       JobRescuerRescueAfterDefault,
				WorkUnitFactoryFunc: func(kind string) workunit.WorkUnitFactory {
					emptyCallback := func(ctx context.Context, jobRow *rivertype.JobRow) error { return nil }

					switch kind {
					case rescuerJobKind:
						return &callbackWorkUnitFactory{Callback: emptyCallback}
					case rescuerJobKindLongTimeout:
						return &callbackWorkUnitFactory{Callback: emptyCallback, timeout: JobRescuerRescueAfterDefault + 5*time.Minute}
					case rescuerJobKindNoTimeout:
						return &callbackWorkUnitFactory{Callback: emptyCallback, timeout: -1}
					}
					panic("unhandled kind: " + kind)
				},
			},
			bundle.exec)
		rescuer.StaggerStartupDisable(true)
		rescuer.TestSignals.Init(t)
		t.Cleanup(rescuer.Stop)

		return rescuer, bundle
	}

	t.Run("DoesNotRescueWorkerInheritingDisabledClientTimeout", func(t *testing.T) {
		t.Parallel()

		rescuer, bundle := setup(t)
		rescuer.Config.ClientJobTimeout = -1

		job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKind), State: new(rivertype.JobStateRunning), AttemptedAt: new(bundle.rescueHorizon.Add(-24 * time.Hour)), MaxAttempts: new(5)})

		_, err := rescuer.runOnce(ctx)
		require.NoError(t, err)

		jobAfter, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: job.ID, Schema: rescuer.Config.Schema})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateRunning, jobAfter.State)
	})

	t.Run("Defaults", func(t *testing.T) {
		t.Parallel()

		cleaner := NewRescuer(
			riversharedtest.BaseServiceArchetype(t),
			&JobRescuerConfig{
				ClientRetryPolicy:   &SimpleClientRetryPolicy{},
				WorkUnitFactoryFunc: func(kind string) workunit.WorkUnitFactory { return nil },
			},
			nil,
		)

		require.Equal(t, JobRescuerRescueAfterDefault, cleaner.Config.RescueAfter)
		require.Equal(t, JobRescuerIntervalDefault, cleaner.Config.Interval)
	})

	t.Run("StartStopStress", func(t *testing.T) {
		t.Parallel()

		rescuer, _ := setup(t)
		rescuer.Logger = riversharedtest.LoggerWarn(t) // loop started/stop log is very noisy; suppress
		rescuer.TestSignals = JobRescuerTestSignals{}  // deinit so channels don't fill

		startstoptest.Stress(ctx, t, rescuer)
	})

	t.Run("RescuesStuckJobs", func(t *testing.T) {
		t.Parallel()

		rescuer, bundle := setup(t)

		stuckToRetryJob1 := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKind), State: new(rivertype.JobStateRunning), AttemptedAt: new(bundle.rescueHorizon.Add(-1 * time.Hour)), MaxAttempts: new(5)})
		stuckToRetryJob2 := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKind), State: new(rivertype.JobStateRunning), AttemptedAt: new(bundle.rescueHorizon.Add(-1 * time.Minute)), MaxAttempts: new(5)})
		stuckToRetryJob3 := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKind), State: new(rivertype.JobStateRunning), AttemptedAt: new(bundle.rescueHorizon.Add(1 * time.Minute)), MaxAttempts: new(5)}) // won't be rescued

		// Already at max attempts:
		stuckToDiscardJob1 := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKind), State: new(rivertype.JobStateRunning), Attempt: new(5), AttemptedAt: new(bundle.rescueHorizon.Add(-1 * time.Hour)), MaxAttempts: new(5)})
		stuckToDiscardJob2 := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKind), State: new(rivertype.JobStateRunning), Attempt: new(5), AttemptedAt: new(bundle.rescueHorizon.Add(1 * time.Minute)), MaxAttempts: new(5)}) // won't be rescued

		// Marked as cancelled by query:
		cancelTime := time.Now().UTC().Format(time.RFC3339Nano)
		stuckToCancelJob1 := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKind), State: new(rivertype.JobStateRunning), AttemptedAt: new(bundle.rescueHorizon.Add(-1 * time.Hour)), Metadata: fmt.Appendf(nil, `{"cancel_attempted_at": %q}`, cancelTime), MaxAttempts: new(5)})
		stuckToCancelJob2 := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKind), State: new(rivertype.JobStateRunning), AttemptedAt: new(bundle.rescueHorizon.Add(1 * time.Minute)), Metadata: fmt.Appendf(nil, `{"cancel_attempted_at": %q}`, cancelTime), MaxAttempts: new(5)}) // won't be rescued

		// these aren't touched because they're in ineligible states
		notRunningJob1 := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKind), FinalizedAt: new(bundle.rescueHorizon.Add(-1 * time.Hour)), State: new(rivertype.JobStateCompleted), AttemptedAt: new(bundle.rescueHorizon.Add(-1 * time.Hour)), MaxAttempts: new(5)})
		notRunningJob2 := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKind), FinalizedAt: new(bundle.rescueHorizon.Add(-1 * time.Hour)), State: new(rivertype.JobStateDiscarded), AttemptedAt: new(bundle.rescueHorizon.Add(-1 * time.Hour)), MaxAttempts: new(5)})
		notRunningJob3 := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKind), FinalizedAt: new(bundle.rescueHorizon.Add(-1 * time.Hour)), State: new(rivertype.JobStateCancelled), AttemptedAt: new(bundle.rescueHorizon.Add(-1 * time.Hour)), MaxAttempts: new(5)})

		// Jobs with worker-specific long timeouts. The first isn't rescued
		// because the difference between its `attempted_at` and now is still
		// within the timeout threshold. The second _is_ rescued because it
		// started earlier and even with the longer timeout, has still timed out.
		longTimeOutJob1 := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKindLongTimeout), State: new(rivertype.JobStateRunning), AttemptedAt: new(bundle.rescueHorizon.Add(-1 * time.Minute)), MaxAttempts: new(5)})
		longTimeOutJob2 := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKindLongTimeout), State: new(rivertype.JobStateRunning), AttemptedAt: new(bundle.rescueHorizon.Add(-6 * time.Minute)), MaxAttempts: new(5)})

		noTimeoutJob := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKindNoTimeout), State: new(rivertype.JobStateRunning), AttemptedAt: new(bundle.rescueHorizon.Add(-24 * time.Hour)), MaxAttempts: new(5)})

		require.NoError(t, rescuer.Start(ctx))

		rescuer.TestSignals.FetchedBatch.WaitOrTimeout()
		rescuer.TestSignals.UpdatedBatch.WaitOrTimeout()

		confirmRetried := func(jobBefore *rivertype.JobRow) {
			jobAfter, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: jobBefore.ID, Schema: rescuer.Config.Schema})
			require.NoError(t, err)
			require.Equal(t, rivertype.JobStateRetryable, jobAfter.State)

			require.Len(t, jobAfter.Errors, 1)
			attemptError := jobAfter.Errors[0]
			require.Zero(t, attemptError.Attempt)
			require.Equal(t, "Stuck job rescued by JobRescuer", attemptError.Error)
			require.Empty(t, attemptError.Trace)
		}

		var err error
		confirmRetried(stuckToRetryJob1)
		confirmRetried(stuckToRetryJob2)

		job3After, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: stuckToRetryJob3.ID, Schema: rescuer.Config.Schema})
		require.NoError(t, err)
		require.Equal(t, stuckToRetryJob3.State, job3After.State) // not rescued

		discardJob1After, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: stuckToDiscardJob1.ID, Schema: rescuer.Config.Schema})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateDiscarded, discardJob1After.State)
		require.WithinDuration(t, time.Now(), *discardJob1After.FinalizedAt, 5*time.Second)
		require.Len(t, discardJob1After.Errors, 1)

		discardJob2After, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: stuckToDiscardJob2.ID, Schema: rescuer.Config.Schema})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateRunning, discardJob2After.State)
		require.Nil(t, discardJob2After.FinalizedAt)

		cancelJob1After, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: stuckToCancelJob1.ID, Schema: rescuer.Config.Schema})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateCancelled, cancelJob1After.State)
		require.WithinDuration(t, time.Now(), *cancelJob1After.FinalizedAt, 5*time.Second)
		require.Len(t, cancelJob1After.Errors, 1)

		cancelJob2After, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: stuckToCancelJob2.ID, Schema: rescuer.Config.Schema})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateRunning, cancelJob2After.State)
		require.Nil(t, cancelJob2After.FinalizedAt)

		notRunningJob1After, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: notRunningJob1.ID, Schema: rescuer.Config.Schema})
		require.NoError(t, err)
		require.Equal(t, notRunningJob1.State, notRunningJob1After.State)
		notRunningJob2After, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: notRunningJob2.ID, Schema: rescuer.Config.Schema})
		require.NoError(t, err)
		require.Equal(t, notRunningJob2.State, notRunningJob2After.State)
		notRunningJob3After, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: notRunningJob3.ID, Schema: rescuer.Config.Schema})
		require.NoError(t, err)
		require.Equal(t, notRunningJob3.State, notRunningJob3After.State)

		notTimedOutJob1After, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: longTimeOutJob1.ID, Schema: rescuer.Config.Schema})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateRunning, notTimedOutJob1After.State)
		notTimedOutJob2After, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: longTimeOutJob2.ID, Schema: rescuer.Config.Schema})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateRetryable, notTimedOutJob2After.State)

		noTimeoutJobAfter, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: noTimeoutJob.ID, Schema: rescuer.Config.Schema})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateRunning, noTimeoutJobAfter.State)
	})

	t.Run("RescuesInBatches", func(t *testing.T) {
		t.Parallel()

		rescuer, bundle := setup(t)
		rescuer.Config.Default = 10 // reduced size for test speed

		// Add one to our chosen batch size to get one extra job and therefore
		// one extra batch, ensuring that we've tested working multiple.
		numJobs := rescuer.Config.Default + 1

		jobs := make([]*rivertype.JobRow, numJobs)

		for i := range numJobs {
			job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKind), State: new(rivertype.JobStateRunning), AttemptedAt: new(bundle.rescueHorizon.Add(-1 * time.Hour)), MaxAttempts: new(5)})
			jobs[i] = job
		}

		require.NoError(t, rescuer.Start(ctx))

		// See comment above. Exactly two batches are expected.
		rescuer.TestSignals.FetchedBatch.WaitOrTimeout()
		rescuer.TestSignals.UpdatedBatch.WaitOrTimeout()
		rescuer.TestSignals.FetchedBatch.WaitOrTimeout()
		rescuer.TestSignals.UpdatedBatch.WaitOrTimeout() // need to wait until after this for the conn to be free

		for _, job := range jobs {
			jobUpdated, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: job.ID, Schema: rescuer.Config.Schema})
			require.NoError(t, err)
			require.Equal(t, rivertype.JobStateRetryable, jobUpdated.State)
		}
	})

	// A worker's panic or unusable retry time must not affect other jobs, or crash
	// the program.
	t.Run("RescuesJobsOfWorkersThatMisbehave", func(t *testing.T) {
		t.Parallel()

		rescuer, bundle := setup(t)

		workUnitFactories := map[string]workunit.WorkUnitFactory{
			"healthy":             &callbackWorkUnitFactory{},
			"next_retry_panics":   &callbackWorkUnitFactory{nextRetry: func() time.Time { panic("retry policy panic") }},
			"next_retry_rounds":   &callbackWorkUnitFactory{nextRetry: func() time.Time { return time.Date(10_000, 1, 1, 0, 0, 0, -1_000, time.UTC) }},
			"next_retry_too_late": &callbackWorkUnitFactory{nextRetry: func() time.Time { return time.Date(300_000, 1, 1, 0, 0, 0, 0, time.UTC) }},
			"next_retry_too_soon": &callbackWorkUnitFactory{nextRetry: func() time.Time { return time.Time{}.Add(time.Nanosecond) }},
			"next_retry_zero":     &callbackWorkUnitFactory{nextRetry: func() time.Time { return time.Time{} }}, // uses the client's policy
			"timeout_panics":      &callbackWorkUnitFactory{timeoutPanic: "timeout panic"},
		}
		rescuer.Config.ClientRetryPolicy = &retrypolicytest.RetryPolicyInvalid{}
		rescuer.Config.WorkUnitFactoryFunc = func(kind string) workunit.WorkUnitFactory { return workUnitFactories[kind] }

		jobs := make(map[string]*rivertype.JobRow)
		for kind := range workUnitFactories {
			jobs[kind] = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{
				AttemptedAt: new(bundle.rescueHorizon.Add(-time.Minute)),
				Kind:        &kind,
				MaxAttempts: new(5),
				State:       new(rivertype.JobStateRunning),
			})
		}

		res, err := rescuer.runOnce(ctx)
		require.NoError(t, err)
		require.Equal(t, int64(len(workUnitFactories)), res.NumJobsRetried)

		for kind, expectedDelay := range map[string]time.Duration{
			"healthy":             30 * time.Second,
			"next_retry_panics":   time.Second, // default policy
			"next_retry_too_soon": time.Second, // default policy
			"next_retry_zero":     time.Second, // default policy
			"timeout_panics":      30 * time.Second,
		} {
			job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: jobs[kind].ID})
			require.NoError(t, err)
			require.Equal(t, rivertype.JobStateRetryable, job.State, kind)
			require.WithinDuration(t, time.Now().Add(expectedDelay), job.ScheduledAt, 10*time.Second, kind)
		}

		// Times that are too late become the latest one that can be stored.
		for _, kind := range []string{"next_retry_rounds", "next_retry_too_late"} {
			job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: jobs[kind].ID})
			require.NoError(t, err)
			require.Equal(t, rivertype.JobStateRetryable, job.State, kind)
			require.WithinDuration(t, time.Date(9999, 12, 30, 22, 0, 0, 0, time.UTC), job.ScheduledAt, 0, kind)
		}
	})

	t.Run("RescuesPastFullBatchOfJobsWithNoTimeout", func(t *testing.T) {
		t.Parallel()

		rescuer, bundle := setup(t)
		rescuer.Config.Default = 3

		noTimeoutJobs := make([]*rivertype.JobRow, rescuer.Config.Default+1)
		for i := range noTimeoutJobs {
			noTimeoutJobs[i] = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKindNoTimeout), State: new(rivertype.JobStateRunning), AttemptedAt: new(bundle.rescueHorizon.Add(-24 * time.Hour)), MaxAttempts: new(5)})
		}
		jobToRescue := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKind), State: new(rivertype.JobStateRunning), AttemptedAt: new(bundle.rescueHorizon.Add(-1 * time.Hour)), MaxAttempts: new(5)})

		_, err := rescuer.runOnce(ctx)
		require.NoError(t, err)

		for _, job := range noTimeoutJobs {
			jobAfter, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: job.ID, Schema: rescuer.Config.Schema})
			require.NoError(t, err)
			require.Equal(t, rivertype.JobStateRunning, jobAfter.State)
		}

		jobToRescueAfter, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: jobToRescue.ID, Schema: rescuer.Config.Schema})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateRetryable, jobToRescueAfter.State)
	})

	t.Run("CustomizableInterval", func(t *testing.T) {
		t.Parallel()

		cleaner, _ := setup(t)
		cleaner.Config.Interval = 1 * time.Microsecond

		require.NoError(t, cleaner.Start(ctx))

		// This should trigger ~immediately every time:
		for i := range 5 {
			t.Logf("Iteration %d", i)
			cleaner.TestSignals.FetchedBatch.WaitOrTimeout()
		}
	})

	t.Run("StopsImmediately", func(t *testing.T) {
		t.Parallel()

		cleaner, _ := setup(t)
		cleaner.Config.Interval = time.Minute // should only trigger once for the initial run

		require.NoError(t, cleaner.Start(ctx))
		cleaner.Stop()
	})

	t.Run("RespectsContextCancellation", func(t *testing.T) {
		t.Parallel()

		cleaner, _ := setup(t)
		cleaner.Config.Interval = time.Minute // should only trigger once for the initial run

		ctx, cancelFunc := context.WithCancel(ctx)

		require.NoError(t, cleaner.Start(ctx))

		// To avoid a potential race, make sure to get a reference to the
		// service's stopped channel _before_ cancellation as it's technically
		// possible for the cancel to "win" and remove the stopped channel
		// before we can start waiting on it.
		stopped := cleaner.Stopped()
		cancelFunc()
		riversharedtest.WaitOrTimeout(t, stopped)
	})

	t.Run("UnmarshalErrorDiscardsAtMaxAttempts", func(t *testing.T) {
		t.Parallel()

		rescuer, _ := setup(t)

		rescuer.Config.WorkUnitFactoryFunc = func(kind string) workunit.WorkUnitFactory {
			return &callbackWorkUnitFactory{
				unmarshalErr: errors.New("invalid job args"),
			}
		}

		attemptedAt := time.Now().Add(-2 * JobRescuerRescueAfterDefault)
		job := &rivertype.JobRow{
			ID:          123,
			Attempt:     5,
			AttemptedAt: &attemptedAt,
			Kind:        rescuerJobKind,
			MaxAttempts: 5,
		}

		decision, retryAt := rescuer.makeRetryDecision(ctx, job, time.Now())
		require.Equal(t, jobRetryDecisionDiscard, decision)
		require.Zero(t, retryAt)
	})

	t.Run("UnmarshalErrorRetriesWithClientPolicy", func(t *testing.T) {
		t.Parallel()

		rescuer, _ := setup(t)

		rescuer.Config.WorkUnitFactoryFunc = func(kind string) workunit.WorkUnitFactory {
			return &callbackWorkUnitFactory{
				unmarshalErr: errors.New("invalid job args"),
			}
		}

		attemptedAt := time.Now().Add(-2 * JobRescuerRescueAfterDefault)
		job := &rivertype.JobRow{
			ID:          123,
			Attempt:     1,
			AttemptedAt: &attemptedAt,
			Kind:        rescuerJobKind,
			MaxAttempts: 5,
		}
		expectedRetryAt := rescuer.Config.ClientRetryPolicy.NextRetry(job)

		decision, retryAt := rescuer.makeRetryDecision(ctx, job, time.Now())
		require.Equal(t, jobRetryDecisionRetry, decision)
		require.Equal(t, expectedRetryAt, retryAt)
	})

	t.Run("UsesPilot", func(t *testing.T) {
		t.Parallel()

		rescuer, bundle := setup(t)
		pilot := &jobRescuerPilotSpy{}
		rescuer.Config.Pilot = pilot

		job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKind), State: new(rivertype.JobStateRunning), AttemptedAt: new(bundle.rescueHorizon.Add(-1 * time.Hour)), MaxAttempts: new(5)})

		_, err := rescuer.runOnce(ctx)
		require.NoError(t, err)

		require.Equal(t, int64(1), pilot.jobGetStuckCalls.Load())
		require.Equal(t, rescuer.Config.Default, pilot.jobGetStuckParams.Max)
		require.Equal(t, int64(1), pilot.jobRescueManyCalls.Load())
		require.Equal(t, []int64{job.ID}, pilot.jobRescueManyParams.ID)
		require.Equal(t, pilot.jobGetStuckParams.StuckHorizon, pilot.jobRescueManyParams.StuckHorizon)
	})

	t.Run("UsesExecutorFallbackForPilotWithoutJobRescuer", func(t *testing.T) {
		t.Parallel()

		rescuer, bundle := setup(t)
		rescuer.Config.Pilot = &jobRescuerPilotWithoutJobRescuer{Pilot: rescuer.Config.Pilot}

		_, implementsJobRescuer := rescuer.Config.Pilot.(riverpilot.PilotJobRescuer)
		require.False(t, implementsJobRescuer)

		job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKind), State: new(rivertype.JobStateRunning), AttemptedAt: new(bundle.rescueHorizon.Add(-1 * time.Hour)), MaxAttempts: new(5)})

		_, err := rescuer.runOnce(ctx)
		require.NoError(t, err)

		jobAfter, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: job.ID, Schema: rescuer.Config.Schema})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateRetryable, jobAfter.State)
	})

	t.Run("CanRunMultipleTimes", func(t *testing.T) {
		t.Parallel()

		rescuer, bundle := setup(t)
		rescuer.Config.Interval = time.Minute // should only trigger once for the initial run

		job1 := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKind), State: new(rivertype.JobStateRunning), Attempt: new(5), AttemptedAt: new(bundle.rescueHorizon.Add(-1 * time.Hour)), MaxAttempts: new(5)})

		require.NoError(t, rescuer.Start(ctx))

		rescuer.TestSignals.FetchedBatch.WaitOrTimeout()
		rescuer.TestSignals.UpdatedBatch.WaitOrTimeout()

		rescuer.Stop()

		job2 := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new(rescuerJobKind), State: new(rivertype.JobStateRunning), Attempt: new(5), AttemptedAt: new(bundle.rescueHorizon.Add(-1 * time.Minute)), MaxAttempts: new(5)})

		require.NoError(t, rescuer.Start(ctx))

		rescuer.TestSignals.FetchedBatch.WaitOrTimeout()
		rescuer.TestSignals.UpdatedBatch.WaitOrTimeout()

		job1After, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: job1.ID, Schema: rescuer.Config.Schema})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateDiscarded, job1After.State)
		job2After, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: job2.ID, Schema: rescuer.Config.Schema})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateDiscarded, job2After.State)
	})

	t.Run("ReducedBatchSizeBreakerTrips", func(t *testing.T) {
		t.Parallel()

		rescuer, _ := setup(t)

		ctx, cancel := context.WithTimeout(ctx, 1*time.Nanosecond)
		defer cancel()

		// Starts at default batch size.
		require.Equal(t, riversharedmaintenance.BatchSizeDefault, rescuer.batchSize())

		for range rescuer.reducedBatchSizeBreaker.Limit() - 1 {
			_, err := rescuer.runOnce(ctx)
			require.Error(t, err)

			// Circuit not broken yet so we stay at default batch size.
			require.Equal(t, riversharedmaintenance.BatchSizeDefault, rescuer.batchSize())
		}

		_, err := rescuer.runOnce(ctx)
		require.Error(t, err)

		// Circuit now broken. Reduced batch size.
		require.Equal(t, riversharedmaintenance.BatchSizeReduced, rescuer.batchSize())
	})

	t.Run("ReducedBatchSizeBreakerResetsOnSuccess", func(t *testing.T) { //nolint:dupl
		t.Parallel()

		rescuer, _ := setup(t)

		{
			ctx, cancel := context.WithTimeout(ctx, 1*time.Nanosecond)
			defer cancel()

			// Starts at default batch size.
			require.Equal(t, riversharedmaintenance.BatchSizeDefault, rescuer.batchSize())

			for range rescuer.reducedBatchSizeBreaker.Limit() - 1 {
				_, err := rescuer.runOnce(ctx)
				require.Error(t, err)

				// Circuit not broken yet so we stay at default batch size.
				require.Equal(t, riversharedmaintenance.BatchSizeDefault, rescuer.batchSize())
			}
		}

		// Context has not been cancelled for this call so it succeeds.
		_, err := rescuer.runOnce(ctx)
		require.NoError(t, err)

		require.Equal(t, riversharedmaintenance.BatchSizeDefault, rescuer.batchSize())

		// Because of the success above, the circuit breaker resets. N - 1
		// failures are allowed again before it breaks.
		{
			ctx, cancel := context.WithTimeout(ctx, 1*time.Nanosecond)
			defer cancel()

			// Starts at default batch size.
			require.Equal(t, riversharedmaintenance.BatchSizeDefault, rescuer.batchSize())

			for range rescuer.reducedBatchSizeBreaker.Limit() - 1 {
				_, err := rescuer.runOnce(ctx)
				require.Error(t, err)

				// Circuit not broken yet so we stay at default batch size.
				require.Equal(t, riversharedmaintenance.BatchSizeDefault, rescuer.batchSize())
			}
		}
	})
}
