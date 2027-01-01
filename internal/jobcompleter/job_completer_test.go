package jobcompleter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/puddle/v2"
	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/internal/jobstats"
	"github.com/riverqueue/river/internal/rivercommon"
	"github.com/riverqueue/river/internal/riverinternaltest"
	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivershared/riverpilot"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivershared/startstop"
	"github.com/riverqueue/river/rivershared/testfactory"
	"github.com/riverqueue/river/rivershared/util/sliceutil"
	"github.com/riverqueue/river/rivertype"
)

type partialExecutorMock struct {
	riverdriver.Executor

	JobSetStateIfRunningManyCalled bool
	JobSetStateIfRunningManyFunc   func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error)
	mu                             sync.Mutex
}

// NewPartialExecutorMock returns a new mock with all mock functions set to call
// down into the given real executor.
func NewPartialExecutorMock(exec riverdriver.Executor) *partialExecutorMock {
	return &partialExecutorMock{
		Executor:                     exec,
		JobSetStateIfRunningManyFunc: exec.JobSetStateIfRunningMany,
	}
}

func (m *partialExecutorMock) Begin(ctx context.Context) (riverdriver.ExecutorTx, error) {
	tx, err := m.Executor.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &partialExecutorTxMock{ExecutorTx: tx, partial: m}, nil
}

func (m *partialExecutorMock) JobSetStateIfRunningMany(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
	m.setCalled(func() { m.JobSetStateIfRunningManyCalled = true })
	return m.JobSetStateIfRunningManyFunc(ctx, params)
}

func (m *partialExecutorMock) setCalled(setCalledFunc func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	setCalledFunc()
}

type partialExecutorTxMock struct {
	riverdriver.ExecutorTx

	partial *partialExecutorMock
}

func (m *partialExecutorTxMock) JobSetStateIfRunningMany(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
	return m.partial.JobSetStateIfRunningMany(ctx, params)
}

func TestCompleterJobUpdatedFromStateAndReason(t *testing.T) {
	t.Parallel()

	tests := []struct {
		expectedOK      bool
		expectedReason  riverdriver.JobSetStateReason
		name            string
		requestedReason riverdriver.JobSetStateReason
		state           rivertype.JobState
	}{
		{expectedOK: true, expectedReason: riverdriver.JobSetStateReasonFailed, name: "AvailableFailed", requestedReason: riverdriver.JobSetStateReasonFailed, state: rivertype.JobStateAvailable},
		{expectedOK: true, expectedReason: riverdriver.JobSetStateReasonInterrupted, name: "AvailableInterrupted", requestedReason: riverdriver.JobSetStateReasonInterrupted, state: rivertype.JobStateAvailable},
		{expectedOK: true, expectedReason: riverdriver.JobSetStateReasonFailed, name: "AvailableRequestedCompleted", requestedReason: riverdriver.JobSetStateReasonCompleted, state: rivertype.JobStateAvailable},
		{expectedOK: true, expectedReason: riverdriver.JobSetStateReasonSnoozed, name: "AvailableSnoozed", requestedReason: riverdriver.JobSetStateReasonSnoozed, state: rivertype.JobStateAvailable},
		{expectedOK: true, expectedReason: riverdriver.JobSetStateReasonCancelled, name: "Cancelled", requestedReason: riverdriver.JobSetStateReasonFailed, state: rivertype.JobStateCancelled},
		{expectedOK: true, expectedReason: riverdriver.JobSetStateReasonCompleted, name: "Completed", requestedReason: riverdriver.JobSetStateReasonFailed, state: rivertype.JobStateCompleted},
		{expectedOK: true, expectedReason: riverdriver.JobSetStateReasonFailed, name: "Discarded", requestedReason: riverdriver.JobSetStateReasonCompleted, state: rivertype.JobStateDiscarded},
		{expectedOK: false, name: "Pending", requestedReason: riverdriver.JobSetStateReasonCompleted, state: rivertype.JobStatePending},
		{expectedOK: true, expectedReason: riverdriver.JobSetStateReasonFailed, name: "Retryable", requestedReason: riverdriver.JobSetStateReasonCompleted, state: rivertype.JobStateRetryable},
		{expectedOK: false, name: "Running", requestedReason: riverdriver.JobSetStateReasonCompleted, state: rivertype.JobStateRunning},
		{expectedOK: true, expectedReason: riverdriver.JobSetStateReasonSnoozed, name: "Scheduled", requestedReason: riverdriver.JobSetStateReasonFailed, state: rivertype.JobStateScheduled},
		{expectedOK: false, name: "UnknownState", requestedReason: riverdriver.JobSetStateReasonCompleted, state: rivertype.JobState("unknown_state")},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			job := &rivertype.JobRow{State: test.state}
			stats := &jobstats.JobStatistics{}

			update, ok := completerJobUpdatedFromStateAndReason(job, stats, test.requestedReason)
			require.Equal(t, test.expectedOK, ok)
			if !test.expectedOK {
				require.Equal(t, CompleterJobUpdated{}, update)
				return
			}
			require.Same(t, job, update.Job)
			require.Same(t, stats, update.JobStats)
			require.Equal(t, test.expectedReason, update.Reason)
		})
	}
}

func TestInlineJobCompleter_Complete(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	var (
		tx       = riverdbtest.TestTxPgx(ctx, t)
		driver   = riverpgxv5.New(nil)
		exec     = driver.UnwrapExecutor(tx)
		execMock = NewPartialExecutorMock(exec)
	)

	var attempt int
	expectedErr := errors.New("an error from the completer")

	execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
		require.Len(t, params.ID, 1)
		require.Equal(t, int64(1), params.ID[0])
		attempt++
		return nil, expectedErr
	}

	subscribeCh := make(chan []CompleterJobUpdated, 10)
	t.Cleanup(riverinternaltest.DiscardContinuously(subscribeCh))

	completer := NewInlineCompleter(riversharedtest.BaseServiceArchetype(t), "", execMock, &riverpilot.StandardPilot{}, subscribeCh)
	t.Cleanup(completer.Stop)
	completer.disableSleep = true

	err := completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(1, time.Now(), nil))
	if !errors.Is(err, expectedErr) {
		t.Errorf("expected %v, got %v", expectedErr, err)
	}

	require.True(t, execMock.JobSetStateIfRunningManyCalled)
	require.Equal(t, numRetries, attempt)
}

func TestInlineJobCompleter_CompleteDeletedJob(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	// The driver intentionally returns 0 rows when a job is deleted while the
	// completer is finalizing it (UnknownJobIgnored contract). Verify that the
	// InlineCompleter does not panic in that case.
	execMock := &partialExecutorMock{}
	execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
		return []*rivertype.JobRow{}, nil
	}

	subscribeCh := make(chan []CompleterJobUpdated, 10)
	t.Cleanup(riverinternaltest.DiscardContinuously(subscribeCh))

	completer := NewInlineCompleter(riversharedtest.BaseServiceArchetype(t), "", execMock, &riverpilot.StandardPilot{}, subscribeCh)
	t.Cleanup(completer.Stop)

	require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(1, time.Now(), nil)))
}

func TestInlineJobCompleter_Subscribe(t *testing.T) {
	t.Parallel()

	testCompleterSubscribe(t, func(schema string, exec riverdriver.Executor, subscribeChan SubscribeChan) JobCompleter {
		return NewInlineCompleter(riversharedtest.BaseServiceArchetype(t), "", exec, &riverpilot.StandardPilot{}, subscribeChan)
	})
}

func TestInlineJobCompleter_Wait(t *testing.T) {
	t.Parallel()

	testCompleterWait(t, func(t *testing.T, exec riverdriver.Executor, subscribeChan SubscribeChan) JobCompleter {
		t.Helper()

		return NewInlineCompleter(riversharedtest.BaseServiceArchetype(t), "", exec, &riverpilot.StandardPilot{}, subscribeChan)
	})
}

func TestAsyncJobCompleter_Complete(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		type jobInput struct {
			// TODO: Try to get rid of containing the context in struct. It'd be
			// better to pass it forward instead.
			ctx   context.Context //nolint:containedctx
			jobID int64
		}
		inputCh := make(chan jobInput)
		resultCh := make(chan error)

		expectedErr := errors.New("an error from the completer")

		go func() {
			riversharedtest.WaitOrTimeout(t, inputCh)
			resultCh <- expectedErr
		}()

		execMock := &partialExecutorMock{}

		execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
			require.Len(t, params.ID, 1)
			inputCh <- jobInput{ctx: ctx, jobID: params.ID[0]}
			err := <-resultCh
			if err != nil {
				return nil, err
			}
			return []*rivertype.JobRow{{ID: params.ID[0], State: params.State[0]}}, nil
		}
		subscribeChan := make(chan []CompleterJobUpdated, 10)
		completer := newAsyncCompleterWithConcurrency(riversharedtest.BaseServiceArchetype(t), "", execMock, &riverpilot.StandardPilot{}, 2, subscribeChan)
		completer.disableSleep = true
		require.NoError(t, completer.Start(ctx))
		t.Cleanup(completer.Stop)

		// launch 4 completions, only 2 can be inline due to the concurrency limit:
		for i := range int64(2) {
			if err := completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(i, time.Now(), nil)); err != nil {
				t.Errorf("expected nil err, got %v", err)
			}
		}
		bgCompletionsStarted := make(chan struct{})
		go func() {
			for i := int64(2); i < 4; i++ {
				if err := completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(i, time.Now(), nil)); err != nil {
					t.Errorf("expected nil err, got %v", err)
				}
			}
			close(bgCompletionsStarted)
		}()

		expectCompletionInFlight := func() {
			select {
			case input := <-inputCh:
				t.Logf("completion for %d in-flight", input.jobID)
			case <-time.After(time.Second):
				t.Fatalf("expected a completion to be in-flight")
			}
		}
		expectNoCompletionInFlight := func() {
			synctest.Wait()
			select {
			case input := <-inputCh:
				t.Fatalf("unexpected completion for %d in-flight", input.jobID)
			default:
			}
		}

		// two completions should be in-flight:
		expectCompletionInFlight()
		expectCompletionInFlight()

		// A 3rd one shouldn't be in-flight due to the concurrency limit:
		expectNoCompletionInFlight()

		// Finish the first two completions:
		resultCh <- nil
		resultCh <- nil

		// The final two completions should now be in-flight:
		<-bgCompletionsStarted
		expectCompletionInFlight()
		expectCompletionInFlight()

		// A 5th one shouldn't be in-flight because we only started 4:
		expectNoCompletionInFlight()

		// Finish the final two completions:
		resultCh <- nil
		resultCh <- nil
	})
}

func TestAsyncJobCompleter_CompleteDeletedJob(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	// The driver intentionally returns 0 rows when a job is deleted while the
	// completer is finalizing it (UnknownJobIgnored contract). Verify that the
	// AsyncCompleter does not panic in that case.
	execMock := &partialExecutorMock{}
	execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
		return []*rivertype.JobRow{}, nil
	}

	subscribeCh := make(chan []CompleterJobUpdated, 10)
	t.Cleanup(riverinternaltest.DiscardContinuously(subscribeCh))

	completer := newAsyncCompleterWithConcurrency(riversharedtest.BaseServiceArchetype(t), "", execMock, &riverpilot.StandardPilot{}, 2, subscribeCh)
	require.NoError(t, completer.Start(ctx))
	t.Cleanup(completer.Stop)

	require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(1, time.Now(), nil)))
}

func TestAsyncJobCompleter_Subscribe(t *testing.T) {
	t.Parallel()

	testCompleterSubscribe(t, func(schema string, exec riverdriver.Executor, subscribeChan SubscribeChan) JobCompleter {
		return newAsyncCompleterWithConcurrency(riversharedtest.BaseServiceArchetype(t), schema, exec, &riverpilot.StandardPilot{}, 4, subscribeChan)
	})
}

func TestAsyncJobCompleter_Wait(t *testing.T) {
	t.Parallel()

	testCompleterWait(t, func(t *testing.T, exec riverdriver.Executor, subscribeChan SubscribeChan) JobCompleter {
		t.Helper()

		return newAsyncCompleterWithConcurrency(riversharedtest.BaseServiceArchetype(t), "", exec, &riverpilot.StandardPilot{}, 4, subscribeChan)
	})
}

func testCompleterSubscribe(t *testing.T, constructor func(schema string, exec riverdriver.Executor, subscribeCh SubscribeChan) JobCompleter) {
	t.Helper()

	ctx := context.Background()

	var (
		dbPool   = riversharedtest.DBPool(ctx, t)
		driver   = riverpgxv5.New(dbPool)
		schema   = riverdbtest.TestSchema(ctx, t, driver, nil)
		execMock = NewPartialExecutorMock(driver.GetExecutor())
	)
	execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
		return []*rivertype.JobRow{{ID: params.ID[0], State: rivertype.JobStateCompleted}}, nil
	}

	subscribeChan := make(chan []CompleterJobUpdated, 10)
	completer := constructor(schema, execMock, subscribeChan)
	require.NoError(t, completer.Start(ctx))

	// Flatten the slice results from subscribeChan into jobUpdateChan:
	jobUpdateChan := make(chan CompleterJobUpdated, 10)
	go func() {
		defer close(jobUpdateChan)
		for update := range subscribeChan {
			for _, u := range update {
				jobUpdateChan <- u
			}
		}
	}()

	for i := range 4 {
		require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(int64(i), time.Now(), nil)))
	}

	completer.Stop() // closes subscribeChan

	updates := riversharedtest.WaitOrTimeoutN(t, jobUpdateChan, 4)
	for _, update := range updates {
		require.Equal(t, rivertype.JobStateCompleted, update.Job.State)
		require.Equal(t, riverdriver.JobSetStateReasonCompleted, update.Reason)
	}
	go completer.Stop()
	// drain all remaining jobs
	for range jobUpdateChan {
	}
}

func testCompleterWait(t *testing.T, constructor func(t *testing.T, exec riverdriver.Executor, subscribeChan SubscribeChan) JobCompleter) {
	t.Helper()

	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		execMock := &partialExecutorMock{}

		resultCh := make(chan struct{})
		completeStartedCh := make(chan struct{})
		execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
			completeStartedCh <- struct{}{}
			<-resultCh
			results := make([]*rivertype.JobRow, len(params.ID))
			for i := range params.ID {
				results[i] = &rivertype.JobRow{ID: params.ID[i], State: rivertype.JobStateCompleted}
			}
			return results, nil
		}
		subscribeCh := make(chan []CompleterJobUpdated, 100)

		completer := constructor(t, execMock, subscribeCh)
		require.NoError(t, completer.Start(ctx))

		// launch 4 completions:
		for i := range 4 {
			go func() {
				require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(int64(i), time.Now(), nil)))
			}()
			<-completeStartedCh // wait for func to actually start
		}

		// Give one completion a signal to finish, there should be 3 remaining in-flight:
		resultCh <- struct{}{}

		waitDone := make(chan struct{})
		go func() {
			completer.Stop()
			close(waitDone)
		}()

		synctest.Wait()
		select {
		case <-waitDone:
			t.Fatalf("expected Wait to block until all jobs are complete, but it returned when there should be three remaining")
		default:
		}

		// Get us down to one in-flight completion:
		resultCh <- struct{}{}
		resultCh <- struct{}{}

		synctest.Wait()
		select {
		case <-waitDone:
			t.Fatalf("expected Wait to block until all jobs are complete, but it returned when there should be one remaining")
		default:
		}

		// Finish the last one:
		resultCh <- struct{}{}

		synctest.Wait()
		select {
		case <-waitDone:
		default:
			t.Errorf("expected Wait to return after all jobs are complete")
		}
	})
}

func TestAsyncCompleter(t *testing.T) {
	t.Parallel()

	testCompleter(t, func(t *testing.T, schema string, exec riverdriver.Executor, pilot riverpilot.Pilot, subscribeChan chan<- []CompleterJobUpdated) *AsyncCompleter {
		t.Helper()
		return NewAsyncCompleter(riversharedtest.BaseServiceArchetype(t), schema, exec, pilot, subscribeChan)
	},
		func(completer *AsyncCompleter) { completer.disableSleep = true },
		100,
		func(completer *AsyncCompleter, exec riverdriver.Executor) { completer.exec = exec },
	)
}

func TestBatchCompleter(t *testing.T) {
	t.Parallel()

	testCompleter(t, func(t *testing.T, schema string, exec riverdriver.Executor, pilot riverpilot.Pilot, subscribeChan chan<- []CompleterJobUpdated) *BatchCompleter {
		t.Helper()
		return NewBatchCompleter(riversharedtest.BaseServiceArchetype(t), schema, exec, pilot, subscribeChan)
	},
		func(completer *BatchCompleter) { completer.disableSleep = true },
		4_400,
		func(completer *BatchCompleter, exec riverdriver.Executor) { completer.exec = exec },
	)

	ctx := context.Background()

	type testBundle struct {
		exec        riverdriver.Executor
		schema      string
		subscribeCh <-chan []CompleterJobUpdated
	}

	setup := func(t *testing.T) (*BatchCompleter, *testBundle) {
		t.Helper()

		var (
			dbPool      = riversharedtest.DBPool(ctx, t)
			driver      = riverpgxv5.New(dbPool)
			schema      = riverdbtest.TestSchema(ctx, t, driver, nil)
			exec        = driver.GetExecutor()
			pilot       = &riverpilot.StandardPilot{}
			subscribeCh = make(chan []CompleterJobUpdated, 10)
			completer   = NewBatchCompleter(riversharedtest.BaseServiceArchetype(t), schema, exec, pilot, subscribeCh)
		)

		return completer, &testBundle{
			exec:        exec,
			schema:      schema,
			subscribeCh: subscribeCh,
		}
	}

	startCompleter := func(ctx context.Context, t *testing.T, completer *BatchCompleter) {
		t.Helper()

		require.NoError(t, completer.Start(ctx))
		t.Cleanup(completer.Stop)

		riversharedtest.WaitOrTimeout(t, completer.Started())
	}

	t.Run("CompletionsCompletedInSubBatches", func(t *testing.T) {
		t.Parallel()

		completer, bundle := setup(t)
		completer.completionMaxSize = 10 // set to something artificially low
		startCompleter(ctx, t, completer)

		jobUpdateChan := make(chan CompleterJobUpdated, 100)
		go func() {
			defer close(jobUpdateChan)
			for update := range bundle.subscribeCh {
				for _, u := range update {
					jobUpdateChan <- u
				}
			}
		}()

		stopInsertion := doContinuousInsertion(ctx, t, completer, bundle.exec, bundle.schema)

		// Wait for some jobs to come through, giving lots of opportunity for
		// the completer to have pooled some completions and being forced to
		// work them in sub-batches with our diminished sub-batch size.
		riversharedtest.WaitOrTimeoutN(t, jobUpdateChan, 100)

		stopInsertion()
		go completer.Stop()
		// drain all remaining jobs
		for range jobUpdateChan {
		}
	})

	t.Run("BacklogWaitAndContinue", func(t *testing.T) {
		t.Parallel()

		completer, bundle := setup(t)
		completer.backlogWaitThreshold = 10 // set to something artificially low
		completer.completionMaxSize = 10
		startCompleter(ctx, t, completer)

		jobUpdateChan := make(chan CompleterJobUpdated, 100)
		go func() {
			defer close(jobUpdateChan)
			for update := range bundle.subscribeCh {
				for _, u := range update {
					jobUpdateChan <- u
				}
			}
		}()

		stopInsertion := doContinuousInsertion(ctx, t, completer, bundle.exec, bundle.schema)

		// Wait for some jobs to come through. Waiting for these jobs to come
		// through will provide plenty of opportunity for the completer to back
		// up with our small configured backlog.
		riversharedtest.WaitOrTimeoutN(t, jobUpdateChan, 100)

		stopInsertion()
		go completer.Stop()
		// drain all remaining jobs
		for range jobUpdateChan {
		}
	})
}

func TestBatchCompleter_BackpressureBeforeMaxBacklog(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	execMock := &partialExecutorMock{}
	execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
		rows := make([]*rivertype.JobRow, len(params.ID))
		for i := range params.ID {
			rows[i] = &rivertype.JobRow{
				ID:    params.ID[i],
				State: params.State[i],
			}
		}
		return rows, nil
	}

	subscribeCh := make(chan []CompleterJobUpdated, 10) // one per sub-batch
	completer := NewBatchCompleter(riversharedtest.BaseServiceArchetype(t), "", execMock, &riverpilot.StandardPilot{}, subscribeCh)
	completer.backlogWaitThreshold = 2
	completer.completionMaxSize = 2
	completer.disableSleep = true
	completer.maxBacklog = 100

	require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(1, time.Now(), nil)))
	require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(2, time.Now(), nil)))
	require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(3, time.Now(), nil)))

	errCh := make(chan error, 1)
	go func() {
		errCh <- completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(4, time.Now(), nil))
	}()

	require.Eventually(t, func() bool {
		completer.setStateParamsMu.RLock()
		defer completer.setStateParamsMu.RUnlock()
		return completer.waitOnBacklogWaiting
	}, riversharedtest.WaitTimeout(), 10*time.Millisecond)

	select {
	case err := <-errCh:
		require.NoError(t, err)
		require.FailNow(t, "expected completion to wait for backlog pressure to clear")
	default:
	}

	require.NoError(t, completer.handleBatch(ctx))
	require.NoError(t, riversharedtest.WaitOrTimeout(t, errCh))
}

func TestBatchCompleter_BackpressureReleasedAfterNonRetryableCompletionFailure(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	execMock := &partialExecutorMock{}
	execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
		return nil, context.Canceled
	}

	subscribeCh := make(chan []CompleterJobUpdated, 1)
	completer := NewBatchCompleter(riversharedtest.BaseServiceArchetype(t), "", execMock, &riverpilot.StandardPilot{}, subscribeCh)
	completer.backlogWaitThreshold = 2
	completer.disableSleep = true
	completer.maxBacklog = 100

	require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(1, time.Now(), nil)))
	require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(2, time.Now(), nil)))
	require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(3, time.Now(), nil)))

	require.Eventually(t, func() bool {
		completer.setStateParamsMu.RLock()
		defer completer.setStateParamsMu.RUnlock()
		return completer.waitOnBacklogWaiting
	}, riversharedtest.WaitTimeout(), 10*time.Millisecond)

	errCh := make(chan error, 1)
	go func() {
		errCh <- completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(4, time.Now(), nil))
	}()

	select {
	case err := <-errCh:
		require.NoError(t, err)
		require.FailNow(t, "expected completion to wait for backlog pressure to clear")
	default:
	}

	require.ErrorIs(t, completer.handleBatch(ctx), context.Canceled)
	require.NoError(t, riversharedtest.WaitOrTimeout(t, errCh))
}

func TestBatchCompleter_BackpressureRequeuesBatchAfterCompletionFailure(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	expectedErr := errors.New("error from batch completion")
	var numCalls int
	execMock := &partialExecutorMock{}
	execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
		numCalls++
		if numCalls <= numRetries {
			return nil, expectedErr
		}

		rows := make([]*rivertype.JobRow, len(params.ID))
		for i := range params.ID {
			rows[i] = &rivertype.JobRow{
				ID:    params.ID[i],
				State: params.State[i],
			}
		}
		return rows, nil
	}

	subscribeCh := make(chan []CompleterJobUpdated, 1)
	completer := NewBatchCompleter(riversharedtest.BaseServiceArchetype(t), "", execMock, &riverpilot.StandardPilot{}, subscribeCh)
	completer.backlogWaitThreshold = 2
	completer.completionMaxSize = 10
	completer.disableSleep = true
	completer.maxBacklog = 100

	require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(1, time.Now(), nil)))
	require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(2, time.Now(), nil)))
	require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(3, time.Now(), nil)))

	errCh := make(chan error, 1)
	go func() {
		errCh <- completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(4, time.Now(), nil))
	}()

	require.Eventually(t, func() bool {
		completer.setStateParamsMu.RLock()
		defer completer.setStateParamsMu.RUnlock()
		return completer.waitOnBacklogWaiting
	}, riversharedtest.WaitTimeout(), 10*time.Millisecond)

	require.ErrorIs(t, completer.handleBatch(ctx), expectedErr)

	completer.setStateParamsMu.RLock()
	require.Len(t, completer.setStateParams, 3)
	completer.setStateParamsMu.RUnlock()

	require.NoError(t, completer.handleBatch(ctx))
	require.NoError(t, riversharedtest.WaitOrTimeout(t, errCh))
}

func TestBatchCompleter_RejectedResults(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	const numJobs = 25

	type testBundle struct {
		attempts    map[int64]int // number of tries to store each result on its own
		errorsByID  map[int64]error
		storedIDs   []int64
		subscribeCh chan []CompleterJobUpdated
	}

	// Runs a test in a synctest bubble, in which time passes only while sleeping,
	// and with a completer that has one batch of results waiting to be stored.
	run := func(t *testing.T, completionMaxSize int, errorsByID map[int64]error, testFunc func(t *testing.T, completer *BatchCompleter, bundle *testBundle)) {
		t.Helper()

		synctest.Test(t, func(t *testing.T) {
			t.Helper()

			bundle := &testBundle{
				attempts:    make(map[int64]int),
				errorsByID:  errorsByID,
				subscribeCh: make(chan []CompleterJobUpdated, 100),
			}

			execMock := &partialExecutorMock{}
			execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
				if len(params.ID) == 1 {
					bundle.attempts[params.ID[0]]++
				}

				jobRows := make([]*rivertype.JobRow, len(params.ID))
				for i, id := range params.ID {
					if err := bundle.errorsByID[id]; err != nil {
						return nil, fmt.Errorf("error setting job state: %w", err)
					}
					jobRows[i] = &rivertype.JobRow{ID: id, State: params.State[i]}
				}
				bundle.storedIDs = append(bundle.storedIDs, params.ID...)
				return jobRows, nil
			}

			completer := NewBatchCompleter(riversharedtest.BaseServiceArchetype(t), "", execMock, &riverpilot.StandardPilot{}, bundle.subscribeCh)
			completer.completionMaxSize = completionMaxSize
			for id := int64(1); id <= numJobs; id++ {
				require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(id, time.Now(), nil)))
			}

			testFunc(t, completer, bundle)
		})
	}

	// Results other than the given ones must have been stored once and reported.
	requireOthersStored := func(t *testing.T, bundle *testBundle, exceptIDs ...int64) {
		t.Helper()

		var expectedIDs, eventIDs []int64
		for id := int64(1); id <= numJobs; id++ {
			if !slices.Contains(exceptIDs, id) {
				expectedIDs = append(expectedIDs, id)
			}
		}
		for len(bundle.subscribeCh) > 0 {
			for _, update := range <-bundle.subscribeCh {
				eventIDs = append(eventIDs, update.Job.ID)
			}
		}
		require.ElementsMatch(t, expectedIDs, bundle.storedIDs)
		require.ElementsMatch(t, expectedIDs, eventIDs)
	}

	var (
		rejectedErr    = &pgconn.PgError{Code: "22P05"} // null character
		timeoutErr     = &pgconn.PgError{Code: "57014"}
		unavailableErr = &pgconn.PgError{Code: "57P01"}
	)

	for _, completionMaxSize := range []int{5_000, 10} {
		t.Run(fmt.Sprintf("DroppedWithMaxSize%d", completionMaxSize), func(t *testing.T) {
			t.Parallel()

			run(t, completionMaxSize, map[int64]error{3: rejectedErr, 4: rejectedErr, numJobs: rejectedErr}, func(t *testing.T, completer *BatchCompleter, bundle *testBundle) {
				t.Helper()

				start := time.Now()
				require.NoError(t, completer.handleBatch(ctx))
				require.Zero(t, time.Since(start)) // doesn't pause between tries

				requireOthersStored(t, bundle, 3, 4, numJobs)
				for id := range bundle.errorsByID {
					require.Equal(t, numRetries, bundle.attempts[id])
				}
				require.Zero(t, completer.backlogSizeLocked())
			})
		})

		// Other results are stored while two jobs' rows are locked by someone else.
		// Those two are kept, and stored once the rows are released.
		t.Run(fmt.Sprintf("RequeuedAfterStatementTimeoutWithMaxSize%d", completionMaxSize), func(t *testing.T) {
			t.Parallel()

			run(t, completionMaxSize, map[int64]error{3: timeoutErr, numJobs: timeoutErr}, func(t *testing.T, completer *BatchCompleter, bundle *testBundle) {
				t.Helper()

				start := time.Now()
				require.ErrorIs(t, completer.handleBatch(ctx), timeoutErr)
				requireOthersStored(t, bundle, 3, numJobs)
				for id := range bundle.errorsByID {
					require.Equal(t, 1, bundle.attempts[id])
					require.Contains(t, completer.setStateParams, id)
				}
				require.Len(t, completer.setStateParams, 2)

				// Results that came in since then are stored with one statement,
				// before those that timed out are tried again.
				var calls [][]int64
				execMock := completer.exec.(*partialExecutorMock) //nolint:forcetypeassert
				setStateFunc := execMock.JobSetStateIfRunningManyFunc
				execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
					calls = append(calls, params.ID)
					return setStateFunc(ctx, params)
				}
				newIDs := []int64{101, 102, 103}
				for _, id := range newIDs {
					require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(id, time.Now(), nil)))
				}
				require.ErrorIs(t, completer.handleBatch(ctx), timeoutErr)
				require.Len(t, calls, 4) // new ones, both that timed out, and each half
				require.ElementsMatch(t, newIDs, calls[0])
				require.Len(t, <-bundle.subscribeCh, len(newIDs))
				require.Len(t, completer.setStateParams, 2)

				clear(bundle.errorsByID)
				require.NoError(t, completer.handleBatch(ctx))
				require.Len(t, bundle.storedIDs, numJobs+len(newIDs))
				require.Len(t, <-bundle.subscribeCh, 2)
				require.Empty(t, completer.setStateParams)

				require.Zero(t, time.Since(start)) // never pauses
			})
		})

		// The database becomes unavailable after some results were stored. Only
		// the rest are tried again.
		t.Run(fmt.Sprintf("OnlyUnstoredRequeuedWithMaxSize%d", completionMaxSize), func(t *testing.T) {
			t.Parallel()

			run(t, completionMaxSize, map[int64]error{3: rejectedErr}, func(t *testing.T, completer *BatchCompleter, bundle *testBundle) {
				t.Helper()

				execMock := completer.exec.(*partialExecutorMock) //nolint:forcetypeassert
				setStateFunc := execMock.JobSetStateIfRunningManyFunc
				execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
					if len(bundle.storedIDs) > 0 {
						return nil, unavailableErr
					}
					return setStateFunc(ctx, params)
				}

				require.ErrorIs(t, completer.handleBatch(ctx), unavailableErr)
				require.NotEmpty(t, bundle.storedIDs)
				for _, id := range bundle.storedIDs {
					require.NotContains(t, completer.setStateParams, id)
				}

				_, rejectedRequeued := completer.setStateParams[3] // otherwise already dropped
				numDropped := 1
				if rejectedRequeued {
					numDropped = 0
				}
				require.Len(t, completer.setStateParams, numJobs-len(bundle.storedIDs)-numDropped)

				numEvents := 0
				for len(bundle.subscribeCh) > 0 {
					numEvents += len(<-bundle.subscribeCh)
				}
				require.Len(t, bundle.storedIDs, numEvents)
			})
		})
	}

	t.Run("UnavailableDatabaseKeepsBatchTogether", func(t *testing.T) {
		t.Parallel()

		run(t, 5_000, map[int64]error{3: unavailableErr}, func(t *testing.T, completer *BatchCompleter, bundle *testBundle) {
			t.Helper()

			require.ErrorIs(t, completer.handleBatch(ctx), unavailableErr)
			require.Empty(t, bundle.attempts)
			require.Empty(t, bundle.storedIDs)
			require.Equal(t, numJobs, completer.backlogSizeLocked())
		})
	})
}

// More results than it takes to start another batch right away keep failing. The
// completer must still stop, after storing those that it can.
func TestBatchCompleter_StopsWhileResultsFail(t *testing.T) {
	t.Parallel()

	const (
		failDuration = time.Hour // ends so that the test can't hang
		numFailing   = 150
		numHealthy   = 50
	)

	test := func(t *testing.T, err error, affectsAll bool) (int, map[int64]int) {
		t.Helper()

		var (
			attempts   = make(map[int64]int) // while stopping, and on its own
			ctx        = context.Background()
			numStored  int
			start      = time.Now()
			stopping   atomic.Bool
			completeID = func(completer *BatchCompleter, id int64) {
				require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(id, time.Now(), nil)))
			}
		)

		execMock := &partialExecutorMock{}
		execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
			time.Sleep(time.Millisecond) // lets time pass even if the completer doesn't pause
			if stopping.Load() && len(params.ID) == 1 {
				attempts[params.ID[0]]++
			}
			if time.Since(start) < failDuration && (affectsAll || slices.ContainsFunc(params.ID, func(id int64) bool { return id <= numFailing })) {
				return nil, err
			}
			numStored += len(params.ID)
			return sliceutil.Map(params.ID, func(id int64) *rivertype.JobRow {
				return &rivertype.JobRow{ID: id, State: rivertype.JobStateCompleted}
			}), nil
		}

		completer := NewBatchCompleter(riversharedtest.BaseServiceArchetype(t), "", execMock, &riverpilot.StandardPilot{}, make(chan []CompleterJobUpdated, 1_000))
		for id := range int64(numFailing) {
			completeID(completer, id+1)
		}
		require.NoError(t, completer.Start(ctx))
		time.Sleep(time.Minute)
		synctest.Wait()

		for id := range int64(numHealthy) {
			completeID(completer, numFailing+id+1)
		}

		stopping.Store(true)
		startStop := time.Now()
		completer.Stop()
		require.Less(t, time.Since(startStop), 30*time.Second)
		return numStored, attempts
	}

	t.Run("StatementTimeouts", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			numStored, attempts := test(t, &pgconn.PgError{Code: "55P03"}, false)
			require.Equal(t, numHealthy, numStored)
			for id := range int64(numFailing) {
				// One more if a batch was being handled when the completer was stopped.
				require.Contains(t, []int{numRetries, numRetries + 1}, attempts[id+1])
			}
		})
	})

	t.Run("UnavailableDatabase", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			numStored, _ := test(t, &pgconn.PgError{Code: "57P01"}, true)
			require.Zero(t, numStored)
		})
	})
}

func TestIsResultRejectedError(t *testing.T) {
	t.Parallel()

	for _, err := range []error{
		nil,
		context.DeadlineExceeded,
		io.ErrUnexpectedEOF,
		&pgconn.PgError{},
		&pgconn.PgError{Code: "08006"},
		&pgconn.PgError{Code: "21000"}, // cardinality violation
		&pgconn.PgError{Code: "25006"}, // read-only transaction
		&pgconn.PgError{Code: "26000"}, // unknown prepared statement
		&pgconn.PgError{Code: "3F000"}, // unknown schema
		&pgconn.PgError{Code: "40P01"}, // deadlock
		&pgconn.PgError{Code: "42P01"}, // unknown table
		&pgconn.PgError{Code: "53300"}, // too many connections
		&pgconn.PgError{Code: "55P03"}, // lock timeout
		&pgconn.PgError{Code: "57014"}, // statement timeout
		&pgconn.PgError{Code: "57P01"}, // shutting down
		&pgconn.PgError{Code: "XX000"}, // internal error
		sqliteNoTableError{},
		sqliteStubError(5),         // SQLITE_BUSY
		sqliteStubError(6),         // SQLITE_LOCKED
		sqliteStubError(8),         // SQLITE_READONLY
		sqliteStubError(10 | 1<<8), // SQLITE_IOERR_READ
		sqliteStubError(13),        // SQLITE_FULL
		sqliteStubError(14),        // SQLITE_CANTOPEN
	} {
		require.False(t, isResultRejectedError(err), "%v", err)
	}

	for _, err := range []error{
		&pgconn.PgError{Code: "22P05"}, // null character
		&pgconn.PgError{Code: "23514"}, // check violation
		&pgconn.PgError{Code: "44000"}, // check option violation
		&pgconn.PgError{Code: "54001"}, // too deep JSON
		&pgconn.PgError{Code: "P0001"}, // raised by a trigger
		sqliteStubError(1),             // SQLITE_ERROR, including malformed JSON
		sqliteStubError(19 | 1<<8),     // SQLITE_CONSTRAINT_CHECK
	} {
		require.True(t, isResultRejectedError(fmt.Errorf("wrapped: %w", err)), "%v", err)
	}
}

// sqliteStubError is an error with a SQLite result code, like modernc's.
type sqliteStubError int

func (e sqliteStubError) Code() int     { return int(e) }
func (e sqliteStubError) Error() string { return fmt.Sprintf("SQLite error %d", int(e)) }

// sqliteNoTableError has the same code as an error about a statement's values.
type sqliteNoTableError struct{}

func (sqliteNoTableError) Code() int     { return 1 }
func (sqliteNoTableError) Error() string { return "SQL logic error: no such table: river_job (1)" }

func TestBatchCompleter_NonRetryableCompletionFailureDoesNotRequeueBatch(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	for _, tt := range []struct {
		err  error
		name string
	}{
		{err: context.Canceled, name: "ContextCanceled"},
		{err: riverdriver.ErrClosedPool, name: "ErrClosedPool"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var numCalls int
			execMock := &partialExecutorMock{}
			execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
				numCalls++
				return nil, tt.err
			}

			subscribeCh := make(chan []CompleterJobUpdated, 1)
			completer := NewBatchCompleter(riversharedtest.BaseServiceArchetype(t), "", execMock, &riverpilot.StandardPilot{}, subscribeCh)
			completer.disableSleep = true

			require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(1, time.Now(), nil)))
			require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(2, time.Now(), nil)))
			require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(3, time.Now(), nil)))

			require.ErrorIs(t, completer.handleBatch(ctx), tt.err)
			require.Equal(t, 1, numCalls)

			completer.setStateParamsMu.RLock()
			require.Empty(t, completer.setStateParams)
			completer.setStateParamsMu.RUnlock()
		})
	}
}

func TestBatchCompleter_JobStatsSnapshotsPerUpdate(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	type testBundle struct {
		completer   *BatchCompleter
		sharedStats *jobstats.JobStatistics
		subscribeCh chan []CompleterJobUpdated
	}

	setup := func(t *testing.T) *testBundle {
		t.Helper()

		execMock := &partialExecutorMock{}
		execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
			rows := make([]*rivertype.JobRow, len(params.ID))
			for i := range params.ID {
				rows[i] = &rivertype.JobRow{
					ID:    params.ID[i],
					State: params.State[i],
				}
			}
			return rows, nil
		}

		subscribeCh := make(chan []CompleterJobUpdated, 2)
		completer := NewBatchCompleter(riversharedtest.BaseServiceArchetype(t), "", execMock, &riverpilot.StandardPilot{}, subscribeCh)
		completer.disableSleep = true

		return &testBundle{
			completer: completer,
			sharedStats: &jobstats.JobStatistics{
				QueueWaitDuration: 11 * time.Millisecond,
				RunDuration:       13 * time.Millisecond,
			},
			subscribeCh: subscribeCh,
		}
	}

	bundle := setup(t)

	require.NoError(t, bundle.completer.JobSetStateIfRunning(ctx, bundle.sharedStats, riverdriver.JobSetStateCompleted(1, time.Now(), nil)))
	require.NoError(t, bundle.completer.handleBatch(ctx))

	firstUpdates := riversharedtest.WaitOrTimeout(t, bundle.subscribeCh)
	require.Len(t, firstUpdates, 1)

	require.NoError(t, bundle.completer.JobSetStateIfRunning(ctx, bundle.sharedStats, riverdriver.JobSetStateCompleted(2, time.Now(), nil)))
	require.NoError(t, bundle.completer.handleBatch(ctx))

	secondUpdates := riversharedtest.WaitOrTimeout(t, bundle.subscribeCh)
	require.Len(t, secondUpdates, 1)

	require.NotSame(t, bundle.sharedStats, firstUpdates[0].JobStats)
	require.NotSame(t, bundle.sharedStats, secondUpdates[0].JobStats)
	require.NotSame(t, firstUpdates[0].JobStats, secondUpdates[0].JobStats)
}

// Batches hold one result per job, so when two attempts of a job finish around
// the same time, their results go to the database one after the other. If one
// replaced the other, the current attempt's could be lost, and the job would be
// stuck running.
func TestBatchCompleter_TwoAttemptsOfSameJob(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	type testBundle struct {
		current     *riverdriver.JobSetStateIfRunningParams
		execMock    *partialExecutorMock
		outdated    *riverdriver.JobSetStateIfRunningParams
		subscribeCh <-chan []CompleterJobUpdated
	}

	setup := func(t *testing.T) (*BatchCompleter, *testBundle) {
		t.Helper()

		var (
			execMock    = &partialExecutorMock{}
			subscribeCh = make(chan []CompleterJobUpdated, 2)
			completer   = NewBatchCompleter(riversharedtest.BaseServiceArchetype(t), "", execMock, &riverpilot.StandardPilot{}, subscribeCh)
			now         = time.Now()
		)
		completer.disableSleep = true

		// The attempts have the same number, like after a snooze, and the clock
		// moved backwards between them, so nothing shows which one is current
		// except the job's row in the database.
		current := &rivertype.JobRow{ID: 1, Attempt: 1, AttemptedAt: &now, State: rivertype.JobStateRunning}
		outdated := &rivertype.JobRow{ID: 1, Attempt: 1, AttemptedAt: new(now.Add(time.Hour))}

		row := *current
		execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
			require.Equal(t, []int64{1}, params.ID)
			if params.ExpectedAttemptedAt[0].Equal(now) {
				row.State = params.State[0]
			}
			return []*rivertype.JobRow{new(row)}, nil
		}

		return completer, &testBundle{
			current:     riverdriver.JobSetStateCompleted(1, now, nil).ForAttemptOf(current),
			execMock:    execMock,
			outdated:    riverdriver.JobSetStateDiscarded(1, now, []byte("{}"), nil).ForAttemptOf(outdated),
			subscribeCh: subscribeCh,
		}
	}

	setState := func(t *testing.T, completer *BatchCompleter, params ...*riverdriver.JobSetStateIfRunningParams) {
		t.Helper()

		for _, params := range params {
			require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, params))
		}
	}

	requireCurrentCompleted := func(t *testing.T, bundle *testBundle) {
		t.Helper()

		updates := riversharedtest.WaitOrTimeout(t, bundle.subscribeCh)
		require.Len(t, updates, 1)
		require.Equal(t, riverdriver.JobSetStateReasonCompleted, updates[0].Reason)
		require.Empty(t, bundle.subscribeCh)
	}

	t.Run("BothStored", func(t *testing.T) {
		t.Parallel()

		for _, currentFirst := range []bool{true, false} {
			completer, bundle := setup(t)

			if currentFirst {
				setState(t, completer, bundle.current, bundle.outdated)
			} else {
				setState(t, completer, bundle.outdated, bundle.current)
			}
			require.Equal(t, 2, completer.backlogSizeLocked())

			require.NoError(t, completer.handleBatch(ctx))
			require.Equal(t, 1, completer.backlogSizeLocked())
			require.NoError(t, completer.handleBatch(ctx))
			require.Zero(t, completer.backlogSizeLocked())

			requireCurrentCompleted(t, bundle)
		}
	})

	t.Run("BothStoredAfterBatchFails", func(t *testing.T) {
		t.Parallel()

		completer, bundle := setup(t)

		var (
			expectedErr = errors.New("error from batch completion")
			numCalls    int
			succeed     = bundle.execMock.JobSetStateIfRunningManyFunc
		)
		bundle.execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
			numCalls++
			if numCalls == 1 {
				setState(t, completer, bundle.outdated)
			}
			if numCalls <= numRetries {
				return nil, expectedErr
			}
			return succeed(ctx, params)
		}

		setState(t, completer, bundle.current)
		require.ErrorIs(t, completer.handleBatch(ctx), expectedErr)
		require.Equal(t, 2, completer.backlogSizeLocked())

		require.NoError(t, completer.handleBatch(ctx))
		require.NoError(t, completer.handleBatch(ctx))
		requireCurrentCompleted(t, bundle)
	})

	// An outdated result that can never be stored, like one whose output isn't
	// valid in the database, doesn't hold up the current one.
	t.Run("CurrentStoredIfOutdatedAlwaysFails", func(t *testing.T) {
		t.Parallel()

		completer, bundle := setup(t)

		var (
			expectedErr = errors.New("error from batch completion")
			succeed     = bundle.execMock.JobSetStateIfRunningManyFunc
		)
		bundle.execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
			if params.State[0] == rivertype.JobStateDiscarded {
				return nil, expectedErr
			}
			return succeed(ctx, params)
		}

		setState(t, completer, bundle.outdated, bundle.current)
		require.ErrorIs(t, completer.handleBatch(ctx), expectedErr)
		require.NoError(t, completer.handleBatch(ctx))
		requireCurrentCompleted(t, bundle)
		require.ErrorIs(t, completer.handleBatch(ctx), expectedErr)
	})

	t.Run("BothStoredOnStop", func(t *testing.T) {
		t.Parallel()

		completer, bundle := setup(t)

		setState(t, completer, bundle.outdated, bundle.current)

		// Start with a cancelled context so that the only batches are those from
		// stopping.
		startCtx, cancel := context.WithCancel(ctx)
		cancel()
		require.NoError(t, completer.Start(startCtx))
		completer.Stop()

		updates := riversharedtest.WaitOrTimeout(t, bundle.subscribeCh)
		require.Len(t, updates, 1)
		require.Equal(t, riverdriver.JobSetStateReasonCompleted, updates[0].Reason)
	})

	t.Run("SameAttemptReplaced", func(t *testing.T) {
		t.Parallel()

		completer, bundle := setup(t)

		setState(t, completer, bundle.current, bundle.outdated, bundle.outdated, bundle.current)
		require.Equal(t, 2, completer.backlogSizeLocked())
	})
}

func TestInlineCompleter(t *testing.T) {
	t.Parallel()

	testCompleter(t, func(t *testing.T, schema string, exec riverdriver.Executor, pilot riverpilot.Pilot, subscribeChan chan<- []CompleterJobUpdated) *InlineCompleter {
		t.Helper()
		return NewInlineCompleter(riversharedtest.BaseServiceArchetype(t), schema, exec, pilot, subscribeChan)
	},
		func(completer *InlineCompleter) { completer.disableSleep = true },
		100,
		func(completer *InlineCompleter, exec riverdriver.Executor) { completer.exec = exec })
}

func testCompleter[TCompleter JobCompleter](
	t *testing.T,
	newCompleter func(t *testing.T, schema string, exec riverdriver.Executor, pilot riverpilot.Pilot, subscribeCh chan<- []CompleterJobUpdated) TCompleter,

	// These functions are here to help us inject test behavior that's not part
	// of the JobCompleter interface. We could alternatively define a second
	// interface like jobCompleterWithTestFacilities to expose the additional
	// functionality, although that's not particularly beautiful either.
	disableSleep func(completer TCompleter),

	// Number of jobs to insert for the CompleteManyJobs subtest. The
	// BatchCompleter should be tested against a very large number, but this
	// really just isn't necessary for simpler completers that might also take a
	// long time to complete a huge batch. At 4,400 jobs, we were seeing the
	// InlineCompleter take 10s in CI to run this one test.
	numManyJobs int,

	setExec func(completer TCompleter, exec riverdriver.Executor),
) {
	t.Helper()

	ctx := context.Background()

	type testBundle struct {
		exec        riverdriver.Executor
		schema      string
		subscribeCh <-chan []CompleterJobUpdated
	}

	setup := func(t *testing.T) (TCompleter, *testBundle) {
		t.Helper()

		var (
			dbPool      = riversharedtest.DBPool(ctx, t)
			driver      = riverpgxv5.New(dbPool)
			schema      = riverdbtest.TestSchema(ctx, t, driver, nil)
			exec        = driver.GetExecutor()
			pilot       = &riverpilot.StandardPilot{}
			subscribeCh = make(chan []CompleterJobUpdated, 10)
			completer   = newCompleter(t, schema, exec, pilot, subscribeCh)
		)

		require.NoError(t, completer.Start(ctx))
		t.Cleanup(completer.Stop)

		return completer, &testBundle{
			exec:        exec,
			schema:      schema,
			subscribeCh: subscribeCh,
		}
	}

	requireJob := func(t *testing.T, bundle *testBundle, jobID int64) *rivertype.JobRow {
		t.Helper()

		job, err := bundle.exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: jobID, Schema: bundle.schema})
		require.NoError(t, err)
		return job
	}

	requireState := func(t *testing.T, bundle *testBundle, jobID int64, state rivertype.JobState) *rivertype.JobRow {
		t.Helper()

		job := requireJob(t, bundle, jobID)
		require.Equal(t, state, job.State)
		return job
	}

	t.Run("CompletesJobs", func(t *testing.T) {
		t.Parallel()

		completer, bundle := setup(t)

		var (
			finalizedAt1 = time.Now().UTC().Add(-1 * time.Minute)
			finalizedAt2 = time.Now().UTC().Add(-2 * time.Minute)
			finalizedAt3 = time.Now().UTC().Add(-3 * time.Minute)

			job1 = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})
			job2 = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})
			job3 = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})
		)

		require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(job1.ID, finalizedAt1, nil)))
		require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(job2.ID, finalizedAt2, nil)))
		require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(job3.ID, finalizedAt3, nil)))

		completer.Stop()

		job1Updated := requireState(t, bundle, job1.ID, rivertype.JobStateCompleted)
		job2Updated := requireState(t, bundle, job2.ID, rivertype.JobStateCompleted)
		job3Updated := requireState(t, bundle, job3.ID, rivertype.JobStateCompleted)

		require.WithinDuration(t, finalizedAt1, *job1Updated.FinalizedAt, time.Microsecond)
		require.WithinDuration(t, finalizedAt2, *job2Updated.FinalizedAt, time.Microsecond)
		require.WithinDuration(t, finalizedAt3, *job3Updated.FinalizedAt, time.Microsecond)
	})

	// Some completers like BatchCompleter have special logic for when they're
	// handling enormous numbers of jobs, so make sure we're covered for cases
	// like that.
	t.Run("CompletesManyJobs", func(t *testing.T) {
		t.Parallel()

		completer, bundle := setup(t)

		const kind = "many_jobs_kind"

		var (
			insertParams = make([]*riverdriver.JobInsertFastParams, numManyJobs)
			stats        = make([]jobstats.JobStatistics, numManyJobs)
		)
		for i := range numManyJobs {
			insertParams[i] = &riverdriver.JobInsertFastParams{
				EncodedArgs: []byte(`{}`),
				Kind:        kind,
				MaxAttempts: rivercommon.MaxAttemptsDefault,
				Priority:    rivercommon.PriorityDefault,
				Queue:       rivercommon.QueueDefault,
				State:       rivertype.JobStateRunning,
			}
		}

		_, err := bundle.exec.JobInsertFastMany(ctx, &riverdriver.JobInsertFastManyParams{
			Jobs:   insertParams,
			Schema: bundle.schema,
		})
		require.NoError(t, err)

		jobs, err := bundle.exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
			Kind:   []string{kind},
			Schema: bundle.schema,
		})
		require.NoError(t, err)

		t.Cleanup(riverinternaltest.DiscardContinuously(bundle.subscribeCh))

		for i := range jobs {
			require.NoError(t, completer.JobSetStateIfRunning(ctx, &stats[i], riverdriver.JobSetStateCompleted(jobs[i].ID, time.Now(), nil)))
		}

		completer.Stop()

		updatedJobs, err := bundle.exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
			Kind:   []string{kind},
			Schema: bundle.schema,
		})
		require.NoError(t, err)
		for i := range updatedJobs {
			require.Equal(t, rivertype.JobStateCompleted, updatedJobs[i].State)
		}
	})

	t.Run("FastContinuousCompletion", func(t *testing.T) {
		t.Parallel()

		completer, bundle := setup(t)

		t.Cleanup(riverinternaltest.DiscardContinuously(bundle.subscribeCh))
		stopInsertion := doContinuousInsertion(ctx, t, completer, bundle.exec, bundle.schema)

		riversharedtest.WaitOrTimeout(t, bundle.subscribeCh)

		// Signal to stop insertion and wait for the goroutine to return.
		numInserted := stopInsertion()

		require.Positive(t, numInserted)

		numCompleted, err := bundle.exec.JobCountByState(ctx, &riverdriver.JobCountByStateParams{
			Schema: bundle.schema,
			State:  rivertype.JobStateCompleted,
		})
		require.NoError(t, err)
		t.Logf("Counted %d jobs as completed", numCompleted)
		require.Positive(t, numCompleted)
	})

	t.Run("SlowerContinuousCompletion", func(t *testing.T) {
		t.Parallel()

		completer, bundle := setup(t)

		// Number here is chosen to be a little higher than the batch
		// completer's tick interval so we can make sure that the right thing
		// happens even on an empty tick.
		stopInsertion := doContinuousInsertionInterval(ctx, t, completer, bundle.exec, bundle.schema, 30*time.Millisecond)

		riversharedtest.WaitOrTimeout(t, bundle.subscribeCh)

		// Signal to stop insertion and wait for the goroutine to return.
		numInserted := stopInsertion()

		require.Positive(t, numInserted)

		numCompleted, err := bundle.exec.JobCountByState(ctx, &riverdriver.JobCountByStateParams{
			Schema: bundle.schema,
			State:  rivertype.JobStateCompleted,
		})
		require.NoError(t, err)
		t.Logf("Counted %d jobs as completed", numCompleted)
		require.Positive(t, numCompleted)
	})

	t.Run("AllJobStates", func(t *testing.T) {
		t.Parallel()

		completer, bundle := setup(t)

		var (
			job1 = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})
			job2 = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})
			job3 = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})
			job4 = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})
			job5 = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})
			job6 = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})
			job7 = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})
			job8 = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})
		)

		require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCancelled(job1.ID, time.Now(), []byte("{}"), nil)))
		require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(job2.ID, time.Now(), nil)))
		require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateDiscarded(job3.ID, time.Now(), []byte("{}"), nil)))
		require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateErrorAvailable(job4.ID, time.Now(), []byte("{}"), nil)))
		require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateErrorRetryable(job5.ID, time.Now(), []byte("{}"), nil)))
		require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateInterrupted(job6.ID, time.Now(), job6.Attempt, nil)))
		require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateSnoozed(job7.ID, time.Now(), 10, nil)))
		require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateSnoozedAvailable(job8.ID, time.Now(), 10, nil)))

		completer.Stop()

		requireState(t, bundle, job1.ID, rivertype.JobStateCancelled)
		requireState(t, bundle, job2.ID, rivertype.JobStateCompleted)
		requireState(t, bundle, job3.ID, rivertype.JobStateDiscarded)
		requireState(t, bundle, job4.ID, rivertype.JobStateAvailable)
		requireState(t, bundle, job5.ID, rivertype.JobStateRetryable)
		requireState(t, bundle, job6.ID, rivertype.JobStateAvailable)
		requireState(t, bundle, job7.ID, rivertype.JobStateScheduled)
		requireState(t, bundle, job8.ID, rivertype.JobStateAvailable)
	})

	t.Run("Subscription", func(t *testing.T) {
		t.Parallel()

		completer, bundle := setup(t)

		var (
			job1 = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})
			job2 = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})
			job3 = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})
		)

		require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(job1.ID, time.Now(), nil)))
		require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateInterrupted(job2.ID, time.Now(), job2.Attempt, nil)))
		require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateSnoozedAvailable(job3.ID, time.Now(), job3.Attempt, nil)))

		completer.Stop()

		// Unfortunately we have to do this awkward loop to wait for all updates
		// because updates are sent through the channel as batches. The sync and
		// async completers send batches of one item each, while the batch
		// completer may group updates.
		var jobUpdates []CompleterJobUpdated
		for {
			jobUpdates = append(jobUpdates, riversharedtest.WaitOrTimeout(t, bundle.subscribeCh)...)
			if len(jobUpdates) >= 3 {
				break
			}
		}

		findUpdate := func(jobID int64) CompleterJobUpdated {
			for _, jobUpdate := range jobUpdates {
				if jobUpdate.Job.ID == jobID {
					return jobUpdate
				}
			}
			require.FailNow(t, "Job not found")
			return CompleterJobUpdated{}
		}

		job1Update := findUpdate(job1.ID)
		require.Equal(t, rivertype.JobStateCompleted, job1Update.Job.State)
		require.Equal(t, riverdriver.JobSetStateReasonCompleted, job1Update.Reason)
		job2Update := findUpdate(job2.ID)
		require.Equal(t, rivertype.JobStateAvailable, job2Update.Job.State)
		require.Equal(t, riverdriver.JobSetStateReasonInterrupted, job2Update.Reason)
		job3Update := findUpdate(job3.ID)
		require.Equal(t, rivertype.JobStateAvailable, job3Update.Job.State)
		require.Equal(t, riverdriver.JobSetStateReasonSnoozed, job3Update.Reason)
	})

	// JobSetStateIfRunningMany returns rows it didn't update in their current
	// state. A job moved to `pending` or still `running` must not produce a
	// completion event or crash the completer.
	t.Run("NonFinalizedJobsSkipped", func(t *testing.T) {
		t.Parallel()

		completer, bundle := setup(t)

		var (
			job1 = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})
			job2 = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStatePending)})
			job3 = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})
		)

		// Simulate the concurrent state change race for job3 by returning its
		// row as it was before the statement.
		execMock := NewPartialExecutorMock(bundle.exec)
		execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
			jobRows, err := bundle.exec.JobSetStateIfRunningMany(ctx, params)
			if err != nil {
				return nil, err
			}
			for i, jobRow := range jobRows {
				if jobRow.ID == job3.ID {
					jobRows[i] = job3
				}
			}
			return jobRows, nil
		}
		setExec(completer, execMock)

		require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(job1.ID, time.Now(), nil)))
		require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(job2.ID, time.Now(), nil)))
		require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(job3.ID, time.Now(), nil)))

		completer.Stop()

		// Stop closes the subscribe channel, so this collects every update.
		var jobUpdates []CompleterJobUpdated
		for updates := range bundle.subscribeCh {
			jobUpdates = append(jobUpdates, updates...)
		}
		require.Len(t, jobUpdates, 1)
		require.Equal(t, job1.ID, jobUpdates[0].Job.ID)
		require.Equal(t, riverdriver.JobSetStateReasonCompleted, jobUpdates[0].Reason)

		requireState(t, bundle, job1.ID, rivertype.JobStateCompleted)
		requireState(t, bundle, job2.ID, rivertype.JobStatePending)
	})

	t.Run("SupersededAttemptsSkipped", func(t *testing.T) {
		t.Parallel()

		completer, bundle := setup(t)

		var (
			job1 = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Attempt: new(1), Schema: bundle.schema, State: new(rivertype.JobStateRunning)})
			job2 = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Attempt: new(1), Schema: bundle.schema, State: new(rivertype.JobStateRunning)})
			job3 = testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Attempt: new(1), Schema: bundle.schema, State: new(rivertype.JobStateRunning)})
		)

		// Job 2 is on another attempt, and job 3's other attempt also finished.
		nextAttempt := func(job *rivertype.JobRow, state rivertype.JobState) *rivertype.JobRow {
			updatedJob, err := bundle.exec.JobUpdateFull(ctx, &riverdriver.JobUpdateFullParams{
				ID:                  job.ID,
				AttemptDoUpdate:     true,
				Attempt:             2,
				AttemptedAtDoUpdate: true,
				AttemptedAt:         new(time.Now().Add(time.Minute)),
				FinalizedAtDoUpdate: state == rivertype.JobStateCompleted,
				FinalizedAt:         new(time.Now()),
				Schema:              bundle.schema,
				StateDoUpdate:       true,
				State:               state,
			})
			require.NoError(t, err)
			return updatedJob
		}
		job2Later := nextAttempt(job2, rivertype.JobStateRunning)
		job3Later := nextAttempt(job3, rivertype.JobStateCompleted)

		for _, job := range []*rivertype.JobRow{job1, job2, job3} {
			require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(job.ID, time.Now(), []byte(`{"foo":"bar"}`)).ForAttemptOf(job)))
		}

		completer.Stop()

		// Stop closes the subscribe channel, so this collects every update.
		var jobUpdates []CompleterJobUpdated
		for updates := range bundle.subscribeCh {
			jobUpdates = append(jobUpdates, updates...)
		}
		require.Len(t, jobUpdates, 1)
		require.Equal(t, job1.ID, jobUpdates[0].Job.ID)

		requireState(t, bundle, job1.ID, rivertype.JobStateCompleted)
		require.Equal(t, job2Later, requireJob(t, bundle, job2.ID))
		require.Equal(t, job3Later, requireJob(t, bundle, job3.ID))
	})

	t.Run("MultipleCycles", func(t *testing.T) {
		t.Parallel()

		completer, bundle := setup(t)

		{
			job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})

			require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(job.ID, time.Now(), nil)))

			completer.Stop()

			requireState(t, bundle, job.ID, rivertype.JobStateCompleted)
		}

		// Completer closes the subscribe channel on stop, so we need to reset it between runs.
		completer.ResetSubscribeChan(make(SubscribeChan, 10))

		{
			require.NoError(t, completer.Start(ctx))

			job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})

			require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(job.ID, time.Now(), nil)))

			completer.Stop()

			requireState(t, bundle, job.ID, rivertype.JobStateCompleted)
		}
	})

	t.Run("CompletionFailure", func(t *testing.T) {
		t.Parallel()

		completer, bundle := setup(t)

		// The completers will do an exponential backoff sleep while retrying.
		// Make sure to disable it for this test case so the tests stay fast.
		disableSleep(completer)

		var numCalls int
		maybeError := func() error {
			numCalls++
			switch numCalls {
			case 1:
				fallthrough
			case 2:
				return fmt.Errorf("error from executor %d", numCalls)
			}
			return nil
		}

		execMock := NewPartialExecutorMock(bundle.exec)
		execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
			if err := maybeError(); err != nil {
				return nil, err
			}
			return bundle.exec.JobSetStateIfRunningMany(ctx, params)
		}
		setExec(completer, execMock)

		job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})

		require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(job.ID, time.Now(), nil)))

		completer.Stop()

		// Make sure our mocks were really called.
		require.True(t, execMock.JobSetStateIfRunningManyCalled)

		// Job still managed to complete despite the errors.
		requireState(t, bundle, job.ID, rivertype.JobStateCompleted)
	})

	t.Run("CompletionImmediateFailureOnContextCanceled", func(t *testing.T) { //nolint:dupl
		t.Parallel()

		completer, bundle := setup(t)

		// The completers will do an exponential backoff sleep while retrying.
		// Make sure to disable it for this test case so the tests stay fast.
		disableSleep(completer)

		execMock := NewPartialExecutorMock(bundle.exec)
		execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
			return nil, context.Canceled
		}
		setExec(completer, execMock)

		job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})

		err := completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(job.ID, time.Now(), nil))

		// The error returned will be nil for asynchronous completers, but
		// returned immediately for synchronous ones.
		require.True(t, err == nil || errors.Is(err, context.Canceled))

		completer.Stop()

		// Make sure our mocks were really called.
		require.True(t, execMock.JobSetStateIfRunningManyCalled)

		// Job is still running because the completer is forced to give up
		// immediately on certain types of errors like where a pool is closed.
		requireState(t, bundle, job.ID, rivertype.JobStateRunning)
	})

	t.Run("CompletionImmediateFailureOnErrClosedPool", func(t *testing.T) { //nolint:dupl
		t.Parallel()

		completer, bundle := setup(t)

		// The completers will do an exponential backoff sleep while retrying.
		// Make sure to disable it for this test case so the tests stay fast.
		disableSleep(completer)

		execMock := NewPartialExecutorMock(bundle.exec)
		execMock.JobSetStateIfRunningManyFunc = func(ctx context.Context, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
			return nil, puddle.ErrClosedPool
		}
		setExec(completer, execMock)

		job := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Schema: bundle.schema, State: new(rivertype.JobStateRunning)})

		err := completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(job.ID, time.Now(), nil))

		// The error returned will be nil for asynchronous completers, but
		// returned immediately for synchronous ones.
		require.True(t, err == nil || errors.Is(err, puddle.ErrClosedPool))

		completer.Stop()

		// Make sure our mocks were really called.
		require.True(t, execMock.JobSetStateIfRunningManyCalled)

		// Job is still running because the completer is forced to give up
		// immediately on certain types of errors like where a pool is closed.
		requireState(t, bundle, job.ID, rivertype.JobStateRunning)
	})

	// The batch completer supports an interface that lets caller wait for it to
	// start. Make sure this works as expected.
	t.Run("WithStartedWaitsForStarted", func(t *testing.T) {
		t.Parallel()

		completer, _ := setup(t)

		var completerInterface JobCompleter = completer
		if withWait, ok := completerInterface.(startstop.Service); ok {
			riversharedtest.WaitOrTimeout(t, withWait.Started())
		}
	})
}

func BenchmarkAsyncCompleter_Concurrency10(b *testing.B) {
	benchmarkCompleter(b, func(b *testing.B, schema string, exec riverdriver.Executor, pilot riverpilot.Pilot, subscribeChan chan<- []CompleterJobUpdated) JobCompleter {
		b.Helper()
		return newAsyncCompleterWithConcurrency(riversharedtest.BaseServiceArchetype(b), schema, exec, pilot, 10, subscribeChan)
	})
}

func BenchmarkAsyncCompleter_Concurrency100(b *testing.B) {
	benchmarkCompleter(b, func(b *testing.B, schema string, exec riverdriver.Executor, pilot riverpilot.Pilot, subscribeChan chan<- []CompleterJobUpdated) JobCompleter {
		b.Helper()
		return newAsyncCompleterWithConcurrency(riversharedtest.BaseServiceArchetype(b), schema, exec, pilot, 100, subscribeChan)
	})
}

func BenchmarkBatchCompleter(b *testing.B) {
	benchmarkCompleter(b, func(b *testing.B, schema string, exec riverdriver.Executor, pilot riverpilot.Pilot, subscribeChan chan<- []CompleterJobUpdated) JobCompleter {
		b.Helper()
		return NewBatchCompleter(riversharedtest.BaseServiceArchetype(b), schema, exec, pilot, subscribeChan)
	})
}

func BenchmarkInlineCompleter(b *testing.B) {
	benchmarkCompleter(b, func(b *testing.B, schema string, exec riverdriver.Executor, pilot riverpilot.Pilot, subscribeChan chan<- []CompleterJobUpdated) JobCompleter {
		b.Helper()
		return NewInlineCompleter(riversharedtest.BaseServiceArchetype(b), schema, exec, pilot, subscribeChan)
	})
}

func benchmarkCompleter(
	b *testing.B,
	newCompleter func(b *testing.B, schema string, exec riverdriver.Executor, pilot riverpilot.Pilot, subscribeChan chan<- []CompleterJobUpdated) JobCompleter,
) {
	b.Helper()

	ctx := context.Background()

	type testBundle struct {
		exec   riverdriver.Executor
		jobs   []*rivertype.JobRow
		pilot  riverpilot.Pilot
		schema string
		stats  []jobstats.JobStatistics
	}

	setup := func(b *testing.B) (JobCompleter, *testBundle) {
		b.Helper()

		var (
			dbPool      = riversharedtest.DBPool(ctx, b)
			driver      = riverpgxv5.New(dbPool)
			schema      = riverdbtest.TestSchema(ctx, b, driver, nil)
			exec        = driver.GetExecutor()
			pilot       = &riverpilot.StandardPilot{}
			subscribeCh = make(chan []CompleterJobUpdated, 100)
			completer   = newCompleter(b, schema, exec, pilot, subscribeCh)
		)

		b.Cleanup(riverinternaltest.DiscardContinuously(subscribeCh))

		require.NoError(b, completer.Start(ctx))
		b.Cleanup(completer.Stop)

		if withWait, ok := completer.(startstop.Service); ok {
			riversharedtest.WaitOrTimeout(b, withWait.Started())
		}

		insertParams := make([]*riverdriver.JobInsertFastParams, b.N)
		for i := range b.N {
			insertParams[i] = &riverdriver.JobInsertFastParams{
				EncodedArgs: []byte(`{}`),
				Kind:        "benchmark_kind",
				MaxAttempts: rivercommon.MaxAttemptsDefault,
				Priority:    rivercommon.PriorityDefault,
				Queue:       rivercommon.QueueDefault,
				State:       rivertype.JobStateRunning,
			}
		}

		_, err := exec.JobInsertFastMany(ctx, &riverdriver.JobInsertFastManyParams{
			Jobs:   insertParams,
			Schema: schema,
		})
		require.NoError(b, err)

		jobs, err := exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
			Kind:   []string{"benchmark_kind"},
			Schema: schema,
		})
		require.NoError(b, err)

		return completer, &testBundle{
			exec:   exec,
			jobs:   jobs,
			pilot:  pilot,
			schema: schema,
			stats:  make([]jobstats.JobStatistics, b.N),
		}
	}

	b.Run("Completion", func(b *testing.B) {
		completer, bundle := setup(b)

		b.ResetTimer()

		for i := range b.N {
			err := completer.JobSetStateIfRunning(ctx, &bundle.stats[i], riverdriver.JobSetStateCompleted(bundle.jobs[i].ID, time.Now(), nil))
			require.NoError(b, err)
		}

		completer.Stop()
	})

	b.Run("RotatingStates", func(b *testing.B) {
		completer, bundle := setup(b)

		b.ResetTimer()

		for i := range b.N {
			switch i % 7 {
			case 0:
				err := completer.JobSetStateIfRunning(ctx, &bundle.stats[i], riverdriver.JobSetStateCancelled(bundle.jobs[i].ID, time.Now(), []byte("{}"), nil))
				require.NoError(b, err)

			case 1:
				err := completer.JobSetStateIfRunning(ctx, &bundle.stats[i], riverdriver.JobSetStateCompleted(bundle.jobs[i].ID, time.Now(), nil))
				require.NoError(b, err)

			case 2:
				err := completer.JobSetStateIfRunning(ctx, &bundle.stats[i], riverdriver.JobSetStateDiscarded(bundle.jobs[i].ID, time.Now(), []byte("{}"), nil))
				require.NoError(b, err)

			case 3:
				err := completer.JobSetStateIfRunning(ctx, &bundle.stats[i], riverdriver.JobSetStateErrorAvailable(bundle.jobs[i].ID, time.Now(), []byte("{}"), nil))
				require.NoError(b, err)

			case 4:
				err := completer.JobSetStateIfRunning(ctx, &bundle.stats[i], riverdriver.JobSetStateErrorRetryable(bundle.jobs[i].ID, time.Now(), []byte("{}"), nil))
				require.NoError(b, err)

			case 5:
				err := completer.JobSetStateIfRunning(ctx, &bundle.stats[i], riverdriver.JobSetStateSnoozed(bundle.jobs[i].ID, time.Now(), 10, nil))
				require.NoError(b, err)

			case 6:
				err := completer.JobSetStateIfRunning(ctx, &bundle.stats[i], riverdriver.JobSetStateSnoozedAvailable(bundle.jobs[i].ID, time.Now(), 10, nil))
				require.NoError(b, err)

			default:
				panic("unexpected modulo result (did you update cases without changing the modulo divider or vice versa?")
			}
		}

		completer.Stop()
	})
}

// Performs continuous job insertion from a background goroutine. Returns a
// function that should be invoked to stop insertion, which will block until
// insertion stops, then return the total number of jobs that were inserted.
func doContinuousInsertion(ctx context.Context, t *testing.T, completer JobCompleter, exec riverdriver.Executor, schema string) func() int {
	t.Helper()

	return doContinuousInsertionInterval(ctx, t, completer, exec, schema, 1*time.Millisecond)
}

func doContinuousInsertionInterval(ctx context.Context, t *testing.T, completer JobCompleter, exec riverdriver.Executor, schema string, insertInterval time.Duration) func() int {
	t.Helper()

	var (
		insertionStopped = make(chan struct{})
		numInserted      atomic.Int64
		stopInsertion    = make(chan struct{})
		ticker           = time.NewTicker(insertInterval)
	)
	go func() {
		defer close(insertionStopped)

		defer ticker.Stop()

		defer func() {
			t.Logf("Inserted %d jobs", numInserted.Load())
		}()

		for {
			job := testfactory.Job(ctx, t, exec, &testfactory.JobOpts{Schema: schema, State: new(rivertype.JobStateRunning)})
			require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(job.ID, time.Now(), nil)))
			numInserted.Add(1)

			select {
			case <-stopInsertion:
				return
			case <-ticker.C:
			}
		}
	}()

	return func() int {
		close(stopInsertion)
		<-insertionStopped
		return int(numInserted.Load())
	}
}
