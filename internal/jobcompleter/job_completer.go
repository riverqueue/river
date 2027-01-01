package jobcompleter

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/riverqueue/river/internal/jobstats"
	"github.com/riverqueue/river/internal/rivercommon"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivershared/baseservice"
	"github.com/riverqueue/river/rivershared/riverpilot"
	"github.com/riverqueue/river/rivershared/startstop"
	"github.com/riverqueue/river/rivershared/util/serviceutil"
	"github.com/riverqueue/river/rivershared/util/timeoututil"
	"github.com/riverqueue/river/rivertype"
)

// JobCompleter is an interface to a service that "completes" jobs by marking
// them with an appropriate state and any other necessary metadata in the
// database. It's a generic interface to let us experiment with the speed of a
// number of implementations, although River will likely always prefer our most
// optimized one.
type JobCompleter interface {
	startstop.Service

	// JobSetState sets a new state for the given job, as long as it's
	// still running (i.e. its state has not changed to something else already)
	// and still on the attempt that the params are for, if they specify one.
	JobSetStateIfRunning(ctx context.Context, stats *jobstats.JobStatistics, params *riverdriver.JobSetStateIfRunningParams) error

	// ResetSubscribeChan resets the subscription channel for the completer. It
	// must only be called when the completer is stopped.
	ResetSubscribeChan(subscribeCh SubscribeChan)
}

type SubscribeChan chan<- []CompleterJobUpdated

// SubscribeFunc will be invoked whenever a job is updated.
type SubscribeFunc func(update CompleterJobUpdated)

type CompleterJobUpdated struct {
	Job      *rivertype.JobRow
	JobStats *jobstats.JobStatistics
	Reason   riverdriver.JobSetStateReason
}

// completerJobUpdated maps a job row returned from JobSetStateIfRunningMany to
// an update event, logging and returning false if the job has moved on to
// another attempt, or if the row isn't in a state that an event should be
// emitted for (see completerJobUpdatedFromStateAndReason).
func completerJobUpdated(ctx context.Context, baseService *baseservice.BaseService, job *rivertype.JobRow, stats *jobstats.JobStatistics, params *riverdriver.JobSetStateIfRunningParams) (CompleterJobUpdated, bool) {
	if params.IsSuperseded(job) {
		attrs := []any{slog.Int64("job_id", params.ID), slog.String("job_state", string(params.State))}
		if params.ExpectedAttempt != nil {
			attrs = append(attrs, slog.Int("attempt", *params.ExpectedAttempt))
		}
		baseService.Logger.DebugContext(ctx, baseService.Name+": Dropped result of an attempt that's no longer the job's current one", attrs...)
		return CompleterJobUpdated{}, false
	}

	update, emit := completerJobUpdatedFromStateAndReason(job, stats, params.Reason)
	if !emit {
		baseService.Logger.DebugContext(ctx, baseService.Name+": Job wasn't finalized because its state was changed concurrently; skipping completion event",
			slog.Int64("job_id", job.ID),
			slog.String("job_state", string(job.State)),
		)
	}
	return update, emit
}

// completerJobUpdatedFromStateAndReason maps a job row returned from
// JobSetStateIfRunningMany to an update event. JobSetStateIfRunningMany returns
// rows that it didn't update (because they were no longer running) in their
// current state, so a returned row may be in a state that isn't the result of
// a completion, like `pending` if it was moved there out of band. Returns false
// for those rows, which shouldn't produce an event.
func completerJobUpdatedFromStateAndReason(job *rivertype.JobRow, stats *jobstats.JobStatistics, requestedReason riverdriver.JobSetStateReason) (CompleterJobUpdated, bool) {
	var reason riverdriver.JobSetStateReason
	switch job.State {
	case rivertype.JobStateAvailable:
		// Available is ambiguous: failed jobs being retried immediately, short
		// snoozes, and jobs interrupted by client shutdown all use it. Preserve
		// the requested reason when it describes one of those transitions.
		switch requestedReason {
		case riverdriver.JobSetStateReasonFailed, riverdriver.JobSetStateReasonInterrupted, riverdriver.JobSetStateReasonSnoozed:
			reason = requestedReason
		case riverdriver.JobSetStateReasonCancelled, riverdriver.JobSetStateReasonCompleted:
			reason = riverdriver.JobSetStateReasonFailed
		default:
			panic("completion subscriber received an unknown reason, river bug")
		}
	case rivertype.JobStateCancelled:
		reason = riverdriver.JobSetStateReasonCancelled

	case rivertype.JobStateCompleted:
		reason = riverdriver.JobSetStateReasonCompleted

	case rivertype.JobStateDiscarded, rivertype.JobStateRetryable:
		reason = riverdriver.JobSetStateReasonFailed

	case rivertype.JobStateScheduled:
		reason = riverdriver.JobSetStateReasonSnoozed

	case rivertype.JobStatePending, rivertype.JobStateRunning:
		// Neither state represents a finalized job, so emitting a completion
		// event would be misleading.
		return CompleterJobUpdated{}, false

	default:
		// An unknown state (e.g. one added by a newer migration) isn't
		// something this completer finalized either.
		return CompleterJobUpdated{}, false
	}

	return CompleterJobUpdated{
		Job:      job,
		JobStats: stats,
		Reason:   reason,
	}, true
}

type InlineCompleter struct {
	baseservice.BaseService
	startstop.BaseStartStop

	disableSleep bool // disable sleep in testing
	exec         riverdriver.Executor
	pilot        riverpilot.Pilot
	schema       string
	subscribeCh  SubscribeChan

	// A waitgroup is not actually needed for the inline completer because as
	// long as the caller is waiting on each function call, completion is
	// guaranteed to be done by the time Wait is called. However, we use a
	// generic test helper for all completers that starts goroutines, so this
	// left in for now for the benefit of the test suite.
	wg sync.WaitGroup
}

func NewInlineCompleter(archetype *baseservice.Archetype, schema string, exec riverdriver.Executor, pilot riverpilot.Pilot, subscribeCh SubscribeChan) *InlineCompleter {
	return baseservice.Init(archetype, &InlineCompleter{
		exec:        exec,
		pilot:       pilot,
		schema:      schema,
		subscribeCh: subscribeCh,
	})
}

func (c *InlineCompleter) JobSetStateIfRunning(ctx context.Context, stats *jobstats.JobStatistics, params *riverdriver.JobSetStateIfRunningParams) error {
	c.wg.Add(1)
	defer c.wg.Done()

	start := c.Time.Now()

	jobs, err := withRetries(ctx, &c.BaseService, c.disableSleep, func(ctx context.Context) ([]*rivertype.JobRow, error) {
		jobs, err := c.pilot.JobSetStateIfRunningMany(ctx, c.exec, setStateParamsToMany(c.Time.NowOrNil(), c.schema, params))
		if err != nil {
			return nil, err
		}

		return jobs, nil
	})
	if err != nil {
		return err
	}

	// The driver intentionally returns 0 rows when a job is deleted while the
	// completer is finalizing it (see UnknownJobIgnored shared driver test).
	// Guard against an index-out-of-range panic in that case.
	if len(jobs) < 1 {
		return nil
	}

	stats.CompleteDuration = c.Time.Now().Sub(start)
	if update, ok := completerJobUpdated(ctx, &c.BaseService, jobs[0], stats, params); ok {
		c.subscribeCh <- []CompleterJobUpdated{update}
	}

	return nil
}

func (c *InlineCompleter) ResetSubscribeChan(subscribeCh SubscribeChan) {
	c.subscribeCh = subscribeCh
}

func (c *InlineCompleter) Start(ctx context.Context) error {
	ctx, shouldStart, started, stopped := c.StartInit(ctx)
	if !shouldStart {
		return nil
	}

	if c.subscribeCh == nil {
		panic("subscribeCh must be non-nil")
	}

	go func() {
		started()
		defer stopped()
		defer close(c.subscribeCh)

		<-ctx.Done()

		c.wg.Wait()
	}()

	return nil
}

func setStateParamsToMany(now *time.Time, schema string, params *riverdriver.JobSetStateIfRunningParams) *riverdriver.JobSetStateIfRunningManyParams {
	return &riverdriver.JobSetStateIfRunningManyParams{
		Attempt:             []*int{params.Attempt},
		ErrData:             [][]byte{params.ErrData},
		ExpectedAttempt:     []*int{params.ExpectedAttempt},
		ExpectedAttemptedAt: []*time.Time{params.ExpectedAttemptedAt},
		FinalizedAt:         []*time.Time{params.FinalizedAt},
		ID:                  []int64{params.ID},
		MetadataDoMerge:     []bool{params.MetadataDoMerge},
		MetadataUpdates:     [][]byte{params.MetadataUpdates},
		Now:                 now,
		ScheduledAt:         []*time.Time{params.ScheduledAt},
		Schema:              schema,
		State:               []rivertype.JobState{params.State},
	}
}

// sliceSetStateParams returns the params for a range of the results in params.
func sliceSetStateParams(params *riverdriver.JobSetStateIfRunningManyParams, start, end int) *riverdriver.JobSetStateIfRunningManyParams {
	return &riverdriver.JobSetStateIfRunningManyParams{
		ID:                  params.ID[start:end],
		Attempt:             params.Attempt[start:end],
		ErrData:             params.ErrData[start:end],
		ExpectedAttempt:     params.ExpectedAttempt[start:end],
		ExpectedAttemptedAt: params.ExpectedAttemptedAt[start:end],
		FinalizedAt:         params.FinalizedAt[start:end],
		MetadataDoMerge:     params.MetadataDoMerge[start:end],
		MetadataUpdates:     params.MetadataUpdates[start:end],
		Now:                 params.Now,
		ScheduledAt:         params.ScheduledAt[start:end],
		Schema:              params.Schema,
		State:               params.State[start:end],
	}
}

// A default concurrency of 100 seems to perform better a much smaller number
// like 10, but it's quite dependent on environment (10 and 100 bench almost
// identically on MBA when it's on battery power). This number should represent
// our best known default for most use cases, but don't consider its choice to
// be particularly well informed at this point.
const asyncCompleterDefaultConcurrency = 100

type AsyncCompleter struct {
	baseservice.BaseService
	startstop.BaseStartStop

	concurrency  int
	disableSleep bool // disable sleep in testing
	errGroup     *errgroup.Group
	exec         riverdriver.Executor
	pilot        riverpilot.Pilot
	schema       string
	subscribeCh  SubscribeChan
}

func NewAsyncCompleter(archetype *baseservice.Archetype, schema string, exec riverdriver.Executor, pilot riverpilot.Pilot, subscribeCh SubscribeChan) *AsyncCompleter {
	return newAsyncCompleterWithConcurrency(archetype, schema, exec, pilot, asyncCompleterDefaultConcurrency, subscribeCh)
}

func newAsyncCompleterWithConcurrency(archetype *baseservice.Archetype, schema string, exec riverdriver.Executor, pilot riverpilot.Pilot, concurrency int, subscribeCh SubscribeChan) *AsyncCompleter {
	errGroup := &errgroup.Group{}
	errGroup.SetLimit(concurrency)

	return baseservice.Init(archetype, &AsyncCompleter{
		concurrency: concurrency,
		errGroup:    errGroup,
		exec:        exec,
		pilot:       pilot,
		schema:      schema,
		subscribeCh: subscribeCh,
	})
}

func (c *AsyncCompleter) JobSetStateIfRunning(ctx context.Context, stats *jobstats.JobStatistics, params *riverdriver.JobSetStateIfRunningParams) error {
	// Start clock outside of goroutine so that the time spent blocking waiting
	// for an errgroup slot is accurately measured.
	start := c.Time.Now()

	c.errGroup.Go(func() error {
		jobs, err := withRetries(ctx, &c.BaseService, c.disableSleep, func(ctx context.Context) ([]*rivertype.JobRow, error) {
			rows, err := c.pilot.JobSetStateIfRunningMany(ctx, c.exec, setStateParamsToMany(c.Time.NowOrNil(), c.schema, params))
			if err != nil {
				return nil, err
			}

			return rows, nil
		})
		if err != nil {
			return err
		}

		// The driver intentionally returns 0 rows when a job is deleted while the
		// completer is finalizing it (see UnknownJobIgnored shared driver test).
		// Guard against an index-out-of-range panic in that case.
		if len(jobs) < 1 {
			return nil
		}

		stats.CompleteDuration = c.Time.Now().Sub(start)
		if update, ok := completerJobUpdated(ctx, &c.BaseService, jobs[0], stats, params); ok {
			c.subscribeCh <- []CompleterJobUpdated{update}
		}

		return nil
	})
	return nil
}

func (c *AsyncCompleter) ResetSubscribeChan(subscribeCh SubscribeChan) {
	c.subscribeCh = subscribeCh
}

func (c *AsyncCompleter) Start(ctx context.Context) error {
	ctx, shouldStart, started, stopped := c.StartInit(ctx)
	if !shouldStart {
		return nil
	}

	if c.subscribeCh == nil {
		panic("subscribeCh must be non-nil")
	}

	go func() {
		started()
		defer stopped() // this defer should come first so it's first out
		defer close(c.subscribeCh)

		<-ctx.Done()

		if err := c.errGroup.Wait(); err != nil {
			c.Logger.ErrorContext(ctx, "Error waiting on async completer", "err", err)
		}
	}()

	return nil
}

type batchCompleterSetState struct {
	Params    *riverdriver.JobSetStateIfRunningParams
	StartTime time.Time
	Stats     *jobstats.JobStatistics
	TimedOut  bool // storing it on its own timed out, probably because its job's row is locked
}

// BatchCompleter accumulates incoming completions, and instead of completing
// them immediately, every so often complete many of them as a single efficient
// batch. To minimize the amount of driver surface area we need, the batching is
// only performed for jobs being changed to a `completed` state, which we expect
// to the vast common case under normal operation. The completer embeds an
// AsyncCompleter to perform other non-`completed` state completions.
type BatchCompleter struct {
	baseservice.BaseService
	startstop.BaseStartStop

	backlogWaitThreshold int // configurable for testing purposes; backlog at which completions start waiting for the completer to catch up
	batchReadyChan       chan struct{}
	completionMaxSize    int                                // configurable for testing purposes; max jobs to complete in single database operation
	deferredSetStates    map[int64][]batchCompleterSetState // by job ID, results of other attempts than the one in setStateParams
	deferredSize         int                                // number of results in deferredSetStates
	disableSleep         bool                               // disable sleep in testing
	maxBacklog           int                                // configurable for testing purposes; emergency backlog threshold where a warning is logged
	exec                 riverdriver.Executor
	pilot                riverpilot.Pilot
	schema               string
	setStateParams       map[int64]batchCompleterSetState
	setStateParamsMu     sync.RWMutex
	subscribeCh          SubscribeChan
	waitOnBacklogChan    chan struct{}
	waitOnBacklogWaiting bool
}

func NewBatchCompleter(archetype *baseservice.Archetype, schema string, exec riverdriver.Executor, pilot riverpilot.Pilot, subscribeCh SubscribeChan) *BatchCompleter {
	const (
		completionMaxSize    = 5_000
		backlogWaitThreshold = completionMaxSize * 2
		maxBacklog           = 20_000
	)

	return baseservice.Init(archetype, &BatchCompleter{
		backlogWaitThreshold: backlogWaitThreshold,
		batchReadyChan:       make(chan struct{}, 1),
		completionMaxSize:    completionMaxSize,
		exec:                 exec,
		maxBacklog:           maxBacklog,
		pilot:                pilot,
		schema:               schema,
		deferredSetStates:    make(map[int64][]batchCompleterSetState),
		setStateParams:       make(map[int64]batchCompleterSetState),
		subscribeCh:          subscribeCh,
	})
}

func (c *BatchCompleter) ResetSubscribeChan(subscribeCh SubscribeChan) {
	c.subscribeCh = subscribeCh
}

func (c *BatchCompleter) Start(ctx context.Context) error {
	stopCtx, shouldStart, started, stopped := c.StartInit(ctx)
	if !shouldStart {
		return nil
	}

	if c.subscribeCh == nil {
		panic("subscribeCh must be non-nil")
	}

	go func() {
		started()
		defer stopped() // this defer should come first so it's first out
		defer close(c.subscribeCh)

		c.Logger.DebugContext(ctx, c.Name+": Run loop started")
		defer c.Logger.DebugContext(ctx, c.Name+": Run loop stopped")

		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()

		for numTicks := 0; ; numTicks++ {
			select {
			case <-stopCtx.Done():
			case <-c.batchReadyChan:
			case <-ticker.C:
			}

			if stopCtx.Err() != nil {
				// Try to insert last batch before leaving. Note we use the
				// original context so operations aren't immediately cancelled.
				c.handleRemainingBatches(ctx)
				return
			}

			// The ticker fires quite often to make sure that given a huge glut
			// of jobs, we don't accidentally build up too much of a backlog by
			// waiting too long. However, don't start a complete operation until
			// we reach a minimum threshold unless we're on a tick that's a
			// multiple of 5. So, jobs will be completed every 250ms even if the
			// threshold hasn't been met.
			const batchCompleterStartThreshold = 100
			if c.backlogSize() < min(c.backlogWaitThresholdEffective(), batchCompleterStartThreshold) && numTicks != 0 && numTicks%5 != 0 {
				continue
			}

			for {
				if err := c.handleBatch(ctx); err != nil {
					// Requeued results alone may be above the threshold below.
					// Wait for a new tick, or to be stopped.
					c.Logger.ErrorContext(ctx, c.Name+": Error completing batch", "err", err)
					break
				}

				// New jobs to complete may have come in while working the batch
				// above. If enough have to bring us above the minimum complete
				// threshold, loop again and do another batch. Otherwise, break
				// and listen for a new tick.
				if c.backlogSize() < batchCompleterStartThreshold {
					break
				}
			}
		}
	}()

	return nil
}

// handleRemainingBatches stores what's left when the completer stops.
//
// Results that time out are tried again like in an outage, but all of them
// together, so that the pauses don't add up if many jobs' rows are locked.
func (c *BatchCompleter) handleRemainingBatches(ctx context.Context) {
	for numTimeouts := 0; ; {
		err := c.handleBatch(ctx)
		if isResultTimeoutError(err) {
			numTimeouts++
			if numTimeouts < numRetries {
				c.Logger.ErrorContext(ctx, c.Name+": Timed out completing job(s) while stopping (will retry after sleep)", "err", err, "num_jobs", c.backlogSize())
				if !c.disableSleep {
					serviceutil.CancellableSleep(ctx, serviceutil.ExponentialBackoff(numTimeouts, serviceutil.MaxAttemptsBeforeResetDefault))
				}
				continue
			}
		}
		if err != nil {
			c.Logger.ErrorContext(ctx, c.Name+": Error completing batch", "err", err, "num_jobs", c.backlogSize())
			return
		}

		// Another batch is needed if two attempts of a job finished.
		if c.backlogSize() < 1 {
			return
		}
	}
}

func (c *BatchCompleter) handleBatch(ctx context.Context) error {
	var setStateBatch map[int64]batchCompleterSetState
	func() {
		c.setStateParamsMu.Lock()
		defer c.setStateParamsMu.Unlock()

		setStateBatch = c.setStateParams

		// Don't bother resetting the map if there's nothing to process,
		// allowing the completer to idle efficiently.
		if len(setStateBatch) > 0 {
			c.setStateParams = make(map[int64]batchCompleterSetState)

			for id, deferred := range c.deferredSetStates {
				c.setStateParams[id] = deferred[0]
				if len(deferred) > 1 {
					c.deferredSetStates[id] = deferred[1:]
				} else {
					delete(c.deferredSetStates, id)
				}
				c.deferredSize--
			}
		} else {
			// Set nil to avoid a data race below in case the map is set as a
			// new job comes in.
			setStateBatch = nil
		}
	}()

	if len(setStateBatch) < 1 {
		return nil
	}

	// This could be written more simply using multiple map helpers, but it's
	// done this way to allocate as few new slices as necessary.
	//
	// Results that timed out before go last, and their number is returned too.
	mapBatch := func(setStateBatch map[int64]batchCompleterSetState) (*riverdriver.JobSetStateIfRunningManyParams, int) {
		params := &riverdriver.JobSetStateIfRunningManyParams{
			ID:                  make([]int64, len(setStateBatch)),
			Attempt:             make([]*int, len(setStateBatch)),
			ErrData:             make([][]byte, len(setStateBatch)),
			ExpectedAttempt:     make([]*int, len(setStateBatch)),
			ExpectedAttemptedAt: make([]*time.Time, len(setStateBatch)),
			FinalizedAt:         make([]*time.Time, len(setStateBatch)),
			MetadataDoMerge:     make([]bool, len(setStateBatch)),
			MetadataUpdates:     make([][]byte, len(setStateBatch)),
			ScheduledAt:         make([]*time.Time, len(setStateBatch)),
			State:               make([]rivertype.JobState, len(setStateBatch)),
		}
		var numOthers, numTimedOut int
		for _, setState := range setStateBatch {
			var i int
			if setState.TimedOut {
				numTimedOut++
				i = len(setStateBatch) - numTimedOut
			} else {
				i = numOthers
				numOthers++
			}
			params.ID[i] = setState.Params.ID
			params.Attempt[i] = setState.Params.Attempt
			params.ErrData[i] = setState.Params.ErrData
			params.ExpectedAttempt[i] = setState.Params.ExpectedAttempt
			params.ExpectedAttemptedAt[i] = setState.Params.ExpectedAttemptedAt
			params.FinalizedAt[i] = setState.Params.FinalizedAt
			params.MetadataDoMerge[i] = setState.Params.MetadataDoMerge
			params.MetadataUpdates[i] = setState.Params.MetadataUpdates
			params.ScheduledAt[i] = setState.Params.ScheduledAt
			params.State[i] = setState.Params.State
		}
		params.Schema = c.schema
		return params, numTimedOut
	}

	c.Logger.DebugContext(ctx, c.Name+": Completing batch of job(s)", "num_jobs", len(setStateBatch))

	// Tease apart enormous batches into sub-batches. Results that timed out before
	// get their own, so that they don't hold up others if they time out again.
	params, numTimedOut := mapBatch(setStateBatch)
	numOthers := len(params.ID) - numTimedOut
	err := c.completeInParts(ctx, setStateBatch, sliceSetStateParams(params, 0, numOthers), c.completionMaxSize)
	if numTimedOut > 0 && (err == nil || isResultTimeoutError(err)) {
		if timedOutErr := c.completeInParts(ctx, setStateBatch, sliceSetStateParams(params, numOthers, len(params.ID)), c.completionMaxSize); timedOutErr != nil {
			err = timedOutErr
		}
	}
	if err != nil && !isNonRetryableCompleterError(err) {
		c.requeueBatch(ctx, setStateBatch) // only has results that weren't handled
		return err
	}

	c.releaseBacklogWaitIfReady(ctx)
	return err
}

// completeInParts stores results in parts of up to maxSize at a time.
//
// It stops at the first error because that usually affects all other parts too,
// but goes on if a single result timed out, and returns that error at the end.
// Results that were handled by then are removed from setStateBatch.
func (c *BatchCompleter) completeInParts(ctx context.Context, setStateBatch map[int64]batchCompleterSetState, params *riverdriver.JobSetStateIfRunningManyParams, maxSize int) error {
	var timeoutErr error
	for i := 0; i < len(params.ID); i += maxSize {
		err := c.completeSubBatch(ctx, setStateBatch, sliceSetStateParams(params, i, min(i+maxSize, len(params.ID))))
		if isResultTimeoutError(err) {
			timeoutErr = err
			continue
		}
		if err != nil {
			return err
		}
	}
	return timeoutErr
}

// completeSubBatch stores a sub-batch of results with retries, sends events for
// them, and removes them from setStateBatch.
//
// One result that the database rejects, like for a null character in recorded
// output, would otherwise keep failing the results stored along with it. If that
// happens, the sub-batch is split in half until the rejected result is on its own.
// It's then dropped after the normal number of tries, which leaves its job running
// until it's rescued.
//
// A statement or lock timeout also splits the sub-batch because it may be due to
// one job whose row is locked. That result can still be stored later though, so a
// resultTimeoutError is returned for it. It's tried only once, and without a pause,
// so that many locked rows don't hold up other results for long.
func (c *BatchCompleter) completeSubBatch(ctx context.Context, setStateBatch map[int64]batchCompleterSetState, params *riverdriver.JobSetStateIfRunningManyParams) error {
	start := time.Now()
	defer func() {
		c.Logger.DebugContext(ctx, c.Name+": Completed sub-batch of job(s)", "duration", time.Since(start), "num_jobs", len(params.ID))
	}()

	var (
		numJobs  = len(params.ID)
		splitErr error // error that isn't tried again right away
	)
	jobRows, err := withRetries(ctx, &c.BaseService, c.disableSleep, func(ctx context.Context) ([]*rivertype.JobRow, error) {
		rows, err := c.pilot.JobSetStateIfRunningMany(ctx, c.exec, params)
		if ctx.Err() != nil {
			return rows, err // some drivers report our own timeout like Postgres'
		}
		if isStatementTimeoutError(err) || (numJobs > 1 && isResultRejectedError(err)) {
			splitErr = err
			return nil, nil
		}
		return rows, err
	})

	switch {
	case splitErr != nil && numJobs > 1:
		c.Logger.DebugContext(ctx, c.Name+": Database rejected sub-batch; splitting it", "err", splitErr, "num_jobs", numJobs)
		return c.completeInParts(ctx, setStateBatch, params, (numJobs+1)/2)

	case splitErr != nil:
		setState := setStateBatch[params.ID[0]]
		setState.TimedOut = true
		setStateBatch[params.ID[0]] = setState
		return &resultTimeoutError{err: splitErr}

	case isResultRejectedError(err):
		c.Logger.ErrorContext(ctx, c.Name+": Dropped job's result because the database rejected it; the job stays running until it's rescued",
			slog.String("err", err.Error()),
			slog.Int64("job_id", params.ID[0]),
			slog.String("job_state", string(params.State[0])),
		)

	case err != nil:
		return err
	}

	var (
		completeTime = c.Time.Now()
		events       = make([]CompleterJobUpdated, 0, len(jobRows))
	)
	for _, jobRow := range jobRows {
		setState := setStateBatch[jobRow.ID]
		setState.Stats.CompleteDuration = completeTime.Sub(setState.StartTime)
		if update, ok := completerJobUpdated(ctx, &c.BaseService, jobRow, setState.Stats, setState.Params); ok {
			events = append(events, update)
		}
	}
	for _, id := range params.ID {
		delete(setStateBatch, id)
	}

	if len(events) > 0 {
		c.subscribeCh <- events
	}

	return nil
}

func (c *BatchCompleter) releaseBacklogWaitIfReady(ctx context.Context) {
	c.setStateParamsMu.Lock()
	defer c.setStateParamsMu.Unlock()

	if c.waitOnBacklogWaiting && c.backlogSizeLocked() < c.backlogResumeThreshold() {
		c.Logger.DebugContext(ctx, c.Name+": Disabling waitOnBacklog; ready to complete more jobs")
		close(c.waitOnBacklogChan)
		c.waitOnBacklogWaiting = false
	}
}

func (c *BatchCompleter) requeueBatch(ctx context.Context, setStateBatch map[int64]batchCompleterSetState) {
	c.setStateParamsMu.Lock()
	for id, setState := range setStateBatch {
		// A result that came in while the batch was failing replaces the
		// requeued one if it's for the same attempt. Results of other attempts
		// go first, because this one might never succeed.
		if pending, exists := c.setStateParams[id]; exists && setState.Params.IsForSameAttemptAs(pending.Params) {
			continue
		}
		if slices.ContainsFunc(c.deferredSetStates[id], func(deferred batchCompleterSetState) bool {
			return setState.Params.IsForSameAttemptAs(deferred.Params)
		}) {
			continue
		}
		c.addSetStateLocked(setState)
	}
	backlogSize := c.backlogSizeLocked()
	if c.waitOnBacklogWaiting && backlogSize < c.backlogResumeThreshold() {
		c.Logger.DebugContext(ctx, c.Name+": Disabling waitOnBacklog; ready to complete more jobs")
		close(c.waitOnBacklogChan)
		c.waitOnBacklogWaiting = false
	}
	c.setStateParamsMu.Unlock()

	if backlogSize >= c.batchReadyThreshold() {
		c.signalBatchReady()
	}

	c.Logger.DebugContext(ctx, c.Name+": Requeued failed batch of job(s)", "num_jobs", len(setStateBatch))
}

func (c *BatchCompleter) JobSetStateIfRunning(ctx context.Context, stats *jobstats.JobStatistics, params *riverdriver.JobSetStateIfRunningParams) error {
	now := c.Time.Now()

	var backlogSize int
	for {
		// Keep the common enqueue path to one lock acquisition. If the
		// completer is behind, wait for the current backlog gate to open and
		// retry so the threshold is checked against fresh state.
		var waitChan <-chan struct{}
		backlogSize, waitChan = c.tryEnqueueSetState(ctx, now, stats, params)
		if waitChan != nil {
			<-waitChan
			continue
		}
		break
	}

	if backlogSize >= c.batchReadyThreshold() {
		c.signalBatchReady()
	}

	return nil
}

func (c *BatchCompleter) tryEnqueueSetState(ctx context.Context, now time.Time, stats *jobstats.JobStatistics, params *riverdriver.JobSetStateIfRunningParams) (int, <-chan struct{}) {
	c.setStateParamsMu.Lock()
	defer c.setStateParamsMu.Unlock()

	if c.waitOnBacklogWaiting {
		return 0, c.waitOnBacklogChan
	}

	var (
		backlogSize = c.backlogSizeLocked()
		waitAt      = c.backlogWaitThresholdEffective()
	)
	if backlogSize >= waitAt {
		c.initBacklogWaitLocked(ctx, backlogSize, waitAt)
	}

	statsSnapshot := *stats
	c.addSetStateLocked(batchCompleterSetState{Params: params, StartTime: now, Stats: &statsSnapshot})

	return c.backlogSizeLocked(), nil
}

// addSetStateLocked adds a result to the next batch, replacing any other from
// the same attempt of the job. Must be called with setStateParamsMu held.
//
// Two attempts of a job can finish around the same time, like when one keeps
// running after it's rescued. Only the database knows which is current, and a
// batch holds one result per job, so the second waits for a later batch.
func (c *BatchCompleter) addSetStateLocked(setState batchCompleterSetState) {
	id := setState.Params.ID
	pending, exists := c.setStateParams[id]
	if !exists || setState.Params.IsForSameAttemptAs(pending.Params) {
		c.setStateParams[id] = setState
		return
	}

	for i, deferred := range c.deferredSetStates[id] {
		if setState.Params.IsForSameAttemptAs(deferred.Params) {
			c.deferredSetStates[id][i] = setState
			return
		}
	}
	c.deferredSetStates[id] = append(c.deferredSetStates[id], setState)
	c.deferredSize++
}

func (c *BatchCompleter) backlogSize() int {
	c.setStateParamsMu.RLock()
	defer c.setStateParamsMu.RUnlock()
	return c.backlogSizeLocked()
}

// backlogSizeLocked returns the number of results waiting to be stored. Must be
// called with setStateParamsMu held.
func (c *BatchCompleter) backlogSizeLocked() int {
	return len(c.setStateParams) + c.deferredSize
}

// backlogResumeThreshold returns the low-water mark below which waiting
// completers are released. Keeping this below the wait threshold avoids rapidly
// cycling between waiting and not waiting when the completer is near capacity.
func (c *BatchCompleter) backlogResumeThreshold() int {
	return max(c.backlogWaitThresholdEffective()/2, 1)
}

// backlogWaitThresholdEffective returns the backlog size at which new
// completions should wait for the batch completer to catch up. It's capped at
// maxBacklog so tests and future configuration can't set a normal wait
// threshold beyond the emergency warning threshold.
func (c *BatchCompleter) backlogWaitThresholdEffective() int {
	if c.backlogWaitThreshold <= 0 {
		return c.maxBacklog
	}
	return min(c.backlogWaitThreshold, c.maxBacklog)
}

// batchReadyThreshold returns the backlog size at which the run loop should be
// nudged to process a batch immediately instead of waiting for its next ticker.
// It aims for a full database batch while still respecting low test thresholds.
func (c *BatchCompleter) batchReadyThreshold() int {
	return min(c.completionMaxSize, c.backlogWaitThresholdEffective())
}

func (c *BatchCompleter) signalBatchReady() {
	select {
	case c.batchReadyChan <- struct{}{}:
	default:
	}
}

// initBacklogWaitLocked starts a backlog wait gate and must be called with
// setStateParamsMu held.
func (c *BatchCompleter) initBacklogWaitLocked(ctx context.Context, backlogSize, waitAt int) chan struct{} {
	c.waitOnBacklogChan = make(chan struct{})
	c.waitOnBacklogWaiting = true
	if backlogSize >= c.maxBacklog {
		c.Logger.WarnContext(ctx, c.Name+": Hit maximum backlog; completions will wait until below threshold",
			"backlog_size", backlogSize,
			"backlog_wait_threshold", waitAt,
			"max_backlog", c.maxBacklog,
		)
	} else {
		c.Logger.DebugContext(ctx, c.Name+": Applying completion backlog pressure",
			"backlog_resume_threshold", c.backlogResumeThreshold(),
			"backlog_size", backlogSize,
			"backlog_wait_threshold", waitAt,
		)
	}
	return c.waitOnBacklogChan
}

func isNonRetryableCompleterError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, riverdriver.ErrClosedPool)
}

// isResultRejectedError returns true if the database rejected a statement in a way
// that may be the fault of one of the results in it. Every other error, including
// any without an error code from Postgres or SQLite, might affect all statements.
func isResultRejectedError(err error) bool {
	if state, ok := postgresErrorCode(err); ok {
		switch state[:min(len(state), 2)] {
		case "22", // data exception, including a null character
			"23", // integrity constraint violation
			"44", // check option violation
			"54", // program limit exceeded, including JSON that's too deep
			"P0": // raised by a trigger or function
			return true
		}
		return false
	}

	if sqliteErr, ok := errors.AsType[interface {
		error
		Code() int
	}](err); ok {
		switch sqliteErr.Code() & 0xff { // primary result code
		case 1: // SQLITE_ERROR, including malformed JSON, but also an unknown table
			return !strings.Contains(sqliteErr.Error(), "no such ")
		case 18, // SQLITE_TOOBIG
			19, // SQLITE_CONSTRAINT
			20: // SQLITE_MISMATCH
			return true
		}
	}

	return false
}

// isStatementTimeoutError returns true if Postgres gave up on a statement because
// of its `statement_timeout` or `lock_timeout`. That may be because of one job
// whose row is locked, and unlike for a rejected result, waiting can help.
func isStatementTimeoutError(err error) bool {
	state, _ := postgresErrorCode(err)
	return state == "55P03" || state == "57014"
}

// resultTimeoutError is returned when a single result couldn't be stored because of
// a statement or lock timeout, which says nothing about other results.
type resultTimeoutError struct {
	err error
}

func (e *resultTimeoutError) Error() string { return e.err.Error() }
func (e *resultTimeoutError) Unwrap() error { return e.err }

func isResultTimeoutError(err error) bool {
	_, ok := errors.AsType[*resultTimeoutError](err)
	return ok
}

// postgresErrorCode returns the SQLSTATE of an error from either pgx or lib/pq.
func postgresErrorCode(err error) (string, bool) {
	postgresErr, ok := errors.AsType[interface {
		error
		SQLState() string
	}](err)
	if !ok {
		return "", false
	}
	return postgresErr.SQLState(), true
}

// As configured, total time asleep from initial attempt is ~7 seconds (1 + 2 +
// 4) (not including jitter). However, if each attempt times out, that's up to
// ~37 seconds (7 seconds + 3 * 10 seconds).
const numRetries = 3

func withRetries[T any](logCtx context.Context, baseService *baseservice.BaseService, disableSleep bool, retryFunc func(ctx context.Context) (T, error)) (T, error) {
	uncancelledCtx := context.WithoutCancel(logCtx)

	var (
		defaultVal T
		lastErr    error
	)

	for attempt := 1; attempt <= numRetries; attempt++ {
		// I've found that we want at least ten seconds for a large batch,
		// although it usually doesn't need that long.
		retVal, err := timeoututil.WithTimeoutV(uncancelledCtx, rivercommon.HotOperationTimeout, baseService.Name+".withRetries", retryFunc)
		if err != nil {
			// A cancelled context or a closed pool will never succeed.
			if isNonRetryableCompleterError(err) {
				return defaultVal, err
			}

			lastErr = err
			sleepDuration := serviceutil.ExponentialBackoff(attempt, serviceutil.MaxAttemptsBeforeResetDefault)
			if isResultRejectedError(err) {
				sleepDuration = 0 // waiting doesn't help, and would hold up other results
			}
			baseService.Logger.ErrorContext(logCtx, baseService.Name+": Completer error (will retry after sleep)",
				slog.Int("attempt", attempt),
				slog.String("err", err.Error()),
				slog.String("sleep_duration", sleepDuration.String()),
				slog.String("timeout", rivercommon.HotOperationTimeout.String()),
			)
			if !disableSleep {
				serviceutil.CancellableSleep(logCtx, sleepDuration)
			}
			continue
		}

		return retVal, nil
	}

	baseService.Logger.ErrorContext(logCtx, baseService.Name+": Too many errors; giving up")

	return defaultVal, lastErr
}
