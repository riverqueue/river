package jobexecutor

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"runtime"
	"strings"
	"sync/atomic"
	"time"

	"github.com/tidwall/gjson"

	"github.com/riverqueue/river/internal/execution"
	"github.com/riverqueue/river/internal/jobcompleter"
	"github.com/riverqueue/river/internal/jobstats"
	"github.com/riverqueue/river/internal/pluginlookup"
	"github.com/riverqueue/river/internal/rivercommon"
	"github.com/riverqueue/river/internal/workunit"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivershared/baseservice"
	"github.com/riverqueue/river/rivertype"
)

type ClientRetryPolicy interface {
	NextRetry(job *rivertype.JobRow) time.Time
}

// ErrorHandler provides an interface that will be invoked in case of an error
// or panic occurring in the job. This is often useful for logging and exception
// tracking, but can also be used to customize retry behavior.
type ErrorHandler interface {
	// HandleError is invoked in case of an error occurring in a job.
	//
	// Context is descended from the one used to start the River client that
	// worked the job.
	HandleError(ctx context.Context, job *rivertype.JobRow, err error) *ErrorHandlerResult

	// HandlePanic is invoked in case of a panic occurring in a job.
	//
	// Context is descended from the one used to start the River client that
	// worked the job.
	HandlePanic(ctx context.Context, job *rivertype.JobRow, panicVal any, trace string) *ErrorHandlerResult
}

type ErrorHandlerResult struct {
	// SetCancelled can be set to true to fail the job immediately and
	// permanently. By default it'll continue to follow the configured retry
	// schedule.
	SetCancelled bool
}

// Error used in CancelFunc in cases where the job was not cancelled for
// purposes of resource cleanup. Should never be user visible.
var errExecutorDefaultCancel = errors.New("context cancelled as executor finished")

type contextKey string

// ContextKeyClaimed is the context key for what identifies the attempt being
// worked, as of when its job was claimed.
const ContextKeyClaimed contextKey = "river_claimed"

// ClaimedFromWorkContext returns what identifies the attempt being worked in the
// context, or nil if there's none. Unlike the row given to a worker, it's never
// changed, such as by a hook that refreshes the row. It's also in the context
// given to error handlers.
func ClaimedFromWorkContext(ctx context.Context) *rivertype.JobRow {
	claimed, _ := ctx.Value(ContextKeyClaimed).(*rivertype.JobRow)
	return claimed
}

// ContextKeyMetadataUpdates is the context key for the metadata updates map
// stored in the context. It's exposed from this internal package solely so
// that it can be used in tests for JobCompleteTx.
const ContextKeyMetadataUpdates contextKey = "river_metadata_updates"

// MetadataUpdatesFromWorkContext returns the metadata updates stored in the
// work context, if any.
//
// When run on a non-work context, it returns nil, false.
func MetadataUpdatesFromWorkContext(ctx context.Context) (map[string]any, bool) {
	metadataUpdates := ctx.Value(ContextKeyMetadataUpdates)
	if metadataUpdates == nil {
		return nil, false
	}
	typedMetadataUpdates, ok := metadataUpdates.(map[string]any)
	if !ok {
		return nil, false
	}
	return typedMetadataUpdates, true
}

// NextSnoozeCount returns the snooze count recorded on a job that's snoozed
// again: its metadata's current integer `snoozes` value plus one, starting at
// one when absent. Invalid values are read leniently; their exact coercion is
// not part of the cross-language protocol.
func NextSnoozeCount(metadata []byte) int64 {
	return gjson.GetBytes(metadata, "snoozes").Int() + 1
}

type jobExecutorResult struct {
	Err                error
	JobArgsUnmarshaled bool
	MetadataUpdates    map[string]any
	NextRetry          time.Time
	PanicTrace         string
	PanicVal           any
}

// ErrorStr returns an appropriate string to persist to the database based on
// the type of internal failure (i.e. error or panic). Panics if called on a
// non-errored result.
func (r *jobExecutorResult) ErrorStr() string {
	switch {
	case r.Err != nil:
		return r.Err.Error()
	case r.PanicVal != nil:
		return fmt.Sprintf("%v", r.PanicVal)
	}

	panic("ErrorStr should not be called on non-errored result")
}

type JobExecutor struct {
	baseservice.BaseService

	CancelFunc               context.CancelCauseFunc
	ClientJobTimeout         time.Duration
	Completer                jobcompleter.JobCompleter
	ClientRetryPolicy        ClientRetryPolicy
	DefaultClientRetryPolicy ClientRetryPolicy
	ErrorHandler             ErrorHandler
	PluginLookupByJob        *pluginlookup.JobPluginLookup
	PluginLookupGlobal       *pluginlookup.PluginLookup
	JobRow                   *rivertype.JobRow

	// JobRowDecodeErr is set for a locked job whose row couldn't be fully
	// decoded, in which case JobRow contains only the fields that could be.
	// The job isn't worked. Instead, its attempt fails with an error
	// describing the decode failure, and it's retried or discarded like any
	// other failed attempt.
	JobRowDecodeErr error

	ProducerCallbacks struct {
		JobDone func(jobRow *rivertype.JobRow)
		Stuck   func(ctx context.Context, jobRow *rivertype.JobRow)
		Unstuck func()
	}
	SchedulerInterval      time.Duration
	StuckThresholdOverride time.Duration
	WorkerMiddleware       []rivertype.WorkerMiddleware
	WorkUnit               workunit.WorkUnit

	// Meant to be used from within the job executor only.
	cancelled   atomic.Bool                 // set by Cancel
	claimed     *rivertype.JobRow           // identifies the job's attempt; see copyClaimed
	claimedByID map[int64]*rivertype.JobRow // like claimed, for all jobs in a multi-job result
	slotClosed  atomic.Bool
	start       time.Time
	stats       *jobstats.JobStatistics // initialized by the executor, and handed off to completer
}

// TryCloseSlot marks this executor's producer slot as closed. A closed slot
// means the producer has already stopped counting this executor against its
// active worker capacity, although the executor goroutine may still be running.
// It returns true only the first time the slot is closed.
func (e *JobExecutor) TryCloseSlot() bool {
	return e.slotClosed.CompareAndSwap(false, true)
}

// Cancel cancels the job's context because of a remote cancellation request.
// Only the first call has an effect, so callers that find the same request again
// while the job is finishing don't log it each time.
func (e *JobExecutor) Cancel(ctx context.Context) {
	if !e.cancelled.CompareAndSwap(false, true) {
		return
	}
	e.Logger.WarnContext(ctx, e.Name+": job cancelled remotely", slog.Int64("job_id", e.JobRow.ID))
	e.CancelFunc(rivertype.ErrJobCancelledRemotely)
}

func (e *JobExecutor) Execute(ctx context.Context) {
	// Ensure that the context is cancelled no matter what, or it will leak:
	defer e.CancelFunc(errExecutorDefaultCancel)

	e.claimed = copyClaimed(e.JobRow)
	e.claimedByID = nil
	e.start = e.Time.Now()
	e.stats = &jobstats.JobStatistics{
		QueueWaitDuration: e.start.Sub(e.JobRow.ScheduledAt),
	}

	res := e.execute(ctx)
	e.reportResults(ctx, res)
	e.ProducerCallbacks.JobDone(e.JobRow)
}

// copyClaimed copies what identifies the attempt that a job was claimed for, and
// its number of attempts in case a worker clears its row.
// Workers, middleware, hooks, error handlers, and retry policies can change the
// rows they're given, for example by refreshing them from the database while a
// later attempt is running, so none of them are given the copy.
func copyClaimed(jobRow *rivertype.JobRow) *rivertype.JobRow {
	claimed := &rivertype.JobRow{ID: jobRow.ID, Attempt: jobRow.Attempt, MaxAttempts: jobRow.MaxAttempts}
	if jobRow.AttemptedAt != nil {
		claimed.AttemptedAt = new(*jobRow.AttemptedAt)
	}
	return claimed
}

// claimedFor returns the copy made of a job by copyClaimed.
func (e *JobExecutor) claimedFor(jobRow *rivertype.JobRow) *rivertype.JobRow {
	if jobRow == e.JobRow || jobRow.ID == e.claimed.ID {
		return e.claimed
	}
	if claimed, ok := e.claimedByID[jobRow.ID]; ok {
		return claimed
	}
	return copyClaimed(jobRow)
}

// trackClaimedJobs copies what identifies the attempts of other jobs that were
// worked along with the executor's own. They only become known when a multi-job
// error is returned, so this must run before anything else is given the error.
func (e *JobExecutor) trackClaimedJobs(err error) {
	multiJobErrors, ok := err.(withJobsAndErrorsByID)
	if !ok {
		return
	}

	jobRows := multiJobErrors.Jobs()
	if e.claimedByID == nil {
		e.claimedByID = make(map[int64]*rivertype.JobRow, len(jobRows))
	}
	for _, jobRow := range jobRows {
		if _, ok := e.claimedByID[jobRow.ID]; !ok {
			e.claimedByID[jobRow.ID] = copyClaimed(jobRow)
		}
	}
}

func (e *JobExecutor) reportResults(ctx context.Context, res *jobExecutorResult) {
	if multiJobErrors, ok := res.Err.(withJobsAndErrorsByID); ok {
		e.reportMultiJobResults(ctx, res, multiJobErrors)
		return
	}

	if res.Err != nil && errors.Is(context.Cause(ctx), rivertype.ErrJobCancelledRemotely) {
		res.Err = context.Cause(ctx)
	}
	e.reportResult(ctx, e.JobRow, res)
}

func (e *JobExecutor) reportMultiJobResults(ctx context.Context, res *jobExecutorResult, multiJobErrors withJobsAndErrorsByID) {
	e.trackClaimedJobs(res.Err) // in case the error came from middleware

	cancelCause := context.Cause(ctx)
	remotelyCancelled := errors.Is(cancelCause, rivertype.ErrJobCancelledRemotely)
	if remotelyCancelled {
		leaderRes := *res
		leaderRes.Err = cancelCause
		e.reportResult(ctx, e.JobRow, &leaderRes)
	}

	errorsByID := multiJobErrors.ErrorsByID()
	for _, jobRow := range multiJobErrors.Jobs() {
		claimed := e.claimedFor(jobRow) // a hook may have cleared the row's ID
		if remotelyCancelled && claimed == e.claimed {
			continue
		}

		jobSpecificRes := *res
		jobSpecificRes.Err = errorsByID[claimed.ID]
		jobSpecificRes.MetadataUpdates = maps.Clone(res.MetadataUpdates) // a snooze adds its job's own count
		e.reportResult(ctx, jobRow, &jobSpecificRes)
	}
}

// Executes the job, handling a panic if necessary (and various other error
// conditions). The named return value is so that we can still return a value in
// case of a panic.
//
//nolint:nonamedreturns
func (e *JobExecutor) execute(ctx context.Context) (res *jobExecutorResult) {
	metadataUpdates := make(map[string]any)
	ctx = context.WithValue(ctx, ContextKeyMetadataUpdates, metadataUpdates)
	ctx = context.WithValue(ctx, ContextKeyClaimed, e.claimed)
	jobArgsUnmarshaled := false

	defer func() {
		if recovery := recover(); recovery != nil {
			e.Logger.ErrorContext(ctx, e.Name+": panic recovery; possible bug with Worker",
				slog.Int64("job_id", e.JobRow.ID),
				slog.String("kind", e.JobRow.Kind),
				slog.String("panic_val", fmt.Sprintf("%v", recovery)),
			)

			res = &jobExecutorResult{
				JobArgsUnmarshaled: jobArgsUnmarshaled,
				MetadataUpdates:    metadataUpdates,
				// Skip the first 4 frames which are:
				//
				// 1. The `runtime.Callers` function.
				// 2. The `captureStackTraceSkipFrames` function.
				// 3. The current recovery defer function.
				// 4. The `JobExecutor.execute` method working the job.
				PanicTrace: captureStackTraceSkipFrames(4),
				PanicVal:   recovery,
			}
		}
		e.stats.RunDuration = e.Time.Now().Sub(e.start)
	}()

	if e.JobRowDecodeErr != nil {
		e.Logger.ErrorContext(ctx, e.Name+": Job row couldn't be decoded; failing attempt without working it",
			slog.String("error", e.JobRowDecodeErr.Error()),
			slog.Int64("job_id", e.JobRow.ID),
			slog.String("kind", e.JobRow.Kind),
		)
		return &jobExecutorResult{Err: fmt.Errorf("job row couldn't be decoded: %w", e.JobRowDecodeErr), MetadataUpdates: metadataUpdates}
	}

	if e.WorkUnit == nil {
		e.Logger.ErrorContext(ctx, e.Name+": Unhandled job kind",
			slog.String("kind", e.JobRow.Kind),
			slog.Int64("job_id", e.JobRow.ID),
		)
		return &jobExecutorResult{Err: &rivertype.UnknownJobKindError{Kind: e.JobRow.Kind}, MetadataUpdates: metadataUpdates}
	}
	pluginLookupByJob := e.WorkUnit.PluginLookup(e.PluginLookupByJob)

	doInner := execution.Func(func(ctx context.Context) error {
		{
			for _, hook := range append(
				e.PluginLookupGlobal.ByKind(pluginlookup.PluginKindHookWorkBegin),
				pluginLookupByJob.ByKind(pluginlookup.PluginKindHookWorkBegin)...,
			) {
				if err := hook.(rivertype.HookWorkBegin).WorkBegin(ctx, e.JobRow); err != nil { //nolint:forcetypeassert
					return err
				}
			}
		}

		if err := e.WorkUnit.UnmarshalJob(); err != nil {
			return err
		}
		jobArgsUnmarshaled = true

		jobTimeout := cmp.Or(e.WorkUnit.Timeout(), e.ClientJobTimeout)

		if jobTimeout > 0 {
			var timeoutCancel context.CancelFunc
			ctx, timeoutCancel = context.WithTimeout(ctx, jobTimeout)
			defer timeoutCancel()

			watchStuckCancel := e.watchStuck(ctx, jobTimeout)
			defer watchStuckCancel()
		}

		err := e.WorkUnit.Work(ctx)
		e.trackClaimedJobs(err)

		{
			for _, hook := range append(
				e.PluginLookupGlobal.ByKind(pluginlookup.PluginKindHookWorkEnd),
				pluginLookupByJob.ByKind(pluginlookup.PluginKindHookWorkEnd)...,
			) {
				err = hook.(rivertype.HookWorkEnd).WorkEnd(ctx, e.JobRow, err) //nolint:forcetypeassert
				e.trackClaimedJobs(err)
			}
		}

		return err
	})

	pluginMiddleware := make([]rivertype.Middleware, 0,
		len(e.PluginLookupGlobal.ByKind(pluginlookup.PluginKindMiddlewareWorker))+
			len(pluginLookupByJob.ByKind(pluginlookup.PluginKindMiddlewareWorker)),
	)
	for _, plugin := range e.PluginLookupGlobal.ByKind(pluginlookup.PluginKindMiddlewareWorker) {
		pluginMiddleware = append(pluginMiddleware, plugin.(rivertype.Middleware)) //nolint:forcetypeassert
	}
	for _, plugin := range pluginLookupByJob.ByKind(pluginlookup.PluginKindMiddlewareWorker) {
		pluginMiddleware = append(pluginMiddleware, plugin.(rivertype.Middleware)) //nolint:forcetypeassert
	}

	executeFunc := execution.MiddlewareChain(
		pluginMiddleware,
		e.WorkUnit.Middleware(),
		doInner,
		e.JobRow,
	)

	return &jobExecutorResult{
		Err:                executeFunc(ctx),
		JobArgsUnmarshaled: jobArgsUnmarshaled,
		MetadataUpdates:    metadataUpdates,
	}
}

// Watches for jobs that may have become stuck. i.e. They've run longer than
// their job timeout (plus a small margin) and don't appear to be responding to
// context cancellation (unfortunately, quite an easy error to make in Go).
//
// Producers use stuck-job notifications for periodic stats and optional user
// handlers.
func (e *JobExecutor) watchStuck(ctx context.Context, jobTimeout time.Duration) context.CancelFunc {
	// We add a WithoutCancel here so that this inner goroutine becomes
	// immune to all context cancellations _except_ the one where it's
	// cancelled because we leave JobExecutor.execute.
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))

	go func() {
		const stuckThresholdDefault = 5 * time.Second

		select {
		case <-ctx.Done():
			// context cancelled as we leave JobExecutor.execute

		case <-time.After(jobTimeout + cmp.Or(e.StuckThresholdOverride, stuckThresholdDefault)):
			e.ProducerCallbacks.Stuck(ctx, e.JobRow)

			e.Logger.WarnContext(ctx, e.Name+": Job appears to be stuck",
				slog.Int64("job_id", e.JobRow.ID),
				slog.String("kind", e.JobRow.Kind),
				slog.Duration("timeout", jobTimeout),
			)

			// context cancelled as we leave JobExecutor.execute
			<-ctx.Done()

			// In case the executor ever becomes unstuck, inform the
			// producer. However, if we got all the way here there's a good
			// chance this will never happen (the worker is really stuck and
			// will never return).
			defer e.ProducerCallbacks.Unstuck()

			defer func() {
				e.Logger.InfoContext(ctx, e.Name+": Job became unstuck",
					slog.Duration("duration", time.Since(e.start)),
					slog.Int64("job_id", e.JobRow.ID),
					slog.String("kind", e.JobRow.Kind),
				)
			}()
		}
	}()

	return cancel
}

func (e *JobExecutor) invokeErrorHandler(ctx context.Context, jobRow *rivertype.JobRow, res *jobExecutorResult) bool {
	invokeAndHandlePanic := func(funcName string, errorHandler func() *ErrorHandlerResult) *ErrorHandlerResult {
		defer func() {
			if panicVal := recover(); panicVal != nil {
				e.Logger.ErrorContext(ctx, e.Name+": ErrorHandler invocation panicked",
					slog.String("function_name", funcName),
					slog.String("panic_val", fmt.Sprintf("%v", panicVal)),
				)
			}
		}()

		return errorHandler()
	}

	var errorHandlerRes *ErrorHandlerResult
	switch {
	case res.Err != nil:
		errorHandlerRes = invokeAndHandlePanic("HandleError", func() *ErrorHandlerResult {
			return e.ErrorHandler.HandleError(ctx, jobRow, res.Err)
		})

	case res.PanicVal != nil:
		errorHandlerRes = invokeAndHandlePanic("HandlePanic", func() *ErrorHandlerResult {
			return e.ErrorHandler.HandlePanic(ctx, jobRow, res.PanicVal, res.PanicTrace)
		})
	}

	return errorHandlerRes != nil && errorHandlerRes.SetCancelled
}

func (e *JobExecutor) reportResult(ctx context.Context, jobRow *rivertype.JobRow, res *jobExecutorResult) {
	var (
		claimed   = e.claimedFor(jobRow)
		snoozeErr *rivertype.JobSnoozeError
	)
	ctx = context.WithValue(ctx, ContextKeyClaimed, claimed) // for error handlers

	marshalMetadataUpdates := func(metadataUpdates map[string]any) ([]byte, error) {
		if len(metadataUpdates) == 0 {
			return nil, nil
		}

		metadataUpdatesBytes, err := json.Marshal(metadataUpdates)
		if err != nil {
			return nil, err
		}

		return metadataUpdatesBytes, nil
	}

	if res.Err != nil && errors.As(res.Err, &snoozeErr) {
		e.Logger.DebugContext(ctx, e.Name+": Job snoozed",
			slog.Int64("job_id", jobRow.ID),
			slog.String("job_kind", jobRow.Kind),
			slog.Duration("duration", snoozeErr.Duration),
		)
		nextAttemptScheduledAt := e.Time.Now().Add(snoozeErr.Duration)

		if res.MetadataUpdates == nil {
			res.MetadataUpdates = make(map[string]any)
		}
		// Set snooze count in the metadata map before marshaling so we avoid
		// rewriting a potentially large encoded metadata payload.
		res.MetadataUpdates["snoozes"] = NextSnoozeCount(jobRow.Metadata)

		metadataUpdatesBytes, err := marshalMetadataUpdates(res.MetadataUpdates)
		if err != nil {
			e.Logger.ErrorContext(ctx, e.Name+": Failed to marshal metadata updates", slog.String("error", err.Error()))
			return
		}

		// Normally, snoozed jobs are set `scheduled` for the future and it's the
		// scheduler's job to set them back to `available` so they can be reworked.
		// Just as with retryable jobs, this isn't friendly for short snooze times
		// so we instead make the job immediately `available` if the snooze time is
		// smaller than the scheduler's run interval.
		var params *riverdriver.JobSetStateIfRunningParams
		if nextAttemptScheduledAt.Sub(e.Time.Now()) <= e.SchedulerInterval {
			params = riverdriver.JobSetStateSnoozedAvailable(claimed.ID, nextAttemptScheduledAt, claimed.Attempt-1, metadataUpdatesBytes)
		} else {
			params = riverdriver.JobSetStateSnoozed(claimed.ID, nextAttemptScheduledAt, claimed.Attempt-1, metadataUpdatesBytes)
		}
		if err := e.Completer.JobSetStateIfRunning(ctx, e.stats, params.ForAttemptOf(claimed)); err != nil {
			e.Logger.ErrorContext(ctx, e.Name+": Error snoozing job",
				slog.Int64("job_id", jobRow.ID),
			)
		}
		return
	}

	metadataUpdatesBytes, err := marshalMetadataUpdates(res.MetadataUpdates)
	if err != nil {
		e.Logger.ErrorContext(ctx, e.Name+": Failed to marshal metadata updates", slog.String("error", err.Error()))
		return
	}

	if res.Err != nil || res.PanicVal != nil {
		e.reportError(ctx, jobRow, claimed, res, metadataUpdatesBytes)
		return
	}

	if err := e.Completer.JobSetStateIfRunning(ctx, e.stats, riverdriver.JobSetStateCompleted(claimed.ID, e.Time.Now(), metadataUpdatesBytes).ForAttemptOf(claimed)); err != nil {
		e.Logger.ErrorContext(ctx, e.Name+": Error completing job",
			slog.String("err", err.Error()),
			slog.Int64("job_id", jobRow.ID),
		)
		return
	}
}

func (e *JobExecutor) reportError(ctx context.Context, jobRow, claimed *rivertype.JobRow, res *jobExecutorResult, metadataUpdates []byte) {
	var (
		cancelJob bool
		cancelErr *rivertype.JobCancelError

		// Workers and error handlers can change the number of attempts, so it's
		// read whenever it's needed.
		maxAttempts = func() int { return cmp.Or(jobRow.MaxAttempts, claimed.MaxAttempts) }
	)
	softStopped := isSoftStopCancelError(ctx, res.Err)

	logAttrs := []any{
		slog.String("error", res.ErrorStr()),
		slog.Int64("job_id", jobRow.ID),
		slog.String("job_kind", jobRow.Kind),
	}

	switch {
	case errors.As(res.Err, &cancelErr):
		cancelJob = true
		e.Logger.DebugContext(ctx, e.Name+": Job cancelled explicitly", logAttrs...)
	case softStopped:
		e.Logger.InfoContext(ctx, e.Name+": Job stopped due to client shutdown; retrying", logAttrs...)
	case res.Err != nil:
		if claimed.Attempt >= maxAttempts() {
			e.Logger.InfoContext(ctx, e.Name+": Job errored", logAttrs...)
		} else {
			e.Logger.InfoContext(ctx, e.Name+": Job errored; retrying", logAttrs...)
		}
	case res.PanicVal != nil:
		e.Logger.InfoContext(ctx, e.Name+": Job panicked", logAttrs...)
	}

	if e.ErrorHandler != nil && !cancelJob && !softStopped {
		// Error handlers also have an opportunity to cancel the job.
		cancelJob = e.invokeErrorHandler(ctx, jobRow, res)
	}

	now := e.Time.Now()

	if softStopped {
		params := riverdriver.JobSetStateInterrupted(claimed.ID, now, max(claimed.Attempt-1, 0), metadataUpdates)
		if err := e.Completer.JobSetStateIfRunning(ctx, e.stats, params.ForAttemptOf(claimed)); err != nil {
			e.Logger.ErrorContext(ctx, e.Name+": Failed to make soft-stopped job available", logAttrs...)
		}
		return
	}

	attemptErr := rivertype.AttemptError{
		At:      e.start,
		Attempt: claimed.Attempt,
		Error:   res.ErrorStr(),
		Trace:   res.PanicTrace,
	}

	errData, err := json.Marshal(attemptErr)
	if err != nil {
		e.Logger.ErrorContext(ctx, e.Name+": Failed to marshal attempt error", logAttrs...)
		return
	}

	if cancelJob {
		if err := e.Completer.JobSetStateIfRunning(ctx, e.stats, riverdriver.JobSetStateCancelled(claimed.ID, now, errData, metadataUpdates).ForAttemptOf(claimed)); err != nil {
			e.Logger.ErrorContext(ctx, e.Name+": Failed to cancel job and report error", logAttrs...)
		}
		return
	}

	if claimed.Attempt >= maxAttempts() {
		if err := e.Completer.JobSetStateIfRunning(ctx, e.stats, riverdriver.JobSetStateDiscarded(claimed.ID, now, errData, metadataUpdates).ForAttemptOf(claimed)); err != nil {
			e.Logger.ErrorContext(ctx, e.Name+": Failed to discard job and report error", logAttrs...)
		}
		return
	}

	var workUnit workunit.WorkUnit
	if res.JobArgsUnmarshaled {
		workUnit = e.WorkUnit
	}
	nextRetryScheduledAt := NextRetry(ctx, &e.BaseService, workUnit, e.ClientRetryPolicy, e.DefaultClientRetryPolicy, jobRow)
	if nextRetryScheduledAt.Before(now) {
		e.Logger.WarnContext(ctx,
			e.Name+": Retry policy returned invalid next retry before current time; using default retry policy instead",
			slog.Int("error_count", len(jobRow.Errors)+1),
			slog.Time("next_retry_scheduled_at", nextRetryScheduledAt),
			slog.Time("now", now),
		)
		nextRetryScheduledAt = e.DefaultClientRetryPolicy.NextRetry(jobRow)
	}

	// Normally, errored jobs are set `retryable` for the future and it's the
	// scheduler's job to set them back to `available` so they can be reworked.
	// This isn't friendly for smaller retry times though because it means that
	// effectively no retry time smaller than the scheduler's run interval is
	// respected. Here, we offset that with a branch that makes jobs immediately
	// `available` if their retry was smaller than the scheduler's run interval.
	var params *riverdriver.JobSetStateIfRunningParams
	if nextRetryScheduledAt.Sub(e.Time.Now()) <= e.SchedulerInterval {
		params = riverdriver.JobSetStateErrorAvailable(claimed.ID, nextRetryScheduledAt, errData, metadataUpdates)
	} else {
		params = riverdriver.JobSetStateErrorRetryable(claimed.ID, nextRetryScheduledAt, errData, metadataUpdates)
	}
	if err := e.Completer.JobSetStateIfRunning(ctx, e.stats, params.ForAttemptOf(claimed)); err != nil {
		e.Logger.ErrorContext(ctx, e.Name+": Failed to report error for job", logAttrs...)
	}
}

// isSoftStopCancelError reports whether a worker returned because the client
// was stopping and cancelled its job context. The context cause distinguishes
// client stop cancellation from ordinary worker cancellation or timeouts.
func isSoftStopCancelError(ctx context.Context, err error) bool {
	return err != nil &&
		errors.Is(context.Cause(ctx), rivercommon.ErrStop) &&
		(errors.Is(err, context.Canceled) || errors.Is(err, rivercommon.ErrStop))
}

type withJobsAndErrorsByID interface {
	ErrorsByID() map[int64]error
	Jobs() []*rivertype.JobRow
}

// captureStackTrace returns a formatted stack trace string starting after
// skipping the specified number of frames. The skip parameter should be
// adjusted so that frames you want to hide (like the ones generated by the
// tracing functions themselves) are excluded.
func captureStackTraceSkipFrames(skip int) string {
	// Allocate room for up to 100 callers; adjust as needed.
	pcs := make([]uintptr, 100)
	// Skip the specified number of frames.
	n := runtime.Callers(skip, pcs)
	frames := runtime.CallersFrames(pcs[:n])

	var stackTraceSB strings.Builder
	for {
		frame, more := frames.Next()
		fmt.Fprintf(&stackTraceSB, "%s\n\t%s:%d\n", frame.Function, frame.File, frame.Line)
		if !more {
			break
		}
	}
	return stackTraceSB.String()
}
