package river

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/internal/jobcompleter"
	"github.com/riverqueue/river/internal/jobexecutor"
	"github.com/riverqueue/river/internal/notifier"
	"github.com/riverqueue/river/internal/pluginlookup"
	"github.com/riverqueue/river/internal/rivercommon"
	"github.com/riverqueue/river/internal/riverinternaltest"
	"github.com/riverqueue/river/internal/riverinternaltest/sharedtx"
	"github.com/riverqueue/river/internal/util/chanutil"
	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivershared/baseservice"
	"github.com/riverqueue/river/rivershared/riverpilot"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivershared/startstoptest"
	"github.com/riverqueue/river/rivershared/testfactory"
	"github.com/riverqueue/river/rivershared/testsignal"
	"github.com/riverqueue/river/rivershared/util/randutil"
	"github.com/riverqueue/river/rivershared/util/testutil"
	"github.com/riverqueue/river/rivertype"
)

const testClientID = "test-client-id"

// afterJobGetAvailablePilot calls a hook after delegating JobGetAvailable to
// the wrapped pilot.
type afterJobGetAvailablePilot struct {
	riverpilot.Pilot

	afterJobGetAvailableFunc func(res *riverdriver.JobGetAvailableResult, err error)
}

func (p *afterJobGetAvailablePilot) JobGetAvailable(
	ctx context.Context,
	exec riverdriver.Executor,
	state riverpilot.ProducerState,
	params *riverdriver.JobGetAvailableParams,
) (*riverdriver.JobGetAvailableResult, error) {
	res, err := p.Pilot.JobGetAvailable(ctx, exec, state, params)
	if p.afterJobGetAvailableFunc != nil {
		p.afterJobGetAvailableFunc(res, err)
	}
	return res, err
}

// overlappingAttemptsWorker lets only a job's first attempt time out quickly.
type overlappingAttemptsWorker[T JobArgs] struct {
	WorkerDefaults[T]

	firstAttemptTimeout time.Duration
	work                func(ctx context.Context, job *Job[T]) error
}

func (w *overlappingAttemptsWorker[T]) Timeout(job *Job[T]) time.Duration {
	if job.Attempt == 1 {
		return w.firstAttemptTimeout
	}
	return time.Minute
}

func (w *overlappingAttemptsWorker[T]) Work(ctx context.Context, job *Job[T]) error {
	return w.work(ctx, job)
}

// beforeJobGetAvailablePilot calls a hook before delegating JobGetAvailable to
// the wrapped pilot.
type beforeJobGetAvailablePilot struct {
	riverpilot.Pilot

	beforeJobGetAvailableFunc func(params *riverdriver.JobGetAvailableParams)
}

func (p *beforeJobGetAvailablePilot) JobGetAvailable(
	ctx context.Context,
	exec riverdriver.Executor,
	state riverpilot.ProducerState,
	params *riverdriver.JobGetAvailableParams,
) (*riverdriver.JobGetAvailableResult, error) {
	if p.beforeJobGetAvailableFunc != nil {
		p.beforeJobGetAvailableFunc(params)
	}

	return p.Pilot.JobGetAvailable(ctx, exec, state, params)
}

// jobGetCancelRequestedFuncExecutor replaces JobGetCancelRequested on the
// wrapped executor.
type jobGetCancelRequestedFuncExecutor struct {
	riverdriver.Executor

	jobGetCancelRequestedFunc func(params *riverdriver.JobGetCancelRequestedParams) ([]int64, error)
}

func (e *jobGetCancelRequestedFuncExecutor) JobGetCancelRequested(ctx context.Context, params *riverdriver.JobGetCancelRequestedParams) ([]int64, error) {
	return e.jobGetCancelRequestedFunc(params)
}

// queueGetFuncExecutor replaces QueueGet on the wrapped executor.
type queueGetFuncExecutor struct {
	riverdriver.Executor

	queueGetFunc func(context.Context, *riverdriver.QueueGetParams) (*rivertype.Queue, error)
}

func (e *queueGetFuncExecutor) QueueGet(ctx context.Context, params *riverdriver.QueueGetParams) (*rivertype.Queue, error) {
	return e.queueGetFunc(ctx, params)
}

// undecodableKindPilot reports locked jobs of one kind as undecodable. Postgres'
// column types don't allow a job row that can't be decoded, so this simulates
// one.
type undecodableKindPilot struct {
	riverpilot.Pilot

	kind string
}

func (p *undecodableKindPilot) JobGetAvailable(
	ctx context.Context,
	exec riverdriver.Executor,
	state riverpilot.ProducerState,
	params *riverdriver.JobGetAvailableParams,
) (*riverdriver.JobGetAvailableResult, error) {
	res, err := p.Pilot.JobGetAvailable(ctx, exec, state, params)
	if err != nil {
		return nil, err
	}

	for _, job := range res.Jobs {
		if job.Kind == p.kind {
			if res.DecodeErrors == nil {
				res.DecodeErrors = make(map[int64]error)
			}
			res.DecodeErrors[job.ID] = errors.New("fake decode error")
		}
	}

	return res, nil
}

func TestProducer_MetricEmitHook(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	type testBundle struct {
		archetype *baseservice.Archetype
		config    *Config
		exec      riverdriver.Executor
		metrics   chan *rivertype.HookMetricEmitParams
		producer  *producer
		queue     string
		schema    string
	}

	setup := func(t *testing.T) *testBundle {
		t.Helper()

		var (
			archetype  = riversharedtest.BaseServiceArchetype(t)
			driver     = riverpgxv5.New(riversharedtest.DBPool(ctx, t))
			exec       = driver.GetExecutor()
			jobUpdates = make(chan []jobcompleter.CompleterJobUpdated, 10)
			metrics    = make(chan *rivertype.HookMetricEmitParams, 10)
			pilot      = &riverpilot.StandardPilot{}
			queueName  = "test_producer_metric_hook"
			schema     = riverdbtest.TestSchema(ctx, t, driver, nil)
		)

		t.Cleanup(riverinternaltest.DiscardContinuously(jobUpdates))

		completer := jobcompleter.NewInlineCompleter(archetype, schema, exec, pilot, jobUpdates)
		t.Cleanup(completer.Stop)

		metricHook := HookMetricEmitFunc(func(ctx context.Context, params *rivertype.HookMetricEmitParams) {
			paramsCopy := *params
			metrics <- &paramsCopy
		})
		pluginLookup := pluginlookup.NewPluginLookup([]any{metricHook})

		producer := newProducer(archetype, exec, pilot, &producerConfig{
			ClientID:                     testClientID,
			Completer:                    completer,
			ErrorHandler:                 newTestErrorHandler(),
			FetchCooldown:                FetchCooldownDefault,
			FetchPollInterval:            50 * time.Millisecond,
			JobTimeout:                   JobTimeoutDefault,
			MaxWorkers:                   1_000,
			PluginLookupByJob:            pluginlookup.NewJobPluginLookup(nil),
			PluginLookupGlobal:           pluginLookup,
			Queue:                        queueName,
			QueuePollInterval:            queuePollIntervalDefault,
			QueueReportInterval:          queueReportIntervalDefault,
			RetryPolicy:                  &DefaultClientRetryPolicy{},
			SchedulerInterval:            riverinternaltest.SchedulerShortInterval,
			Schema:                       schema,
			StaleProducerRetentionPeriod: time.Minute,
			Workers:                      NewWorkers(),
		})

		return &testBundle{
			archetype: archetype,
			config:    newTestConfig(t, schema),
			exec:      exec,
			metrics:   metrics,
			producer:  producer,
			queue:     queueName,
			schema:    schema,
		}
	}

	t.Run("EmitsMetricsForFetch", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)

		scheduledAt := time.Now().UTC().Add(-time.Second)
		insertParams := make([]*riverdriver.JobInsertFastParams, 2)
		for i := range insertParams {
			params, err := insertParamsFromConfigArgsAndOptions(bundle.archetype, bundle.config, noOpArgs{}, &InsertOpts{
				Queue: bundle.queue,
			})
			require.NoError(t, err)
			params.ScheduledAt = &scheduledAt
			insertParams[i] = (*riverdriver.JobInsertFastParams)(params)
		}

		_, err := bundle.exec.JobInsertFastMany(ctx, &riverdriver.JobInsertFastManyParams{
			Jobs:   insertParams,
			Schema: bundle.schema,
		})
		require.NoError(t, err)

		fetchResultCh := make(chan producerFetchResult, 1)
		bundle.producer.dispatchWork(ctx, 2, fetchResultCh)

		fetchResult := riversharedtest.WaitOrTimeout(t, fetchResultCh)
		require.NoError(t, fetchResult.err)
		require.Len(t, fetchResult.jobs, 2)
		require.Len(t, bundle.producer.metricEmitHooks, 1)

		metricsByName := make(map[rivertype.MetricName]rivertype.Metric)
		for _, metric := range riversharedtest.WaitOrTimeoutN(t, bundle.metrics, 2) {
			metricsByName[metric.Metric.Name()] = metric.Metric
		}

		durationMetric, durationMetricFound := metricsByName[rivertype.MetricNameJobGetAvailableDuration].(*rivertype.JobGetAvailableDurationMetric)
		require.True(t, durationMetricFound)
		require.Equal(t, bundle.queue, durationMetric.Queue)
		require.GreaterOrEqual(t, durationMetric.Duration, time.Duration(0))

		countMetric, countMetricFound := metricsByName[rivertype.MetricNameJobGetAvailableCount].(*rivertype.JobGetAvailableCountMetric)
		require.True(t, countMetricFound)
		require.Equal(t, bundle.queue, countMetric.Queue)
		require.Equal(t, 2, countMetric.Count)
	})

	t.Run("EmitsMetricsForFetchWithDecodeErrors", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)

		goodJob := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Queue: new(bundle.queue), Schema: bundle.schema})
		badJob := testfactory.Job(ctx, t, bundle.exec, &testfactory.JobOpts{Kind: new("undecodable"), Queue: new(bundle.queue), Schema: bundle.schema})
		bundle.producer.pilot = &undecodableKindPilot{Pilot: bundle.producer.pilot, kind: badJob.Kind}

		fetchResultCh := make(chan producerFetchResult, 1)
		bundle.producer.dispatchWork(ctx, 2, fetchResultCh)

		fetchResult := riversharedtest.WaitOrTimeout(t, fetchResultCh)
		require.NoError(t, fetchResult.err)
		require.Len(t, fetchResult.jobs, 2)
		require.ElementsMatch(t, []int64{goodJob.ID, badJob.ID}, []int64{fetchResult.jobs[0].ID, fetchResult.jobs[1].ID})
		require.Len(t, fetchResult.decodeErrors, 1)
		require.EqualError(t, fetchResult.decodeErrors[badJob.ID], "fake decode error")

		var countMetric *rivertype.JobGetAvailableCountMetric
		for _, metric := range riversharedtest.WaitOrTimeoutN(t, bundle.metrics, 2) {
			if count, ok := metric.Metric.(*rivertype.JobGetAvailableCountMetric); ok {
				countMetric = count
			}
		}
		require.NotNil(t, countMetric)
		require.Equal(t, 2, countMetric.Count)
	})

	t.Run("SkipsMetricsWhenNoFetchAttempted", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)

		fetchResultCh := make(chan producerFetchResult, 1)
		bundle.producer.dispatchWork(ctx, 0, fetchResultCh)

		fetchResult := riversharedtest.WaitOrTimeout(t, fetchResultCh)
		require.NoError(t, fetchResult.err)
		require.Empty(t, fetchResult.jobs)
		require.Len(t, bundle.producer.metricEmitHooks, 1)
		require.Empty(t, bundle.metrics)
	})
}

func TestProducer_PollOnly(t *testing.T) {
	t.Parallel()

	testProducer(t, func(ctx context.Context, t *testing.T) (*producer, chan []jobcompleter.CompleterJobUpdated) {
		t.Helper()

		var (
			archetype = riversharedtest.BaseServiceArchetype(t)
			driver    = riverpgxv5.New(nil)
			pilot     = &riverpilot.StandardPilot{}
			queueName = fmt.Sprintf("test-producer-poll-only-%05d", randutil.IntBetween(1, 100_000))
			tx        = riverdbtest.TestTxPgx(ctx, t)
		)

		// Wrap with a shared transaction because the producer fetching jobs may
		// conflict with jobs being inserted in test cases.
		tx = sharedtx.NewSharedTx(tx)

		var (
			exec       = driver.UnwrapExecutor(tx)
			jobUpdates = make(chan []jobcompleter.CompleterJobUpdated, 10)
		)

		completer := jobcompleter.NewInlineCompleter(archetype, "", exec, &riverpilot.StandardPilot{}, jobUpdates)
		{
			require.NoError(t, completer.Start(ctx))
			t.Cleanup(completer.Stop)
		}

		return newProducer(archetype, exec, pilot, &producerConfig{
			ClientID:                     testClientID,
			Completer:                    completer,
			ErrorHandler:                 newTestErrorHandler(),
			FetchCooldown:                FetchCooldownDefault,
			FetchPollInterval:            50 * time.Millisecond, // more aggressive than normal because we have no notifier
			PluginLookupByJob:            pluginlookup.NewJobPluginLookup(nil),
			PluginLookupGlobal:           pluginlookup.NewPluginLookup(nil),
			JobTimeout:                   JobTimeoutDefault,
			MaxWorkers:                   1_000,
			Notifier:                     nil, // no notifier
			Queue:                        queueName,
			QueuePollInterval:            queuePollIntervalDefault,
			QueueReportInterval:          queueReportIntervalDefault,
			RetryPolicy:                  &DefaultClientRetryPolicy{},
			SchedulerInterval:            riverinternaltest.SchedulerShortInterval,
			Schema:                       "",
			StaleProducerRetentionPeriod: time.Minute,
			Workers:                      NewWorkers(),
		}), jobUpdates
	})
}

type fetchTimingPilot struct {
	riverpilot.Pilot

	fetched testsignal.TestSignal[time.Time]
}

func (p *fetchTimingPilot) JobGetAvailable(context.Context, riverdriver.Executor, riverpilot.ProducerState, *riverdriver.JobGetAvailableParams) (*riverdriver.JobGetAvailableResult, error) {
	p.fetched.Signal(time.Now())
	return &riverdriver.JobGetAvailableResult{}, nil
}

func TestProducer_StoppedWithReadyFetchLimiter(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	pilot := &fetchTimingPilot{}
	pilot.fetched.Init(t)
	// The initial wake primes the limiter. Both the
	// wake and cancellation are ready, so exercise both select outcomes.
	for range 32 {
		prod := baseservice.Init(riversharedtest.BaseServiceArchetype(t), &producer{
			config:       &producerConfig{MaxWorkers: 1},
			fetchLimiter: chanutil.NewDebouncedChan(ctx, time.Hour, true),
			pilot:        pilot,
		})
		prod.fetchAndRunLoop(ctx, t.Context())
	}
	pilot.fetched.RequireEmpty()
}

func TestProducer_WithNotifier(t *testing.T) {
	t.Parallel()

	testProducer(t, func(ctx context.Context, t *testing.T) (*producer, chan []jobcompleter.CompleterJobUpdated) {
		t.Helper()

		var (
			archetype  = riversharedtest.BaseServiceArchetype(t)
			dbPool     = riversharedtest.DBPool(ctx, t)
			driver     = riverpgxv5.New(dbPool)
			exec       = driver.GetExecutor()
			jobUpdates = make(chan []jobcompleter.CompleterJobUpdated, 10)
			schema     = riverdbtest.TestSchema(ctx, t, driver, nil)
			listener   = driver.GetListener(&riverdriver.GetListenenerParams{Schema: schema})
			pilot      = &riverpilot.StandardPilot{}
			queueName  = fmt.Sprintf("test-producer-with-notifier-%05d", randutil.IntBetween(1, 100_000))
		)

		completer := jobcompleter.NewInlineCompleter(archetype, schema, exec, &riverpilot.StandardPilot{}, jobUpdates)
		{
			require.NoError(t, completer.Start(ctx))
			t.Cleanup(completer.Stop)
		}

		notifier := notifier.New(archetype, listener)
		{
			require.NoError(t, notifier.Start(ctx))
			t.Cleanup(notifier.Stop)
		}

		return newProducer(archetype, exec, pilot, &producerConfig{
			ClientID:                     testClientID,
			Completer:                    completer,
			ErrorHandler:                 newTestErrorHandler(),
			FetchCooldown:                FetchCooldownDefault,
			FetchPollInterval:            50 * time.Millisecond, // more aggressive than normal so in case we miss the event, tests still pass quickly
			PluginLookupByJob:            pluginlookup.NewJobPluginLookup(nil),
			PluginLookupGlobal:           pluginlookup.NewPluginLookup(nil),
			JobTimeout:                   JobTimeoutDefault,
			MaxWorkers:                   1_000,
			Notifier:                     notifier,
			Queue:                        queueName,
			QueuePollInterval:            queuePollIntervalDefault,
			QueueReportInterval:          queueReportIntervalDefault,
			RetryPolicy:                  &DefaultClientRetryPolicy{},
			SchedulerInterval:            riverinternaltest.SchedulerShortInterval,
			Schema:                       schema,
			StaleProducerRetentionPeriod: time.Minute,
			Workers:                      NewWorkers(),
		}), jobUpdates
	})
}

func testProducer(t *testing.T, makeProducer func(ctx context.Context, t *testing.T) (*producer, chan []jobcompleter.CompleterJobUpdated)) {
	t.Helper()

	ctx := context.Background()

	type testBundle struct {
		archetype       *baseservice.Archetype
		completer       jobcompleter.JobCompleter
		config          *Config
		exec            riverdriver.Executor
		jobUpdates      chan jobcompleter.CompleterJobUpdated
		queue           string
		timeBeforeStart time.Time
		workers         *Workers
	}

	setup := func(t *testing.T) (*producer, *testBundle) {
		t.Helper()

		timeBeforeStart := time.Now().UTC()

		producer, jobUpdates := makeProducer(ctx, t)
		producer.testSignals.Init(t)
		config := newTestConfig(t, producer.config.Schema)

		jobUpdatesFlattened := make(chan jobcompleter.CompleterJobUpdated, 10)
		go func() {
			for updates := range jobUpdates {
				for _, update := range updates {
					jobUpdatesFlattened <- update
				}
			}
		}()

		return producer, &testBundle{
			archetype:       &producer.Archetype,
			completer:       producer.completer,
			config:          config,
			exec:            producer.exec,
			jobUpdates:      jobUpdatesFlattened,
			queue:           producer.config.Queue,
			timeBeforeStart: timeBeforeStart,
			workers:         producer.workers,
		}
	}

	mustInsert := func(ctx context.Context, t *testing.T, producer *producer, bundle *testBundle, args JobArgs) {
		t.Helper()

		insertParams, err := insertParamsFromConfigArgsAndOptions(bundle.archetype, bundle.config, args, &InsertOpts{
			Queue: bundle.queue,
		})
		require.NoError(t, err)
		if insertParams.ScheduledAt == nil {
			// Without this, newly inserted jobs will pick up a scheduled_at time
			// that's the current Go time at the time of insertion. If the test is
			// using a transaction, this will be after the `now()` time in the
			// transaction that gets used by default in `JobGetAvailable`, so new jobs
			// won't be visible.
			//
			// To work around this, set all inserted jobs to a time before the start
			// of the test to ensure they're visible.
			insertParams.ScheduledAt = &bundle.timeBeforeStart
		}

		_, err = bundle.exec.JobInsertFastMany(ctx, &riverdriver.JobInsertFastManyParams{
			Jobs:   []*riverdriver.JobInsertFastParams{(*riverdriver.JobInsertFastParams)(insertParams)},
			Schema: producer.config.Schema,
		})
		require.NoError(t, err)
	}

	startProducer := func(t *testing.T, fetchCtx, workCtx context.Context, producer *producer) {
		t.Helper()

		require.NoError(t, producer.StartWorkContext(fetchCtx, workCtx))
		t.Cleanup(producer.Stop)
	}

	t.Run("NoOp", func(t *testing.T) {
		t.Parallel()

		producer, _ := setup(t)

		startProducer(t, ctx, ctx, producer)
	})

	t.Run("SimpleJob", func(t *testing.T) {
		t.Parallel()

		producer, bundle := setup(t)
		AddWorker(bundle.workers, &noOpWorker{})

		mustInsert(ctx, t, producer, bundle, &noOpArgs{})

		startProducer(t, ctx, ctx, producer)

		update := riversharedtest.WaitOrTimeout(t, bundle.jobUpdates)
		require.Equal(t, rivertype.JobStateCompleted, update.Job.State)
	})

	t.Run("RegistersQueueStatus", func(t *testing.T) {
		t.Parallel()

		producer, bundle := setup(t)
		producer.config.QueueReportInterval = 50 * time.Millisecond

		now := producer.Time.StubNow(time.Now().UTC())

		startProducer(t, ctx, ctx, producer)

		queue, err := bundle.exec.QueueGet(ctx, &riverdriver.QueueGetParams{
			Name:   producer.config.Queue,
			Schema: producer.config.Schema,
		})
		require.NoError(t, err)
		require.WithinDuration(t, now, queue.CreatedAt, time.Microsecond)
		require.Equal(t, []byte("{}"), queue.Metadata)
		require.Equal(t, producer.config.Queue, queue.Name)
		require.WithinDuration(t, now, queue.UpdatedAt, time.Microsecond)
		require.Equal(t, queue.CreatedAt, queue.UpdatedAt)

		// Queue status should be updated quickly:
		producer.testSignals.ReportedQueueStatus.WaitOrTimeout()
	})

	t.Run("UnknownJobKind", func(t *testing.T) {
		t.Parallel()

		producer, bundle := setup(t)
		AddWorker(bundle.workers, &noOpWorker{})

		type JobArgs struct {
			testutil.JobArgsReflectKind[JobArgs]
		}

		mustInsert(ctx, t, producer, bundle, &noOpArgs{})
		mustInsert(ctx, t, producer, bundle, &JobArgs{}) // not registered

		startProducer(t, ctx, ctx, producer)

		updates := riversharedtest.WaitOrTimeoutN(t, bundle.jobUpdates, 2)

		// Print updated jobs for debugging.
		for _, update := range updates {
			t.Logf("Job: %+v", update.Job)
		}

		// Order jobs come back in is not guaranteed, which is why this is
		// written somewhat strangely.
		findJob := func(kind string) *rivertype.JobRow {
			index := slices.IndexFunc(updates, func(u jobcompleter.CompleterJobUpdated) bool { return u.Job.Kind == kind })
			require.NotEqualf(t, -1, index, "Job update not found for kind: %s", kind)
			return updates[index].Job
		}

		{
			job := findJob((&JobArgs{}).Kind())
			require.Equal(t, rivertype.JobStateRetryable, job.State)
			require.Equal(t, (&UnknownJobKindError{Kind: (&JobArgs{}).Kind()}).Error(), job.Errors[0].Error)
		}
		{
			job := findJob((&noOpArgs{}).Kind())
			require.Equal(t, rivertype.JobStateCompleted, job.State)
		}
	})

	t.Run("CancellationPolling", func(t *testing.T) {
		t.Parallel()

		for _, state := range []string{"Paused", "Running", "Stopping"} {
			t.Run(state, func(t *testing.T) {
				t.Parallel()

				producer, bundle := setup(t)
				producer.config.FetchPollInterval = time.Hour
				producer.config.MaxWorkers = 1

				// Each mode polls on its own interval. The other one is too long
				// for the test to pass if it's used instead.
				if producer.config.Notifier == nil {
					producer.config.NotificationPollInterval = time.Hour
					producer.config.QueuePollInterval = 20 * time.Millisecond
				} else {
					producer.config.NotificationPollInterval = 20 * time.Millisecond
					producer.config.QueuePollInterval = time.Hour
				}
				if state == "Stopping" {
					// A client stops its notifier as soon as it stops fetching.
					producer.config.NotificationPollInterval = time.Hour
					producer.config.QueuePollInterval = 20 * time.Millisecond
				}

				var jobStarted testsignal.TestSignal[int64]
				var workerErr testsignal.TestSignal[error]
				jobStarted.Init(t)
				workerErr.Init(t)

				type JobArgs struct {
					testutil.JobArgsReflectKind[JobArgs]
				}
				AddWorker(bundle.workers, WorkFunc(func(ctx context.Context, job *Job[JobArgs]) error {
					jobStarted.Signal(job.ID)
					<-ctx.Done()
					workerErr.Signal(context.Cause(ctx))
					return ctx.Err()
				}))

				fetchCtx, fetchCancel := context.WithCancel(ctx)
				defer fetchCancel()
				workCtx, workCancel := context.WithCancel(ctx)
				defer workCancel()

				mustInsert(ctx, t, producer, bundle, &JobArgs{})
				startProducer(t, fetchCtx, workCtx, producer)
				jobID := jobStarted.WaitOrTimeout()
				require.Positive(t, jobID)

				switch state {
				case "Paused":
					require.NoError(t, bundle.exec.QueuePause(ctx, &riverdriver.QueuePauseParams{
						Name:   producer.config.Queue,
						Schema: producer.config.Schema,
					}))
					if producer.config.Notifier != nil {
						// Only Client.QueuePause sends a notification.
						producer.TriggerQueueControlEvent(&controlEventPayload{Action: controlActionPause, Queue: producer.config.Queue})
					}
					producer.testSignals.Paused.WaitOrTimeout()
				case "Stopping":
					fetchCancel()
					if producer.config.Notifier != nil {
						producer.config.Notifier.Stop()
					}
					producer.testSignals.ExecutorShutdownStarted.WaitOrTimeout()
				}

				// Request cancellation the way JobCancel does, but without a
				// notification, as if it was lost while the notifier was
				// reconnecting. Only polling can find it. No more jobs can be
				// fetched in any of these states.
				_, err := bundle.exec.JobUpdate(ctx, &riverdriver.JobUpdateParams{
					ID:              jobID,
					Metadata:        fmt.Appendf(nil, `{"cancel_attempted_at":%q}`, time.Now().UTC().Format(time.RFC3339Nano)),
					MetadataDoMerge: true,
					Schema:          producer.config.Schema,
				})
				require.NoError(t, err)
				require.ErrorIs(t, workerErr.WaitOrTimeout(), rivertype.ErrJobCancelledRemotely)
				update := riversharedtest.WaitOrTimeout(t, bundle.jobUpdates)
				require.Equal(t, rivertype.JobStateCancelled, update.Job.State)
			})
		}
	})

	// Notifications sent while the notifier reconnects are lost, so the first
	// poll after it listens again doesn't wait for the fallback interval.
	t.Run("CancellationPollingAfterReconnect", func(t *testing.T) {
		t.Parallel()

		producer, bundle := setup(t)
		if producer.config.Notifier == nil {
			t.Skip("requires a notifier")
		}
		producer.config.NotificationPollInterval = time.Hour
		producer.config.QueuePollInterval = 50 * time.Millisecond

		var (
			pollSessions   []int64 // the notifier's session at each poll
			pollSessionsMu sync.Mutex
		)
		numPolls := func(session int64) int {
			pollSessionsMu.Lock()
			defer pollSessionsMu.Unlock()
			return len(slices.DeleteFunc(slices.Clone(pollSessions), func(s int64) bool { return s != session }))
		}
		producer.exec = &jobGetCancelRequestedFuncExecutor{
			Executor: producer.exec,
			jobGetCancelRequestedFunc: func(params *riverdriver.JobGetCancelRequestedParams) ([]int64, error) {
				pollSessionsMu.Lock()
				defer pollSessionsMu.Unlock()
				pollSessions = append(pollSessions, producer.config.Notifier.ListeningSession())
				return nil, nil
			},
		}

		var (
			jobStarted testsignal.TestSignal[int64]
			release    = make(chan struct{})
		)
		jobStarted.Init(t)

		type JobArgs struct {
			testutil.JobArgsReflectKind[JobArgs]
		}
		AddWorker(bundle.workers, WorkFunc(func(ctx context.Context, job *Job[JobArgs]) error {
			jobStarted.Signal(job.ID)
			<-release
			return nil
		}))

		waitForListening := func() int64 {
			t.Helper()
			require.Eventually(t, func() bool { return producer.config.Notifier.ListeningSession() != 0 }, 10*time.Second, time.Millisecond)
			return producer.config.Notifier.ListeningSession()
		}

		session := waitForListening()
		mustInsert(ctx, t, producer, bundle, &JobArgs{})
		startProducer(t, ctx, ctx, producer)
		t.Cleanup(func() { close(release) })
		jobStarted.WaitOrTimeout()

		// It polls at most once, in case the job started before the notifier
		// listened. After that, only the fallback polls.
		time.Sleep(5 * producer.config.QueuePollInterval)
		require.LessOrEqual(t, numPolls(session), 1)

		producer.config.Notifier.Stop()
		require.NoError(t, producer.config.Notifier.Start(ctx))
		session = waitForListening()
		require.Eventually(t, func() bool { return numPolls(session) > 0 }, 10*time.Second, time.Millisecond)

		// It stops again after that. Listening can start right as it polls, in
		// which case it polls once more.
		time.Sleep(5 * producer.config.QueuePollInterval)
		require.LessOrEqual(t, numPolls(session), 2)
	})

	// A claim can take so long that the poll after the notifier listens again
	// doesn't see its jobs yet, although their cancellations were lost.
	t.Run("CancellationPollingAfterReconnectDuringClaim", func(t *testing.T) {
		t.Parallel()

		producer, bundle := setup(t)
		if producer.config.Notifier == nil {
			t.Skip("requires a notifier")
		}
		producer.config.NotificationPollInterval = time.Hour
		producer.config.QueuePollInterval = 20 * time.Millisecond

		waitForListening := func() {
			t.Helper()
			require.Eventually(t, func() bool { return producer.config.Notifier.ListeningSession() != 0 }, 10*time.Second, time.Millisecond)
		}
		waitForListening()

		var (
			claimed     = make(chan struct{})
			release     = make(chan struct{})
			releaseOnce = sync.OnceFunc(func() { close(release) })
		)
		producer.pilot = &afterJobGetAvailablePilot{
			Pilot: producer.pilot,
			afterJobGetAvailableFunc: func(res *riverdriver.JobGetAvailableResult, err error) {
				if err == nil && len(res.Jobs) > 0 {
					close(claimed)
					<-release
				}
			},
		}

		var jobCancelled testsignal.TestSignal[int64]
		jobCancelled.Init(t)

		type JobArgs struct {
			testutil.JobArgsReflectKind[JobArgs]
		}
		AddWorker(bundle.workers, WorkFunc(func(ctx context.Context, job *Job[JobArgs]) error {
			<-ctx.Done()
			jobCancelled.Signal(job.ID)
			return ctx.Err()
		}))

		// Cancellation doesn't notify the producer, as if that had been lost.
		mustInsert(ctx, t, producer, bundle, &JobArgs{})
		startProducer(t, ctx, ctx, producer)
		t.Cleanup(releaseOnce) // before the producer stops, which waits for the claim
		riversharedtest.WaitOrTimeout(t, claimed)

		producer.config.Notifier.Stop()
		jobs, err := bundle.exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{Kind: []string{(JobArgs{}).Kind()}, Schema: producer.config.Schema})
		require.NoError(t, err)
		require.Len(t, jobs, 1)
		_, err = bundle.exec.JobUpdateFull(ctx, &riverdriver.JobUpdateFullParams{
			ID:               jobs[0].ID,
			MetadataDoUpdate: true,
			Metadata:         []byte(`{"cancel_attempted_at":"2026-01-02T03:04:05Z"}`),
			Schema:           producer.config.Schema,
		})
		require.NoError(t, err)
		require.NoError(t, producer.config.Notifier.Start(ctx))
		waitForListening()

		// Let the poll after the notifier listens again happen first.
		time.Sleep(10 * producer.config.QueuePollInterval)
		releaseOnce()
		require.Equal(t, jobs[0].ID, jobCancelled.WaitOrTimeout())
	})

	// A cancellation request found by polling cancels the attempt that was
	// checked, not a newer one running under the same ID by the time the
	// check returns, like one started after the job was retried.
	t.Run("CancellationPollingCancelsCheckedAttempt", func(t *testing.T) {
		t.Parallel()

		producer, bundle := setup(t)

		var (
			job          = &rivertype.JobRow{ID: 123}
			checkedCause error
			retriedCause error
		)
		checkedExecutor := baseservice.Init(bundle.archetype, &jobexecutor.JobExecutor{
			CancelFunc: func(cause error) { checkedCause = cause },
			JobRow:     job,
		})
		retriedExecutor := baseservice.Init(bundle.archetype, &jobexecutor.JobExecutor{
			CancelFunc: func(cause error) { retriedCause = cause },
			JobRow:     job,
		})
		producer.addActiveJob(job.ID, checkedExecutor)

		producer.exec = &jobGetCancelRequestedFuncExecutor{
			Executor: producer.exec,
			jobGetCancelRequestedFunc: func(params *riverdriver.JobGetCancelRequestedParams) ([]int64, error) {
				require.Equal(t, []int64{job.ID}, params.ID)

				// The checked attempt finishes and a retried one starts.
				producer.activeJobsMu.Lock()
				producer.activeJobs[job.ID] = retriedExecutor
				producer.activeJobsMu.Unlock()

				return []int64{job.ID}, nil
			},
		}

		require.NoError(t, producer.pollForJobCancellationsOnce(ctx))
		require.ErrorIs(t, checkedCause, rivertype.ErrJobCancelledRemotely)
		require.NoError(t, retriedCause)
	})

	// A locked job whose row can't be decoded isn't worked. Its attempt fails
	// with the decode error, and the other jobs locked with it are worked
	// normally.
	t.Run("UndecodableJob", func(t *testing.T) {
		t.Parallel()

		producer, bundle := setup(t)

		type JobArgs struct {
			testutil.JobArgsReflectKind[JobArgs]
		}

		AddWorker(bundle.workers, &noOpWorker{})
		AddWorker(bundle.workers, WorkFunc(func(ctx context.Context, job *Job[JobArgs]) error {
			t.Error("undecodable job shouldn't be worked") // not FailNow because this runs outside the test goroutine
			return nil
		}))

		producer.pilot = &undecodableKindPilot{
			Pilot: producer.pilot,
			kind:  (&JobArgs{}).Kind(),
		}

		mustInsert(ctx, t, producer, bundle, &noOpArgs{})
		mustInsert(ctx, t, producer, bundle, &JobArgs{})
		mustInsert(ctx, t, producer, bundle, &noOpArgs{})

		startProducer(t, ctx, ctx, producer)

		updates := riversharedtest.WaitOrTimeoutN(t, bundle.jobUpdates, 3)

		for _, update := range updates {
			if update.Job.Kind == (&JobArgs{}).Kind() {
				require.Equal(t, rivertype.JobStateRetryable, update.Job.State)
				require.Len(t, update.Job.Errors, 1)
				require.Equal(t, 1, update.Job.Errors[0].Attempt)
				require.Equal(t, "job row couldn't be decoded: fake decode error", update.Job.Errors[0].Error)
				continue
			}

			require.Equal(t, rivertype.JobStateCompleted, update.Job.State)
		}
	})

	t.Run("CancelledWorkContextCancelsJob", func(t *testing.T) {
		t.Parallel()

		producer, bundle := setup(t)

		type JobArgs struct {
			testutil.JobArgsReflectKind[JobArgs]
		}

		AddWorker(bundle.workers, WorkFunc(func(ctx context.Context, job *Job[JobArgs]) error {
			producer.Logger.InfoContext(ctx, "Job started")
			<-ctx.Done()
			producer.Logger.InfoContext(ctx, "Job stopped after context cancelled")
			return ctx.Err()
		}))

		workCtx, workCancel := context.WithCancel(ctx)
		defer workCancel()

		mustInsert(ctx, t, producer, bundle, &JobArgs{})

		startProducer(t, ctx, workCtx, producer)

		workCancel()

		update := riversharedtest.WaitOrTimeout(t, bundle.jobUpdates)
		require.Equal(t, rivertype.JobStateRetryable, update.Job.State)
	})

	t.Run("CancellationWhileFetchResultPendingReachesJob", func(t *testing.T) {
		t.Parallel()

		// Hold a claimed job before the producer receives the fetch result, then
		// process its cancellation while it has no active executor.
		producer, bundle := setup(t)
		producer.config.FetchPollInterval = time.Hour
		producer.testSignals.CancelHandledDuringFetch.Init(t)

		var (
			fetchReturned testsignal.TestSignal[int64]
			releaseFetch  testsignal.TestSignal[struct{}]
			workerErr     testsignal.TestSignal[error]
		)
		fetchReturned.Init(t)
		releaseFetch.Init(t)
		workerErr.Init(t)
		producer.pilot = &afterJobGetAvailablePilot{
			Pilot: producer.pilot,
			afterJobGetAvailableFunc: func(res *riverdriver.JobGetAvailableResult, err error) {
				if err != nil || res == nil || len(res.Jobs) == 0 {
					fetchReturned.Signal(0)
					return
				}
				fetchReturned.Signal(res.Jobs[0].ID)
				<-releaseFetch.WaitC()
			},
		}

		type JobArgs struct {
			testutil.JobArgsReflectKind[JobArgs]
		}
		AddWorker(bundle.workers, WorkFunc(func(ctx context.Context, job *Job[JobArgs]) error {
			workerErr.Signal(ctx.Err())
			return ctx.Err()
		}))
		mustInsert(ctx, t, producer, bundle, &JobArgs{})
		startProducer(t, ctx, ctx, producer)
		t.Cleanup(func() { releaseFetch.Signal(struct{}{}) })

		jobID := fetchReturned.WaitOrTimeout()
		require.Positive(t, jobID)
		jobAfterCancel, err := bundle.exec.JobCancel(ctx, &riverdriver.JobCancelParams{
			ID:                jobID,
			CancelAttemptedAt: time.Now().UTC(),
			ControlTopic:      string(notifier.NotificationTopicControl),
			Schema:            producer.config.Schema,
		})
		require.NoError(t, err)
		require.Equal(t, rivertype.JobStateRunning, jobAfterCancel.State)

		// Send directly to avoid depending on notifier delivery timing.
		producer.cancelCh <- jobID
		require.Equal(t, jobID, producer.testSignals.CancelHandledDuringFetch.WaitOrTimeout())
		releaseFetch.Signal(struct{}{})

		require.ErrorIs(t, workerErr.WaitOrTimeout(), context.Canceled)
		update := riversharedtest.WaitOrTimeout(t, bundle.jobUpdates)
		require.Equal(t, rivertype.JobStateCancelled, update.Job.State)
	})

	t.Run("CancellationWhileFetchResultPendingReachesOverlappingAttempt", func(t *testing.T) {
		t.Parallel()

		// Like above, but an earlier attempt of the job is still running and has
		// an executor. The cancellation is for the attempt that was just claimed.
		producer, bundle := setup(t)
		producer.config.FetchPollInterval = time.Hour
		producer.config.MaxWorkers = 2
		producer.testSignals.CancelHandledDuringFetch.Init(t)

		var (
			fetchReturned testsignal.TestSignal[int]
			releaseFetch  = make(chan struct{})
			releaseFirst  = make(chan struct{})
			started       testsignal.TestSignal[*rivertype.JobRow]
			workerErr     testsignal.TestSignal[error]
		)
		fetchReturned.Init(t)
		started.Init(t)
		workerErr.Init(t)
		producer.pilot = &afterJobGetAvailablePilot{
			Pilot: producer.pilot,
			afterJobGetAvailableFunc: func(res *riverdriver.JobGetAvailableResult, err error) {
				if err != nil || res == nil || len(res.Jobs) == 0 || res.Jobs[0].Attempt != 2 {
					return
				}
				fetchReturned.Signal(res.Jobs[0].Attempt)
				<-releaseFetch
			},
		}

		type JobArgs struct {
			testutil.JobArgsReflectKind[JobArgs]
		}
		AddWorker(bundle.workers, WorkFunc(func(ctx context.Context, job *Job[JobArgs]) error {
			if job.Attempt == 1 {
				started.Signal(job.JobRow)
				<-releaseFirst
				return nil
			}
			workerErr.Signal(ctx.Err())
			return ctx.Err()
		}))
		mustInsert(ctx, t, producer, bundle, &JobArgs{})
		startProducer(t, ctx, ctx, producer)
		release := sync.OnceFunc(func() { close(releaseFetch) })
		t.Cleanup(func() {
			release()
			close(releaseFirst)
		})

		job := started.WaitOrTimeout()
		_, err := bundle.exec.JobUpdateFull(ctx, &riverdriver.JobUpdateFullParams{
			ID:            job.ID,
			Schema:        producer.config.Schema,
			State:         rivertype.JobStateAvailable,
			StateDoUpdate: true,
		})
		require.NoError(t, err)
		producer.TriggerJobFetch()
		require.Equal(t, 2, fetchReturned.WaitOrTimeout())

		producer.TriggerQueueControlEvent(&controlEventPayload{Action: controlActionCancel, JobID: job.ID, Queue: producer.config.Queue})
		require.Equal(t, job.ID, producer.testSignals.CancelHandledDuringFetch.WaitOrTimeout())
		release()

		require.ErrorIs(t, workerErr.WaitOrTimeout(), context.Canceled)
	})

	t.Run("CompletesJobWhileFetchingNewOnes", func(t *testing.T) {
		t.Parallel()

		// Exercise the case where a job finishes while the producer is fetching
		// more jobs. One of two worker slots is occupied, so the next fetch
		// computes a limit of one before the test holds it pending.
		// Completing the active job must be processed without waiting for the
		// fetch, reopening both slots before the fetched job occupies one.
		// Two more jobs verify that the producer refills a slot whether it
		// opens during the fetch or after dispatch.
		//
		// The test also reads capacity throughout these active-job changes,
		// exercising the shared-state boundary so the race detector can catch
		// unsynchronized access.

		producer, bundle := setup(t)
		producer.config.FetchCooldown = time.Millisecond
		producer.config.FetchPollInterval = time.Hour
		producer.config.MaxWorkers = 2

		const numJobs = 4

		type JobArgs struct {
			testutil.JobArgsReflectKind[JobArgs]

			JobIndex int `json:"job_index"`
		}

		capacityReadCtx, stopCapacityRead := context.WithCancel(ctx)

		var (
			capacityChanged    = make(chan int)
			capacityReadDone   = make(chan struct{})
			fetchCount         atomic.Int32
			jobStarted         = make(chan int, numJobs)
			releaseJob         = make([]chan struct{}, numJobs)
			secondFetchStarted = make(chan int, 1)
			thirdFetchStarted  = make(chan int, 1)
			unblockSecondFetch = make(chan struct{}, 1)
			unblockThirdFetch  = make(chan struct{}, 1)
		)

		for jobIndex := range numJobs {
			releaseJob[jobIndex] = make(chan struct{}, 1)
		}

		AddWorker(bundle.workers, WorkFunc(func(ctx context.Context, job *Job[JobArgs]) error {
			jobIndex := job.Args.JobIndex
			if jobIndex < 0 || jobIndex >= numJobs {
				return fmt.Errorf("unexpected job index: %d", jobIndex)
			}

			jobStarted <- jobIndex
			<-releaseJob[jobIndex]
			return nil
		}))

		producer.pilot = &beforeJobGetAvailablePilot{
			Pilot: producer.pilot,
			beforeJobGetAvailableFunc: func(params *riverdriver.JobGetAvailableParams) {
				switch fetchCount.Add(1) {
				case 2:
					secondFetchStarted <- params.MaxToLock
					<-unblockSecondFetch
				case 3:
					thirdFetchStarted <- params.MaxToLock
					<-unblockThirdFetch
				}
			},
		}

		mustInsert(ctx, t, producer, bundle, &JobArgs{JobIndex: 0})

		startProducer(t, ctx, ctx, producer)
		t.Cleanup(func() {
			for _, release := range releaseJob {
				close(release)
			}
			close(unblockSecondFetch)
			close(unblockThirdFetch)
			stopCapacityRead()
		})

		require.Equal(t, 0, riversharedtest.WaitOrTimeout(t, jobStarted))

		mustInsert(ctx, t, producer, bundle, &JobArgs{JobIndex: 1})
		mustInsert(ctx, t, producer, bundle, &JobArgs{JobIndex: 2})
		mustInsert(ctx, t, producer, bundle, &JobArgs{JobIndex: 3})
		producer.TriggerJobFetch()

		secondFetchLimit := riversharedtest.WaitOrTimeout(t, secondFetchStarted)
		require.Equal(t, 1, secondFetchLimit)

		go func() {
			defer close(capacityReadDone)

			lastCapacity := -1
			for {
				capacity := producer.maxJobsToFetch()
				if capacity != lastCapacity {
					select {
					case capacityChanged <- capacity:
						lastCapacity = capacity
					case <-capacityReadCtx.Done():
						return
					}
				}

				select {
				case <-capacityReadCtx.Done():
					return
				default:
				}
			}
		}()
		t.Cleanup(func() {
			stopCapacityRead()
			riversharedtest.WaitOrTimeout(t, capacityReadDone)
		})

		// Keep reading maxJobsToFetch between transitions so reads can overlap
		// active-job changes. Wait for each observed transition before causing
		// the next.
		waitForCapacity := func(expected int) {
			t.Helper()

			require.Equal(t, expected, riversharedtest.WaitOrTimeout(t, capacityChanged))
			require.Equal(t, producer.config.MaxWorkers-expected, int(producer.numJobsActive.Load()))
			require.Equal(t, expected, producer.maxJobsToFetch())
		}

		// The second fetch is blocked with a limit of one while job 0 occupies a
		// slot. Complete job 0 and verify that the producer processes its result,
		// reopening both slots before the fetch resumes.
		waitForCapacity(1)
		releaseJob[0] <- struct{}{}

		waitForCapacity(2)
		unblockSecondFetch <- struct{}{}

		// The fetch keeps its original limit of one, so it starts only job 1.
		// Keep that job running so its completion can't trigger another fetch
		// and hide a missed wakeup when job 0 finished during the fetch.
		require.Equal(t, 1, riversharedtest.WaitOrTimeout(t, jobStarted))
		waitForCapacity(1)

		require.Equal(t, 1, riversharedtest.WaitOrTimeout(t, thirdFetchStarted))
		unblockThirdFetch <- struct{}{}

		// Both slots should be occupied before either remaining job finishes.
		require.Equal(t, 2, riversharedtest.WaitOrTimeout(t, jobStarted))
		waitForCapacity(0)
		stopCapacityRead()
		riversharedtest.WaitOrTimeout(t, capacityReadDone)

		// With no free slots after the third fetch, the next completion
		// must trigger a fetch for the last job.
		releaseJob[1] <- struct{}{}
		require.Equal(t, 3, riversharedtest.WaitOrTimeout(t, jobStarted))
		releaseJob[2] <- struct{}{}
		releaseJob[3] <- struct{}{}
		updates := riversharedtest.WaitOrTimeoutN(t, bundle.jobUpdates, numJobs)
		for _, update := range updates {
			require.Equal(t, rivertype.JobStateCompleted, update.Job.State)
		}
	})

	t.Run("MaxWorkers", func(t *testing.T) {
		t.Parallel()

		const (
			maxWorkers = 5
			numJobs    = 10
		)

		producer, bundle := setup(t)
		producer.config.MaxWorkers = maxWorkers

		type JobArgs struct {
			testutil.JobArgsReflectKind[JobArgs]
		}

		unpauseWorkers := make(chan struct{})
		defer close(unpauseWorkers)

		AddWorker(bundle.workers, WorkFunc(func(ctx context.Context, job *Job[JobArgs]) error {
			t.Logf("Job paused")
			<-unpauseWorkers
			t.Logf("Job unpaused")
			return ctx.Err()
		}))

		for range numJobs {
			mustInsert(ctx, t, producer, bundle, &JobArgs{})
		}

		startProducer(t, ctx, ctx, producer)

		producer.testSignals.StartedExecutors.WaitOrTimeout()

		// Jobs are still paused as we fetch updated job states.
		updatedJobs, err := bundle.exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
			Kind:   []string{(&JobArgs{}).Kind()},
			Schema: producer.config.Schema,
		})
		require.NoError(t, err)

		jobStateCounts := make(map[rivertype.JobState]int)

		for _, updatedJob := range updatedJobs {
			jobStateCounts[updatedJob.State]++
		}

		require.Equal(t, maxWorkers, jobStateCounts[rivertype.JobStateRunning])
		require.Equal(t, numJobs-maxWorkers, jobStateCounts[rivertype.JobStateAvailable])

		require.Equal(t, maxWorkers, int(producer.numJobsActive.Load()))
		require.Zero(t, producer.maxJobsToFetch()) // zero because all slots are occupied
	})

	t.Run("JobStuckHandler", func(t *testing.T) {
		t.Parallel()

		producer, bundle := setup(t)
		producer.config.JobTimeout = 10 * time.Millisecond
		producer.config.JobStuckThreshold = time.Millisecond
		producer.config.MaxWorkers = 2
		producer.jobTimeout = producer.config.JobTimeout

		type JobArgs struct {
			testutil.JobArgsReflectKind[JobArgs]

			Num int `json:"num"`
		}

		releaseJobs := make(chan struct{})
		defer close(releaseJobs)

		handlerParamsCh := make(chan JobStuckHandlerParams, 2)
		producer.config.JobStuckHandler = func(ctx context.Context, params JobStuckHandlerParams) JobStuckHandlerResult {
			handlerParamsCh <- params
			return JobStuckHandlerResult{}
		}

		AddWorker(bundle.workers, WorkFunc(func(ctx context.Context, job *Job[JobArgs]) error {
			<-releaseJobs
			return nil
		}))

		mustInsert(ctx, t, producer, bundle, &JobArgs{Num: 1})
		mustInsert(ctx, t, producer, bundle, &JobArgs{Num: 2})

		startProducer(t, ctx, ctx, producer)

		handlerParams := riversharedtest.WaitOrTimeoutN(t, handlerParamsCh, 2)
		require.ElementsMatch(t, []int{1, 2}, []int{handlerParams[0].TotalStuckJobs, handlerParams[1].TotalStuckJobs})
		for _, params := range handlerParams {
			require.NotZero(t, params.ID)
			require.Equal(t, (&JobArgs{}).Kind(), params.Kind)
			require.Equal(t, producer.config.Queue, params.Queue)
		}
	})

	t.Run("JobStuckHandlerOpensExecutorSlot", func(t *testing.T) {
		t.Parallel()

		producer, bundle := setup(t)
		producer.config.JobTimeout = 20 * time.Millisecond
		producer.config.JobStuckThreshold = time.Millisecond
		producer.config.MaxWorkers = 1
		producer.jobTimeout = producer.config.JobTimeout

		type JobArgs struct {
			testutil.JobArgsReflectKind[JobArgs]

			Num int `json:"num"`
		}

		handlerParamsCh := make(chan JobStuckHandlerParams, 2)
		producer.config.JobStuckHandler = func(ctx context.Context, params JobStuckHandlerParams) JobStuckHandlerResult {
			handlerParamsCh <- params

			// Only replace the first stuck job. The second job may also pass the
			// short test timeout before the assertion runs on a busy machine, but
			// it should continue occupying its executor slot in that case.
			return JobStuckHandlerResult{AddWorkerSlot: params.TotalStuckJobs == 1}
		}

		var (
			firstStarted  = make(chan struct{})
			releaseJobs   = make(chan struct{})
			secondStarted = make(chan struct{})
		)
		defer close(releaseJobs)

		AddWorker(bundle.workers, WorkFunc(func(ctx context.Context, job *Job[JobArgs]) error {
			switch job.Args.Num {
			case 1:
				close(firstStarted)
			case 2:
				close(secondStarted)
			default:
				require.FailNow(t, "unexpected job num", "num=%d", job.Args.Num)
			}

			<-releaseJobs
			return nil
		}))

		mustInsert(ctx, t, producer, bundle, &JobArgs{Num: 1})
		mustInsert(ctx, t, producer, bundle, &JobArgs{Num: 2})

		startProducer(t, ctx, ctx, producer)

		riversharedtest.WaitOrTimeout(t, firstStarted)

		handlerParams := riversharedtest.WaitOrTimeout(t, handlerParamsCh)
		require.Equal(t, 1, handlerParams.TotalStuckJobs)

		riversharedtest.WaitOrTimeout(t, secondStarted)
		require.Equal(t, int32(1), producer.numJobsActive.Load())
	})

	// A job can start again while an earlier attempt of it is still running, such
	// as when it ignored its timeout and was rescued. The end of the earlier
	// attempt must not affect how the later one is tracked.
	t.Run("OverlappingAttempts", func(t *testing.T) {
		t.Parallel()

		for _, addWorkerSlot := range []bool{false, true} {
			t.Run(fmt.Sprintf("AddWorkerSlot=%t", addWorkerSlot), func(t *testing.T) {
				t.Parallel()

				producer, bundle := setup(t)
				producer.config.MaxWorkers = 2

				type JobArgs struct {
					testutil.JobArgsReflectKind[JobArgs]
				}

				var (
					cancelled    testsignal.TestSignal[error]
					releaseFirst = make(chan struct{})
					started      testsignal.TestSignal[*rivertype.JobRow]
				)
				cancelled.Init(t)
				started.Init(t)
				release := sync.OnceFunc(func() { close(releaseFirst) })

				if addWorkerSlot {
					producer.config.JobStuckThreshold = time.Millisecond
					producer.config.JobStuckHandler = func(ctx context.Context, params JobStuckHandlerParams) JobStuckHandlerResult {
						return JobStuckHandlerResult{AddWorkerSlot: true}
					}
				}

				AddWorker(bundle.workers, &overlappingAttemptsWorker[JobArgs]{
					firstAttemptTimeout: 20 * time.Millisecond,
					work: func(ctx context.Context, job *Job[JobArgs]) error {
						started.Signal(job.JobRow)
						if job.Attempt == 1 {
							<-releaseFirst
							return nil
						}

						<-ctx.Done()
						cancelled.Signal(context.Cause(ctx))
						return nil
					},
				})

				mustInsert(ctx, t, producer, bundle, &JobArgs{})

				startProducer(t, ctx, ctx, producer)
				t.Cleanup(release) // before the producer stops, which waits for the worker

				waitForActive := func(expected int32) {
					t.Helper()
					require.Eventually(t, func() bool { return producer.numJobsActive.Load() == expected }, 10*time.Second, time.Millisecond)
				}

				job := started.WaitOrTimeout()
				if addWorkerSlot {
					waitForActive(0)
				}

				_, err := bundle.exec.JobUpdateFull(ctx, &riverdriver.JobUpdateFullParams{
					ID:            job.ID,
					Schema:        producer.config.Schema,
					State:         rivertype.JobStateAvailable,
					StateDoUpdate: true,
				})
				require.NoError(t, err)
				producer.TriggerJobFetch()

				require.Equal(t, 2, started.WaitOrTimeout().Attempt)

				release()
				require.Eventually(t, func() bool { return producer.numJobsRan.Load() == 1 }, 10*time.Second, time.Millisecond)
				require.Equal(t, int32(1), producer.numJobsActive.Load())

				producer.cancelCh <- job.ID
				require.ErrorIs(t, cancelled.WaitOrTimeout(), rivertype.ErrJobCancelledRemotely)
				waitForActive(0)
			})
		}
	})

	t.Run("RemovesFinishedJobWithClearedRow", func(t *testing.T) {
		t.Parallel()

		producer, bundle := setup(t)

		type JobArgs struct {
			testutil.JobArgsReflectKind[JobArgs]
		}
		AddWorker(bundle.workers, WorkFunc(func(ctx context.Context, job *Job[JobArgs]) error {
			*job.JobRow = rivertype.JobRow{}
			return nil
		}))
		mustInsert(ctx, t, producer, bundle, &JobArgs{})
		startProducer(t, ctx, ctx, producer)

		require.Eventually(t, func() bool { return producer.numJobsRan.Load() == 1 }, 10*time.Second, time.Millisecond)
		producer.activeJobsMu.Lock()
		defer producer.activeJobsMu.Unlock()
		require.Empty(t, producer.activeJobs)
	})

	t.Run("StartStopStress", func(t *testing.T) {
		t.Parallel()

		producer, _ := setup(t)
		producer.Logger = riversharedtest.LoggerWarn(t) // loop started/stop log is very noisy; suppress
		producer.testSignals = producerTestSignals{}    // deinit so channels don't fill

		startstoptest.Stress(ctx, t, producer)
	})

	t.Run("CancellationBeforeStartDoesNotReachRetriedJob", func(t *testing.T) {
		t.Parallel()

		producer, bundle := setup(t)
		producer.config.FetchPollInterval = time.Hour

		type JobArgs struct {
			testutil.JobArgsReflectKind[JobArgs]
		}
		AddWorker(bundle.workers, WorkFunc(func(ctx context.Context, job *Job[JobArgs]) error {
			return ctx.Err()
		}))
		mustInsert(ctx, t, producer, bundle, &JobArgs{})

		jobs, err := bundle.exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
			Kind:   []string{(JobArgs{}).Kind()},
			Schema: producer.config.Schema,
		})
		require.NoError(t, err)
		require.Len(t, jobs, 1)

		// The job was cancelled and then retried before the producer started.
		// Several make it likely that a fetch could otherwise get ahead of one.
		for range 10 {
			producer.cancelCh <- jobs[0].ID
		}

		startProducer(t, ctx, ctx, producer)
		update := riversharedtest.WaitOrTimeout(t, bundle.jobUpdates)
		require.Equal(t, rivertype.JobStateCompleted, update.Job.State)
	})

	t.Run("TryTriggerQueueControlEvent", func(t *testing.T) {
		t.Parallel()

		producer, _ := setup(t)

		// Cancellations are sent to where a fetch in progress receives them.
		require.True(t, producer.tryTriggerQueueControlEvent(&controlEventPayload{Action: controlActionCancel, JobID: 123}))
		require.Equal(t, int64(123), <-producer.cancelCh)
		require.Empty(t, producer.queueControlCh)

		for range cap(producer.cancelCh) {
			producer.cancelCh <- 123
		}
		require.False(t, producer.tryTriggerQueueControlEvent(&controlEventPayload{Action: controlActionCancel, JobID: 123}))

		for range cap(producer.queueControlCh) {
			require.True(t, producer.tryTriggerQueueControlEvent(&controlEventPayload{Action: controlActionPause}))
		}
		require.False(t, producer.tryTriggerQueueControlEvent(&controlEventPayload{Action: controlActionPause}))
	})

	t.Run("QueuePausedBeforeStart", func(t *testing.T) {
		t.Parallel()

		producer, bundle := setup(t)
		AddWorker(bundle.workers, &noOpWorker{})

		testfactory.Queue(ctx, t, bundle.exec, &testfactory.QueueOpts{
			Name:     new(producer.config.Queue),
			PausedAt: new(time.Now()),
			Schema:   producer.config.Schema,
		})

		mustInsert(ctx, t, producer, bundle, &noOpArgs{})

		startProducer(t, ctx, ctx, producer)

		select {
		case update := <-bundle.jobUpdates:
			t.Fatalf("Unexpected job update: job=%+v stats=%+v", update.Job, update.JobStats)
		case <-time.After(500 * time.Millisecond):
		}
	})

	testQueuePause := func(t *testing.T, pauseAll bool) {
		t.Helper()
		t.Parallel()

		producer, bundle := setup(t)
		producer.config.QueuePollInterval = 50 * time.Millisecond
		AddWorker(bundle.workers, &noOpWorker{})

		mustInsert(ctx, t, producer, bundle, &noOpArgs{})

		startProducer(t, ctx, ctx, producer)

		// First job should be executed immediately while resumed:
		update := riversharedtest.WaitOrTimeout(t, bundle.jobUpdates)
		require.Equal(t, rivertype.JobStateCompleted, update.Job.State)

		// Pause the queue and wait for confirmation:
		queueNameToPause := producer.config.Queue
		if pauseAll {
			queueNameToPause = rivercommon.AllQueuesString
		}
		require.NoError(t, bundle.exec.QueuePause(ctx, &riverdriver.QueuePauseParams{
			Name:   queueNameToPause,
			Schema: producer.config.Schema,
		}))
		if producer.config.Notifier != nil {
			// also emit notification:
			emitQueueNotification(t, ctx, bundle.exec, producer.config.Schema, queueNameToPause, "pause", nil)
		}
		producer.testSignals.Paused.WaitOrTimeout()

		// Job should not be executed while paused:
		mustInsert(ctx, t, producer, bundle, &noOpArgs{})

		select {
		case update := <-bundle.jobUpdates:
			t.Fatalf("Unexpected job update: %+v", update)
		case <-time.After(500 * time.Millisecond):
		}

		// Resume the queue and wait for confirmation:
		require.NoError(t, bundle.exec.QueueResume(ctx, &riverdriver.QueueResumeParams{
			Name:   queueNameToPause,
			Schema: producer.config.Schema,
		}))
		if producer.config.Notifier != nil {
			// also emit notification:
			emitQueueNotification(t, ctx, bundle.exec, producer.config.Schema, queueNameToPause, "resume", nil)
		}
		producer.testSignals.Resumed.WaitOrTimeout()

		// Now the 2nd job should execute:
		update = riversharedtest.WaitOrTimeout(t, bundle.jobUpdates)
		require.Equal(t, rivertype.JobStateCompleted, update.Job.State)
	}

	t.Run("QueuePausedDuringOperation", func(t *testing.T) {
		testQueuePause(t, false)
	})

	t.Run("QueuePausedAndResumedDuringOperationUsing*", func(t *testing.T) {
		testQueuePause(t, true)
	})

	t.Run("QueueDeletedFromRiverQueueTableDuringOperation", func(t *testing.T) {
		t.Parallel()

		producer, bundle := setup(t)
		producer.config.QueuePollInterval = 100 * time.Millisecond
		producer.config.QueueReportInterval = 100 * time.Millisecond
		producer.config.ProducerReportInterval = 100 * time.Millisecond

		startProducer(t, ctx, ctx, producer)
		producer.testSignals.ReportedProducerStatus.WaitOrTimeout()

		// Delete the queue by using a future-dated current time. The delete skips
		// the queue while the producer is reporting its status, so retry it.
		require.Eventually(t, func() bool {
			deletedQueueNames, err := bundle.exec.QueueDeleteExpired(ctx, &riverdriver.QueueDeleteExpiredParams{
				Max:    100,
				Now:    new(time.Now().Add(time.Minute)),
				Schema: producer.config.Schema,
			})
			return err == nil && slices.Contains(deletedQueueNames, producer.config.Queue)
		}, riversharedtest.WaitTimeout(), 10*time.Millisecond)

		producer.testSignals.ReportedQueueStatus.WaitOrTimeout()
		if producer.config.Notifier == nil {
			producer.testSignals.PolledQueueConfig.WaitOrTimeout()
		}
	})

	t.Run("QueueMetadataChangedDuringOperation", func(t *testing.T) {
		t.Parallel()

		producer, bundle := setup(t)
		producer.config.QueuePollInterval = 50 * time.Millisecond

		startProducer(t, ctx, ctx, producer)

		updateMetadata := func(newMetadata []byte) {
			t.Helper()

			_, err := bundle.exec.QueueUpdate(ctx, &riverdriver.QueueUpdateParams{
				Metadata:         newMetadata,
				MetadataDoUpdate: true,
				Name:             producer.config.Queue,
				Schema:           producer.config.Schema,
			})
			require.NoError(t, err)
		}

		// Update the queue's metadata:
		updateMetadata([]byte(`{"foo":"bar","baz":123}`))

		if producer.config.Notifier != nil {
			// also emit notification:
			emitQueueNotification(t, ctx, bundle.exec, producer.config.Schema, producer.config.Queue, "metadata_changed", []byte(`{"foo":"bar","baz":123}`))
		}

		producer.testSignals.MetadataChanged.WaitOrTimeout()

		// Update with equivalent metadata but different field ordering:
		reorderedMetadata := []byte(`{"baz":123,"foo":"bar"}`)
		updateMetadata(reorderedMetadata)
		// Omit the notification so polling must recognize equivalent metadata.

		// Should not receive a metadata changed signal since the JSON is equivalent:
		select {
		case <-producer.testSignals.MetadataChanged.WaitC():
			t.Fatal("Received unexpected metadata changed signal for equivalent JSON")
		case <-time.After(100 * time.Millisecond):
			// Expected - no signal received
		}

		// Verify that the producer's comparison logic is working correctly by updating with different metadata:
		differentMetadata := []byte(`{"foo":"bar","baz":456}`)
		updateMetadata(differentMetadata)
		if producer.config.Notifier != nil {
			// also emit notification:
			emitQueueNotification(t, ctx, bundle.exec, producer.config.Schema, producer.config.Queue, "metadata_changed", differentMetadata)
		}

		// Should receive a metadata changed signal since the JSON is different:
		producer.testSignals.MetadataChanged.WaitOrTimeout()
	})

	// A pause, resume, or metadata change whose notification was lost, like
	// while the notifier was reconnecting, is still found by polling.
	t.Run("QueueSettingsPolling", func(t *testing.T) {
		t.Parallel()

		producer, bundle := setup(t)
		AddWorker(bundle.workers, &noOpWorker{})

		// Each mode polls on its own interval. The other one is too long for the
		// test to pass if it's used instead.
		if producer.config.Notifier == nil {
			producer.config.QueuePollInterval = 20 * time.Millisecond
			producer.config.NotificationPollInterval = time.Hour
		} else {
			producer.config.QueuePollInterval = time.Hour
			producer.config.NotificationPollInterval = 20 * time.Millisecond
		}

		startProducer(t, ctx, ctx, producer)

		// Pause and resume without a notification. Only polling can find them.
		require.NoError(t, bundle.exec.QueuePause(ctx, &riverdriver.QueuePauseParams{
			Name:   producer.config.Queue,
			Schema: producer.config.Schema,
		}))
		producer.testSignals.Paused.WaitOrTimeout()

		mustInsert(ctx, t, producer, bundle, &noOpArgs{})
		select {
		case update := <-bundle.jobUpdates:
			t.Fatalf("Unexpected job update: %+v", update)
		case <-time.After(200 * time.Millisecond):
		}

		require.NoError(t, bundle.exec.QueueResume(ctx, &riverdriver.QueueResumeParams{
			Name:   producer.config.Queue,
			Schema: producer.config.Schema,
		}))
		producer.testSignals.Resumed.WaitOrTimeout()

		update := riversharedtest.WaitOrTimeout(t, bundle.jobUpdates)
		require.Equal(t, rivertype.JobStateCompleted, update.Job.State)

		// Metadata is also recovered when its notification is lost.
		_, err := bundle.exec.QueueUpdate(ctx, &riverdriver.QueueUpdateParams{
			Metadata:         []byte(`{"version":1}`),
			MetadataDoUpdate: true,
			Name:             producer.config.Queue,
			Schema:           producer.config.Schema,
		})
		require.NoError(t, err)
		producer.testSignals.MetadataChanged.WaitOrTimeout()
	})

	t.Run("QueueSettingsPollingDeduplicatesMetadata", func(t *testing.T) {
		t.Parallel()

		producer, bundle := setup(t)

		producer.config.NotificationPollInterval = 20 * time.Millisecond
		producer.config.QueuePollInterval = 20 * time.Millisecond

		// Hold the first poll until the notification has been applied, so
		// the poll must compare against metadata learned from a notification.
		var allowPoll testsignal.TestSignal[struct{}]
		allowPoll.Init(t)
		var firstPoll sync.Once
		producer.exec = &queueGetFuncExecutor{
			Executor: producer.exec,
			queueGetFunc: func(ctx context.Context, params *riverdriver.QueueGetParams) (*rivertype.Queue, error) {
				firstPoll.Do(func() {
					select {
					case <-allowPoll.WaitC():
					case <-ctx.Done():
					}
				})
				return bundle.exec.QueueGet(ctx, params)
			},
		}
		startProducer(t, ctx, ctx, producer)

		metadata := []byte(`{"version":1}`)
		_, err := bundle.exec.QueueUpdate(ctx, &riverdriver.QueueUpdateParams{
			Metadata:         metadata,
			MetadataDoUpdate: true,
			Name:             producer.config.Queue,
			Schema:           producer.config.Schema,
		})
		require.NoError(t, err)
		producer.TriggerQueueControlEvent(&controlEventPayload{
			Action:   controlActionMetadataChanged,
			Metadata: metadata,
			Queue:    producer.config.Queue,
		})
		producer.testSignals.MetadataChanged.WaitOrTimeout()

		allowPoll.Signal(struct{}{})
		producer.testSignals.PolledQueueConfig.WaitOrTimeout()
		select {
		case <-producer.testSignals.MetadataChanged.WaitC():
			t.Fatal("Polling repeated metadata already delivered by notification")
		case <-time.After(100 * time.Millisecond):
		}
	})

	t.Run("QueueSettingsPollingReconcilesNotifications", func(t *testing.T) {
		t.Parallel()

		producer, _ := setup(t)
		producer.config.NotificationPollInterval = 50 * time.Millisecond
		producer.config.QueuePollInterval = 50 * time.Millisecond
		startProducer(t, ctx, ctx, producer)

		// A pause and metadata update were notified, then both reverted in
		// the database without another notification. The database still has
		// its initial state, so comparing only successive polls misses this.
		producer.TriggerQueueControlEvent(&controlEventPayload{Action: controlActionPause, Queue: producer.config.Queue})
		producer.testSignals.Paused.WaitOrTimeout()
		producer.TriggerQueueControlEvent(&controlEventPayload{
			Action: controlActionMetadataChanged, Metadata: []byte(`{"version":1}`), Queue: producer.config.Queue,
		})
		producer.testSignals.MetadataChanged.WaitOrTimeout()

		producer.testSignals.Resumed.WaitOrTimeout()
		producer.testSignals.MetadataChanged.WaitOrTimeout()
		// Further polls of unchanged settings must not emit duplicate events.
		select {
		case <-producer.testSignals.MetadataChanged.WaitC():
			t.Fatal("Unchanged metadata was applied again")
		case <-time.After(100 * time.Millisecond):
		}
		producer.testSignals.Paused.RequireEmpty()
		producer.testSignals.Resumed.RequireEmpty()
	})
}

func TestProducer_jitteredFetchPollInterval(t *testing.T) {
	t.Parallel()

	prod := &producer{}
	prod.config = &producerConfig{
		FetchPollInterval: 1 * time.Second,
	}

	// Run enough iterations to catch any out-of-bounds values without being
	// flaky. The jitter range is [FetchPollInterval, FetchPollInterval +
	// 10% of FetchPollInterval), so [1s, 1.1s).
	for range 100 {
		d := prod.jitteredFetchPollInterval()
		require.GreaterOrEqual(t, d, prod.config.FetchPollInterval)
		require.Less(t, d, prod.config.FetchPollInterval+prod.config.FetchPollInterval/10)
	}
}

func emitQueueNotification(t *testing.T, ctx context.Context, exec riverdriver.Executor, schema, queue, action string, metadata []byte) {
	t.Helper()

	payload := map[string]any{
		"queue":  queue,
		"action": action,
	}
	if metadata != nil {
		payload["metadata"] = json.RawMessage(metadata)
	}

	payloadBytes, err := json.Marshal(payload)
	require.NoError(t, err)

	err = exec.NotifyMany(ctx, &riverdriver.NotifyManyParams{
		Topic:   string(notifier.NotificationTopicControl),
		Payload: []string{string(payloadBytes)},
		Schema:  schema,
	})
	require.NoError(t, err)
}
