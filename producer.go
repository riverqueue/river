package river

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/riverqueue/river/internal/jobcompleter"
	"github.com/riverqueue/river/internal/jobexecutor"
	"github.com/riverqueue/river/internal/notifier"
	"github.com/riverqueue/river/internal/pluginlookup"
	"github.com/riverqueue/river/internal/retrypolicy"
	"github.com/riverqueue/river/internal/rivercommon"
	"github.com/riverqueue/river/internal/util/chanutil"
	"github.com/riverqueue/river/internal/workunit"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivershared/baseservice"
	"github.com/riverqueue/river/rivershared/riverpilot"
	"github.com/riverqueue/river/rivershared/startstop"
	"github.com/riverqueue/river/rivershared/testsignal"
	"github.com/riverqueue/river/rivershared/util/randutil"
	"github.com/riverqueue/river/rivershared/util/serviceutil"
	"github.com/riverqueue/river/rivershared/util/testutil"
	"github.com/riverqueue/river/rivershared/util/timeoututil"
	"github.com/riverqueue/river/rivershared/util/timeutil"
	"github.com/riverqueue/river/rivertype"
)

const (
	jobCancelPollBatchSize          = 1000
	notificationPollIntervalDefault = time.Minute
	producerReportIntervalDefault   = 30 * time.Second
	queuePollIntervalDefault        = 2 * time.Second
	queueReportIntervalDefault      = 10 * time.Minute
)

// Test-only properties.
type producerTestSignals struct {
	CancelHandledDuringFetch   testsignal.TestSignal[int64]                // notifies when a cancellation is handled during a fetch
	DeletedExpiredQueueRecords testsignal.TestSignal[struct{}]             // notifies when the producer deletes expired queue records
	ExecutorShutdownStarted    testsignal.TestSignal[struct{}]             // notifies when the producer starts draining active jobs
	JobFetchTriggered          testsignal.TestSignal[struct{}]             // notifies when the producer's fetch limiter is triggered via triggerJobFetch
	MetadataChanged            testsignal.TestSignal[struct{}]             // notifies when the producer detects a metadata change
	Paused                     testsignal.TestSignal[struct{}]             // notifies when the producer is paused
	PolledQueueConfig          testsignal.TestSignal[struct{}]             // notifies when the producer polls for queue settings
	QueueControlEventTriggered testsignal.TestSignal[*controlEventPayload] // notifies when a queue control event is triggered via triggerQueueControlEvent
	ReportedProducerStatus     testsignal.TestSignal[struct{}]             // notifies when the producer reports its own status
	ReportedQueueStatus        testsignal.TestSignal[struct{}]             // notifies when the producer reports queue status
	Resumed                    testsignal.TestSignal[struct{}]             // notifies when the producer is resumed
	StartedExecutors           testsignal.TestSignal[struct{}]             // notifies when runOnce finishes a pass
}

func (ts *producerTestSignals) Init(tb testutil.TestingTB) {
	ts.DeletedExpiredQueueRecords.Init(tb)
	ts.ExecutorShutdownStarted.Init(tb)
	ts.JobFetchTriggered.Init(tb)
	ts.MetadataChanged.Init(tb)
	ts.Paused.Init(tb)
	ts.PolledQueueConfig.Init(tb)
	ts.QueueControlEventTriggered.Init(tb)
	ts.ReportedQueueStatus.Init(tb)
	ts.ReportedProducerStatus.Init(tb)
	ts.Resumed.Init(tb)
	ts.StartedExecutors.Init(tb)
}

type producerConfig struct {
	ClientID     string
	Completer    jobcompleter.JobCompleter
	ErrorHandler ErrorHandler

	// FetchCooldown is the minimum amount of time to wait between fetches of new
	// jobs. Jobs will only be fetched *at most* this often, but if no new jobs
	// are coming in via LISTEN/NOTIFY then fetches may be delayed as long as
	// FetchPollInterval.
	FetchCooldown time.Duration

	FetchOnlyKnownKinds bool

	// FetchPollInterval is the amount of time between periodic fetches for new
	// jobs. Typically new jobs will be picked up ~immediately after insert via
	// LISTEN/NOTIFY, but this provides a fallback.
	FetchPollInterval time.Duration

	PluginLookupByJob  *pluginlookup.JobPluginLookup
	PluginLookupGlobal *pluginlookup.PluginLookup
	JobStuckHandler    JobStuckHandler
	JobStuckCount      *atomic.Int32
	JobStuckThreshold  time.Duration
	JobTimeout         time.Duration
	MaxWorkers         int

	// NotificationPollInterval is the fallback interval for job cancellations
	// and queue settings when a notifier is configured. Notifications normally
	// deliver these changes immediately, but may be lost while disconnected.
	// In poll-only mode, QueuePollInterval is used instead. It's also used for
	// job cancellations while the notifier isn't listening.
	NotificationPollInterval time.Duration

	// Notifier is a notifier for subscribing to new job inserts and job
	// control. If nil, the producer will operate in poll-only mode.
	Notifier *notifier.Notifier
	// ProducerReportInterval is the amount of time between periodic reports
	// of the producer status.
	ProducerReportInterval time.Duration

	Queue string
	// QueueEventCallback gets called when a queue's config changes (such as
	// pausing or resuming) events can be emitted to subscriptions.
	QueueEventCallback func(event *Event)

	// QueuePollInterval is the amount of time between periodic checks for
	// queue setting changes and job cancellation requests in poll-only mode
	// (when no notifier is provided).
	QueuePollInterval time.Duration
	// QueueReportInterval is the amount of time between periodic reports
	// of the queue status.
	QueueReportInterval          time.Duration
	RetryPolicy                  ClientRetryPolicy
	SchedulerInterval            time.Duration
	Schema                       string
	StaleProducerRetentionPeriod time.Duration
	Workers                      *Workers
}

func (c *producerConfig) mustValidate() *producerConfig {
	if c.Completer == nil {
		panic("producerConfig.Completer is required")
	}
	if c.ClientID == "" {
		panic("producerConfig.ClientID is required")
	}
	if c.FetchCooldown <= 0 {
		panic("producerConfig.FetchCooldown must be great than zero")
	}
	if c.FetchPollInterval <= 0 {
		panic("producerConfig.FetchPollInterval must be greater than zero")
	}
	if c.JobStuckCount == nil {
		c.JobStuckCount = &atomic.Int32{}
	}
	if c.JobStuckThreshold == 0 {
		c.JobStuckThreshold = JobStuckThresholdDefault
	}
	if c.JobStuckThreshold < 0 {
		panic("producerConfig.JobStuckThreshold must be greater or equal to zero")
	}
	if c.JobTimeout < -1 {
		panic("producerConfig.JobTimeout must be greater or equal to zero")
	}
	if c.MaxWorkers == 0 {
		panic("producerConfig.MaxWorkers is required")
	}
	if c.NotificationPollInterval == 0 {
		c.NotificationPollInterval = notificationPollIntervalDefault
	}
	if c.NotificationPollInterval <= 0 {
		panic("producerConfig.NotificationPollInterval must be greater than zero")
	}
	if c.ProducerReportInterval == 0 {
		c.ProducerReportInterval = producerReportIntervalDefault
	}
	if c.Queue == "" {
		panic("producerConfig.Queue is required")
	}
	if c.QueuePollInterval == 0 {
		c.QueuePollInterval = queuePollIntervalDefault
	}
	if c.QueuePollInterval <= 0 {
		panic("producerConfig.QueuePollInterval must be greater than zero")
	}
	if c.QueueReportInterval == 0 {
		c.QueueReportInterval = queueReportIntervalDefault
	}
	if c.QueueReportInterval <= 0 {
		panic("producerConfig.QueueSettingsReportInterval must be greater than zero")
	}
	if c.RetryPolicy == nil {
		panic("producerConfig.RetryPolicy is required")
	}
	if c.SchedulerInterval == 0 {
		panic("producerConfig.SchedulerInterval is required")
	}
	if c.StaleProducerRetentionPeriod <= 0 {
		panic("producerConfig.StaleProducerRetentionPeriod must be greater than zero")
	}
	if c.Workers == nil {
		panic("producerConfig.Workers is required")
	}

	return c
}

// producer manages a fleet of Workers up to a maximum size. It periodically fetches jobs
// from the adapter and dispatches them to Workers. It receives completed job results from Workers.
//
// The producer never fetches more jobs than the number of free Worker slots it
// has available. This is not optimal for throughput compared to pre-fetching
// extra jobs, but it is better for smaller job counts or slower jobs where even
// distribution and minimizing execution latency is more important.
type producer struct {
	baseservice.BaseService
	startstop.BaseStartStop

	// The latest attempt of each job which is currently being worked, for finding
	// the one that a cancellation is meant for. The polling goroutine snapshots
	// them and cancels the snapshotted executors it finds cancellation requests
	// for; otherwise only the main goroutine accesses executors.
	//
	// An earlier attempt of the same job may still be running, like one that
	// ignored its timeout until the job was rescued and started again.
	activeJobsMu sync.Mutex
	activeJobs   map[int64]*jobexecutor.JobExecutor

	completer       jobcompleter.JobCompleter
	config          *producerConfig
	id              atomic.Int64 // atomic because it's written at startup and read during shutdown
	exec            riverdriver.Executor
	errorHandler    jobexecutor.ErrorHandler
	fetchKind       []string // cached registered kinds, including aliases; nil disables filtering
	fetchLimiter    *chanutil.DebouncedChan
	metricEmitHooks []rivertype.HookMetricEmit // memoized hooks of type HookMetricEmit for reuse in dispatchWork
	state           riverpilot.ProducerState
	pilot           riverpilot.Pilot
	workers         *Workers

	// Receives job IDs to cancel. Written by the notifier goroutine, only read
	// from the main goroutine.
	cancelCh chan int64

	// Set after claimed jobs are registered as active if the notifier's
	// listening session changed meanwhile, in which case the poll for
	// cancellations may have missed them. Reset by the polling goroutine.
	cancelPollMissedJobs atomic.Bool

	// Every executor that hasn't finished and its job's ID, including those of
	// earlier attempts and stuck ones which gave up their slots. The ID is kept
	// because hooks and workers can change the executor's job row. Only accessed
	// from the main goroutine.
	executors map[*jobexecutor.JobExecutor]int64

	// Set to true when the producer thinks it should trigger another fetch as
	// soon as slots are available. This is written and read by the main
	// goroutine.
	fetchWhenSlotsAreAvailable bool

	// Receives the executors of completed jobs from workers. Written by completed
	// workers, only read from main goroutine.
	jobResultCh chan *jobexecutor.JobExecutor

	jobTimeout time.Duration

	// An atomic count of the number of jobs actively being worked on. This is
	// written to by the main goroutine, but read by the dispatcher.
	numJobsActive atomic.Int32
	numJobsStuck  atomic.Int32

	numJobsRan atomic.Uint64
	paused     bool
	// Receives control messages from the notifier goroutine. Written by notifier
	// goroutine, only read from main goroutine.
	queueControlCh chan *controlEventPayload
	queueMetadata  []byte // last applied metadata; owned by the main goroutine
	retryPolicy    ClientRetryPolicy
	testSignals    producerTestSignals
}

func newProducer(archetype *baseservice.Archetype, exec riverdriver.Executor, pilot riverpilot.Pilot, config *producerConfig) *producer {
	if archetype == nil {
		panic("archetype is required")
	}
	if exec == nil {
		panic("exec is required")
	}

	var errorHandler jobexecutor.ErrorHandler
	if config.ErrorHandler != nil {
		errorHandler = &errorHandlerAdapter{config.ErrorHandler}
	}

	producer := baseservice.Init(archetype, &producer{
		activeJobs:     make(map[int64]*jobexecutor.JobExecutor),
		cancelCh:       make(chan int64, 1000),
		completer:      config.Completer,
		config:         config.mustValidate(),
		exec:           exec,
		errorHandler:   errorHandler,
		executors:      make(map[*jobexecutor.JobExecutor]int64),
		jobResultCh:    make(chan *jobexecutor.JobExecutor, config.MaxWorkers),
		jobTimeout:     config.JobTimeout,
		pilot:          pilot,
		queueControlCh: make(chan *controlEventPayload, 100),
		retryPolicy:    config.RetryPolicy,
		workers:        config.Workers,
	})

	producer.metricEmitHooks = producer.metricEmitHooksFromLookup()

	return producer
}

// Start starts the producer. It backgrounds a goroutine which is stopped when
// context is cancelled or Stop is invoked.
//
// This variant uses a single context as fetchCtx and workCtx, and is here to
// implement startstop.Service so that the producer can be stored as a service
// variable and used with various service utilities. StartWorkContext below
// should be preferred for production use.
func (p *producer) Start(ctx context.Context) error {
	return p.StartWorkContext(ctx, ctx)
}

func (p *producer) Stop() {
	p.Logger.Debug(p.Name+": Stopping", slog.String("queue", p.config.Queue), slog.Int64("id", p.id.Load()))
	p.BaseStartStop.Stop()
	p.Logger.Debug(p.Name+": Stop returned", slog.String("queue", p.config.Queue), slog.Int64("id", p.id.Load()))
}

// StartWorkContext starts the producer. It backgrounds a goroutine which is
// stopped when context is cancelled or Stop is invoked.
//
// When fetchCtx is cancelled, no more jobs will be fetched; however, if a fetch
// is already in progress, It will be allowed to complete and run any fetched
// jobs. When workCtx is cancelled, any in-progress jobs will have their
// contexts cancelled too.
func (p *producer) StartWorkContext(fetchCtx, workCtx context.Context) error {
	return p.startWorkContext(fetchCtx, workCtx, true)
}

// Normal startup can encounter a closed connection during a concurrent
// stop. A dynamic addition must report it if the client is still running.
func (p *producer) startWorkContext(fetchCtx, workCtx context.Context, tolerateClosedConn bool) error {
	fetchCtx, shouldStart, started, stopped := p.StartInit(fetchCtx)
	if !shouldStart {
		return nil
	}

	// Workers can be registered after the client is constructed, so capture
	// kinds at startup. Keep an empty registry non-nil to avoid fetching all kinds.
	p.fetchKind = nil
	if p.config.FetchOnlyKnownKinds {
		p.fetchKind = make([]string, 0, len(p.workers.workersMap))
		for kind := range p.workers.workersMap {
			p.fetchKind = append(p.fetchKind, kind)
		}
		slices.Sort(p.fetchKind)
	}

	// A concurrent stop leaves the queue registered for the next start.
	// A connection error alone doesn't mean the client is stopping.
	startFailed := func(err error) error {
		stopped()
		closedDuringStartup := tolerateClosedConn && strings.HasSuffix(err.Error(), "conn closed")
		if fetchCtx.Err() == nil && !closedDuringStartup {
			p.Logger.ErrorContext(fetchCtx, p.Name+": Error starting producer", "queue", p.config.Queue, "err", err)
			return err
		}
		return nil
	}

	fetchedQueue, err := timeoututil.WithTimeoutV(fetchCtx, 10*time.Second, p.Name+".StartWorkContext", func(ctx context.Context) (*rivertype.Queue, error) {
		p.Logger.DebugContext(ctx, p.Name+": Fetching initial queue settings", slog.String("queue", p.config.Queue))
		return p.exec.QueueCreateOrSetUpdatedAt(ctx, &riverdriver.QueueCreateOrSetUpdatedAtParams{
			Metadata: []byte("{}"),
			Name:     p.config.Queue,
			Now:      p.Time.NowOrNil(),
			Schema:   p.config.Schema,
		})
	})
	if err != nil {
		return startFailed(err)
	}

	initiallyPaused := fetchedQueue != nil && (fetchedQueue.PausedAt != nil)
	initialMetadata := []byte("{}")
	if fetchedQueue != nil {
		initialMetadata = fetchedQueue.Metadata
		if err := p.pilot.QueueMetadataChanged(fetchCtx, p.exec, &riverpilot.QueueMetadataChangedParams{
			Queue:    p.config.Queue,
			Metadata: initialMetadata,
		}); err != nil {
			p.Logger.ErrorContext(fetchCtx, p.Name+": Error setting fetched queue metadata with pilot", slog.String("queue", p.config.Queue), slog.String("err", err.Error()))
		}
	}
	p.paused = initiallyPaused
	p.queueMetadata = initialMetadata

	fetchLimiter := chanutil.NewDebouncedChan(fetchCtx, p.config.FetchCooldown, true)

	var (
		controlSub *notifier.Subscription
		insertSub  *notifier.Subscription
	)
	if p.config.Notifier != nil {
		handleInsertNotification := func(topic notifier.NotificationTopic, payload string) {
			var decoded insertPayload
			if err := json.Unmarshal([]byte(payload), &decoded); err != nil {
				p.Logger.ErrorContext(workCtx, p.Name+": Failed to unmarshal insert notification payload", slog.String("err", err.Error()))
				return
			}
			if decoded.Queue != p.config.Queue {
				return
			}
			p.Logger.DebugContext(workCtx, p.Name+": Received insert notification", slog.String("queue", decoded.Queue))
			fetchLimiter.Call()
		}
		insertSub, err = p.config.Notifier.Listen(fetchCtx, notifier.NotificationTopicInsert, handleInsertNotification)
		if err != nil {
			return startFailed(err)
		}

		controlSub, err = p.config.Notifier.Listen(fetchCtx, notifier.NotificationTopicControl, p.handleControlNotification(workCtx))
		if err != nil {
			insertSub.Unlisten(fetchCtx)
			return startFailed(err)
		}
	}

	unlisten := func() {
		if controlSub != nil {
			controlSub.Unlisten(fetchCtx)
		}
		if insertSub != nil {
			insertSub.Unlisten(fetchCtx)
		}
	}

	// Initialize the pilot last so a failed subscription never leaves
	// a producer registered without a run loop to shut it down.
	id := p.id.Load()
	id, p.state, err = p.pilot.ProducerInit(fetchCtx, p.exec, &riverpilot.ProducerInitParams{
		ClientID:   p.config.ClientID,
		ProducerID: id,
		Queue:      p.config.Queue,
		Schema:     p.config.Schema,
	})
	if err != nil {
		unlisten()
		return startFailed(err)
	}
	p.id.Store(id)
	p.fetchLimiter = fetchLimiter

	go func() {
		started()
		defer stopped() // this defer should come first so it's last out

		p.Logger.DebugContext(fetchCtx, p.Name+": Run loop started", slog.String("queue", p.config.Queue), slog.Bool("paused", p.paused))
		defer func() {
			p.Logger.DebugContext(fetchCtx, p.Name+": Run loop stopped", slog.String("queue", p.config.Queue), slog.Uint64("num_completed_jobs", p.numJobsRan.Load()))
		}()

		defer unlisten()

		var subroutineWG sync.WaitGroup
		subroutineCtx, cancelSubroutines := context.WithCancelCause(context.WithoutCancel(fetchCtx))

		subroutineWG.Add(1)
		go p.fetchPollLoop(subroutineCtx, &subroutineWG)

		subroutineWG.Add(1)
		go p.heartbeatLogLoop(subroutineCtx, &subroutineWG)

		subroutineWG.Add(1)
		go p.reportQueueStatusLoop(subroutineCtx, &subroutineWG)

		subroutineWG.Add(1)
		go p.reportProducerStatusLoop(subroutineCtx, &subroutineWG)

		// Both run with a notifier too, in case a notification is lost.
		subroutineWG.Add(1)
		go p.pollForJobCancellations(subroutineCtx, &subroutineWG)

		subroutineWG.Add(1)
		go p.pollForSettingChanges(fetchCtx, &subroutineWG)

		if p.config.Notifier == nil {
			p.Logger.DebugContext(subroutineCtx, p.Name+": No notifier configured; starting in poll mode", "client_id", p.config.ClientID)
		}

		p.fetchAndRunLoop(fetchCtx, workCtx)
		p.Logger.DebugContext(workCtx, p.Name+": Entering shutdown loop", slog.String("queue", p.config.Queue), slog.Int64("id", p.id.Load()))
		p.executorShutdownLoop(workCtx)

		p.Logger.DebugContext(workCtx, p.Name+": Shutdown loop exited, awaiting subroutines", slog.String("queue", p.config.Queue), slog.Int64("id", p.id.Load()))
		cancelSubroutines(fmt.Errorf("producer stopped: %w", startstop.ErrStop))
		subroutineWG.Wait()
		p.Logger.DebugContext(workCtx, p.Name+": Shutdown subroutines completed, finalizing", slog.String("queue", p.config.Queue), slog.Int64("id", p.id.Load()))

		p.finalizeShutdown(context.WithoutCancel(fetchCtx))
	}()

	return nil
}

// TriggerJobFetch manually triggers the producer to perform a job fetch
// (although it's debounced, so it may not happen immediately if a fetch was
// performed very recently). This is used by clients using drivers that don't
// support listeners to wake a producer immediately after a job insert was known
// to be performed so the producer doesn't have to wait on polling.
func (p *producer) TriggerJobFetch() {
	if p.fetchLimiter != nil {
		p.fetchLimiter.Call()
	}
	p.testSignals.JobFetchTriggered.Signal(struct{}{})
}

// TriggerQueueControlEvent manually injects a queue control event into the
// producer's queue control channel as if it'd been received through
// listen/notify. This is used by clients using drivers that don't support
// listeners to wake a producer immediately after a queue control event was
// known to be performed so the producer doesn't have to wait on polling.
func (p *producer) TriggerQueueControlEvent(controlEvent *controlEventPayload) {
	if controlEvent.Action == controlActionCancel {
		// Like cancellations from a listener, so that they're also handled
		// during a fetch and while shutting down.
		p.cancelCh <- controlEvent.JobID
	} else {
		p.queueControlCh <- controlEvent
	}
	p.testSignals.QueueControlEventTriggered.Signal(controlEvent)
}

// tryTriggerQueueControlEvent is like TriggerQueueControlEvent, but returns
// false instead of blocking if the event's buffer is full.
func (p *producer) tryTriggerQueueControlEvent(controlEvent *controlEventPayload) bool {
	if controlEvent.Action == controlActionCancel {
		select {
		case p.cancelCh <- controlEvent.JobID:
			return true
		default:
			return false
		}
	}

	select {
	case p.queueControlCh <- controlEvent:
		return true
	default:
		return false
	}
}

type controlAction string

const (
	controlActionCancel          controlAction = "cancel"
	controlActionMetadataChanged controlAction = "metadata_changed"
	controlActionPause           controlAction = "pause"
	controlActionResume          controlAction = "resume"
)

type controlEventPayload struct {
	Action   controlAction   `json:"action"`
	JobID    int64           `json:"job_id,omitempty"`
	Metadata json.RawMessage `json:"metadata,omitempty"`
	Queue    string          `json:"queue"`

	// Poll snapshots may repeat metadata already applied from a notification.
	fromPoll bool
}

type insertPayload struct {
	Queue string `json:"queue"`
}

func (p *producer) handleControlNotification(workCtx context.Context) func(notifier.NotificationTopic, string) {
	return func(topic notifier.NotificationTopic, payload string) {
		var decoded controlEventPayload
		if err := json.Unmarshal([]byte(payload), &decoded); err != nil {
			p.Logger.ErrorContext(workCtx, p.Name+": Failed to unmarshal job control notification payload", slog.String("err", err.Error()))
			return
		}

		switch decoded.Action {
		case controlActionMetadataChanged, controlActionPause, controlActionResume:
			if decoded.Queue != rivercommon.AllQueuesString && decoded.Queue != p.config.Queue {
				p.Logger.DebugContext(workCtx, p.Name+": Queue control notification for other queue", slog.String("action", string(decoded.Action)))
				return
			}
			select {
			case <-workCtx.Done():
			case p.queueControlCh <- &decoded:
			default:
				p.Logger.WarnContext(workCtx, p.Name+": Queue control notification dropped due to full buffer", slog.String("action", string(decoded.Action)))
			}
		case controlActionCancel:
			if decoded.Queue != p.config.Queue {
				p.Logger.DebugContext(workCtx, p.Name+": Received job cancel notification for other queue",
					slog.String("action", string(decoded.Action)),
					slog.Int64("job_id", decoded.JobID),
					slog.String("queue", decoded.Queue),
				)
				return
			}
			select {
			case <-workCtx.Done():
			case p.cancelCh <- decoded.JobID:
			default:
				p.Logger.WarnContext(workCtx, p.Name+": Job cancel notification dropped due to full buffer", slog.Int64("job_id", decoded.JobID))
			}
		default:
			p.Logger.DebugContext(workCtx, p.Name+": Received job control notification with unknown action",
				slog.String("action", string(decoded.Action)),
				slog.Int64("job_id", decoded.JobID),
				slog.String("queue", decoded.Queue),
			)
		}
	}
}

func (p *producer) fetchAndRunLoop(fetchCtx, workCtx context.Context) {
	var fetchC <-chan struct{}
	fetchResultCh := make(chan producerFetchResult)
	for {
		// Apply controls buffered during startup before the first fetch. A
		// ready limiter could otherwise win the select ahead of a pause.
		if fetchC == nil && len(p.cancelCh) == 0 && len(p.queueControlCh) == 0 {
			fetchC = p.fetchLimiter.C()
			p.fetchLimiter.Call()
		}

		select {
		case <-fetchCtx.Done():
			return
		case msg := <-p.queueControlCh:
			switch msg.Action {
			case controlActionCancel:
				// Cancellations are sent to cancelCh instead.
			case controlActionMetadataChanged:
				if msg.fromPoll && metadataEqual(p.queueMetadata, msg.Metadata) {
					continue
				}
				p.queueMetadata = msg.Metadata
				p.Logger.DebugContext(workCtx, p.Name+": Queue metadata changed", slog.String("queue", p.config.Queue), slog.String("queue_in_message", msg.Queue))
				p.testSignals.MetadataChanged.Signal(struct{}{})
				if err := p.pilot.QueueMetadataChanged(workCtx, p.exec, &riverpilot.QueueMetadataChangedParams{
					Queue:    p.config.Queue,
					Metadata: msg.Metadata,
				}); err != nil {
					p.Logger.ErrorContext(workCtx, p.Name+": Error updating queue metadata with pilot", slog.String("queue", p.config.Queue), slog.String("err", err.Error()))
				}
			case controlActionPause:
				if p.paused {
					continue
				}
				p.paused = true
				p.Logger.DebugContext(workCtx, p.Name+": Paused", slog.String("queue", p.config.Queue), slog.String("queue_in_message", msg.Queue))
				p.testSignals.Paused.Signal(struct{}{})
				if p.config.QueueEventCallback != nil {
					p.config.QueueEventCallback(&Event{Kind: EventKindQueuePaused, Queue: &rivertype.Queue{Name: p.config.Queue}})
				}
			case controlActionResume:
				if !p.paused {
					continue
				}
				p.paused = false
				p.Logger.DebugContext(workCtx, p.Name+": Resumed", slog.String("queue", p.config.Queue), slog.String("queue_in_message", msg.Queue))
				p.fetchLimiter.Call() // try another fetch because more jobs may be available to run which were gated behind the paused queue
				p.testSignals.Resumed.Signal(struct{}{})
				if p.config.QueueEventCallback != nil {
					p.config.QueueEventCallback(&Event{Kind: EventKindQueueResumed, Queue: &rivertype.Queue{Name: p.config.Queue}})
				}
			default:
				p.Logger.DebugContext(workCtx, p.Name+": Unknown queue control action", "action", msg.Action)
			}
		case jobID := <-p.cancelCh:
			p.maybeCancelJob(workCtx, jobID)
		case <-fetchC:
			// The limiter can win the select even when shutdown is ready.
			// Once dispatched, a fetch intentionally runs to completion.
			if fetchCtx.Err() != nil {
				return
			}
			p.innerFetchLoop(workCtx, fetchResultCh)
			if fetchCtx.Err() != nil {
				return
			}
		case executor := <-p.jobResultCh:
			p.removeActiveJob(executor)
			if p.fetchWhenSlotsAreAvailable {
				// If we missed a fetch because all worker slots were full, or if we
				// fetched the maximum number of jobs on the last attempt, get a little
				// more aggressive triggering the fetch limiter now that we have a slot
				// available.
				p.fetchWhenSlotsAreAvailable = false
				p.fetchLimiter.Call()
			}
		}
	}
}

// Loops every FetchPollInterval to check for jobs. This is meant as a back up
// in case something with listen/notify didn't work, or the fetch limiter was
// limited so there's still jobs to pick up, and it's also important in
// poll-only mode.
func (p *producer) fetchPollLoop(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()

	fetchPollTimer := time.NewTimer(p.jitteredFetchPollInterval())
	for {
		select {
		case <-ctx.Done():
			// Stop fetch timer so no more fetches are triggered.
			if !fetchPollTimer.Stop() {
				<-fetchPollTimer.C
			}
			return
		case <-fetchPollTimer.C:
			p.fetchLimiter.Call()
			fetchPollTimer.Reset(p.jitteredFetchPollInterval())
		}
	}
}

// jitteredFetchPollInterval returns FetchPollInterval with random jitter in
// [0, 10% of FetchPollInterval) added (minimum 10ms). This prevents multiple
// producers from synchronizing their fetches after a transient event (e.g. GC
// pause, network blip), which would cause periodic DB load spikes.
func (p *producer) jitteredFetchPollInterval() time.Duration {
	jitterRange := max(p.config.FetchPollInterval/10, 10*time.Millisecond)
	return randutil.DurationBetween(p.config.FetchPollInterval, p.config.FetchPollInterval+jitterRange)
}

func (p *producer) innerFetchLoop(workCtx context.Context, fetchResultCh chan producerFetchResult) {
	var limit int
	if p.paused {
		limit = 0
	} else {
		limit = p.maxJobsToFetch()
		if limit <= 0 {
			// We have no slots for new jobs, so don't bother fetching. However, since
			// we knew it was time to fetch, we keep track of what happened so we can
			// trigger another fetch as soon as we have open slots.
			p.fetchWhenSlotsAreAvailable = true
			return
		}
	}

	// A fetched job may not have an executor yet. Keep cancellations only for
	// this fetch so unrelated IDs cannot affect later fetches.
	pendingCancelJobs := make(map[int64]struct{})
	listeningSession := p.listeningSession()
	go p.dispatchWork(workCtx, limit, fetchResultCh)

	for {
		select {
		case result := <-fetchResultCh:
			if result.err != nil {
				p.Logger.ErrorContext(workCtx, p.Name+": Error fetching jobs", slog.String("err", result.err.Error()), slog.String("queue", p.config.Queue))
			} else if numLocked := len(result.jobs); numLocked > 0 {
				p.startNewExecutors(workCtx, result.jobs, result.decodeErrors, pendingCancelJobs)

				// A cancellation may have been lost while the notifier wasn't
				// listening. The poll for cancellations after it listens again
				// may have been too early to see these jobs.
				if p.listeningSession() != listeningSession {
					p.cancelPollMissedJobs.Store(true)
				}

				if numLocked == limit {
					// A full fetch suggests more jobs are waiting. A job may have
					// finished while we were fetching, so check for a free slot
					// before waiting for another completion.
					p.fetchWhenSlotsAreAvailable = p.maxJobsToFetch() <= 0
					if !p.fetchWhenSlotsAreAvailable {
						p.fetchLimiter.Call()
					}
				}
			}
			return
		case executor := <-p.jobResultCh:
			p.removeActiveJob(executor)
		case jobID := <-p.cancelCh:
			// Keep it even if it reached an executor. This fetch may already have
			// claimed the job again, and then it's meant for the new attempt.
			p.maybeCancelJob(workCtx, jobID)
			pendingCancelJobs[jobID] = struct{}{}
			p.testSignals.CancelHandledDuringFetch.Signal(jobID)
		}
	}
}

func (p *producer) executorShutdownLoop(ctx context.Context) {
	p.testSignals.ExecutorShutdownStarted.Signal(struct{}{})

	// No more jobs will be fetched or executed. However, we must wait for all
	// in-progress jobs to complete.
	for len(p.executors) > 0 {
		select {
		case jobID := <-p.cancelCh:
			p.maybeCancelJob(ctx, jobID)
		case executor := <-p.jobResultCh:
			p.removeActiveJob(executor)
		}
	}
}

func (p *producer) finalizeShutdown(ctx context.Context) {
	p.Logger.DebugContext(ctx, p.Name+": Finalizing shutdown")

	const (
		maxAttempts = 4                      // Maximum number of shutdown attempts
		baseTimeout = 100 * time.Millisecond // Base timeout for the first attempt
	)

	attemptShutdown := func(timeout time.Duration) error {
		return timeoututil.WithTimeout(ctx, timeout, p.Name+".finalizeShutdown", func(ctx context.Context) error {
			if err := p.pilot.ProducerShutdown(ctx, p.exec, &riverpilot.ProducerShutdownParams{
				ProducerID: p.id.Load(),
				Queue:      p.config.Queue,
				Schema:     p.config.Schema,
			}); err != nil {
				// Don't retry on these errors:
				// - context.Canceled: parent context is canceled, so retrying with a new timeout won't help
				// - ErrClosedPool: the database connection pool is closed, so retrying won't succeed
				if errors.Is(err, context.Canceled) || errors.Is(err, riverdriver.ErrClosedPool) {
					return nil
				}
				return err
			}
			return nil
		})
	}

	// Progressive retry with increasing timeouts:
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		// Exponential backoff with base 5
		// Attempt 1: 100ms, Attempt 2: 500ms, Attempt 3: 2.5s, Attempt 4: 12.5s
		timeout := baseTimeout * time.Duration(math.Pow(5, float64(attempt-1)))

		if ctx.Err() != nil {
			return // Don't retry if parent context is already done
		}

		if err := attemptShutdown(timeout); err != nil {
			p.Logger.ErrorContext(ctx, p.Name+": Error shutting down producer with pilot",
				slog.String("err", err.Error()),
				slog.Int("attempt", attempt),
				slog.Duration("timeout", timeout))
			continue
		}
		return
	}

	p.Logger.WarnContext(ctx, p.Name+": Failed to cleanly shutdown producer after all attempts")
}

func (p *producer) addActiveJob(id int64, executor *jobexecutor.JobExecutor) {
	p.executors[executor] = id
	p.numJobsActive.Add(1)
	p.activeJobsMu.Lock()
	p.activeJobs[id] = executor
	p.activeJobsMu.Unlock()
}

func (p *producer) removeActiveJob(executor *jobexecutor.JobExecutor) {
	id := p.executors[executor]
	delete(p.executors, executor)
	p.activeJobsMu.Lock()
	if p.activeJobs[id] == executor { // a later attempt may have replaced it
		delete(p.activeJobs, id)
	}
	p.activeJobsMu.Unlock()
	if executor.TryCloseSlot() {
		p.numJobsActive.Add(-1)
	}
	p.numJobsRan.Add(1)
	p.state.JobFinish(executor.JobRow)
}

func (p *producer) handleWorkerStuck(ctx context.Context, executor *jobexecutor.JobExecutor, job *rivertype.JobRow) {
	p.numJobsStuck.Add(1)
	totalStuckJobs := int(p.config.JobStuckCount.Add(1))

	if p.config.JobStuckHandler == nil {
		return
	}

	result := p.config.JobStuckHandler(ctx, JobStuckHandlerParams{
		ID:             job.ID,
		Kind:           job.Kind,
		Queue:          job.Queue,
		TotalStuckJobs: totalStuckJobs,
	})
	if !result.AddWorkerSlot || !executor.TryCloseSlot() {
		return
	}

	p.numJobsActive.Add(-1)
	if p.fetchLimiter != nil {
		p.fetchLimiter.Call()
	}
}

func (p *producer) handleWorkerUnstuck() {
	p.numJobsStuck.Add(-1)
	p.config.JobStuckCount.Add(-1)
}

func (p *producer) maybeCancelJob(ctx context.Context, id int64) {
	p.activeJobsMu.Lock()
	executor, ok := p.activeJobs[id]
	p.activeJobsMu.Unlock()
	if !ok {
		return
	}
	executor.Cancel(ctx)
}

func (p *producer) metricEmitHooksFromLookup() []rivertype.HookMetricEmit {
	pluginLookup := p.config.PluginLookupGlobal
	if pluginLookup == nil {
		return nil
	}

	plugins := pluginLookup.ByKind(pluginlookup.PluginKindHookMetricEmit)
	if len(plugins) < 1 {
		return nil
	}

	metricEmitHooks := make([]rivertype.HookMetricEmit, len(plugins))
	for i, plugin := range plugins {
		metricEmitHooks[i] = plugin.(rivertype.HookMetricEmit) //nolint:forcetypeassert
	}

	return metricEmitHooks
}

func (p *producer) dispatchWork(workCtx context.Context, count int, fetchResultCh chan<- producerFetchResult) {
	// When a queue is paused, innerFetchLoop dispatches with count zero so it can
	// continue servicing state changes without attempting to lock jobs or emit metrics.
	if count <= 0 {
		fetchResultCh <- producerFetchResult{}
		return
	}

	// This intentionally removes any deadlines or cancellation from the parent
	// context because we don't want it to get cancelled if the producer is asked
	// to shut down. In that situation, we want to finish fetching any jobs we are
	// in the midst of fetching, work them, and then stop. Otherwise we'd have a
	// risk of shutting down when we had already fetched jobs in the database,
	// leaving those jobs stranded. We'd then potentially have to release them
	// back to the queue.
	ctx := context.WithoutCancel(workCtx)

	// Maximum size of the `attempted_by` array on each job row. This maximum is
	// rarely hit, but exists to protect against degenerate cases.
	const maxAttemptedBy = 100

	var startedAt time.Time
	if len(p.metricEmitHooks) > 0 {
		startedAt = time.Now()
	}

	res, err := p.pilot.JobGetAvailable(ctx, p.exec, p.state, &riverdriver.JobGetAvailableParams{
		ClientID:       p.config.ClientID,
		Kind:           p.fetchKind,
		MaxAttemptedBy: maxAttemptedBy,
		MaxToLock:      count,
		Now:            p.Time.NowOrNil(),
		Queue:          p.config.Queue,
		ProducerID:     p.id.Load(),
		Schema:         p.config.Schema,
	})
	if err != nil {
		fetchResultCh <- producerFetchResult{err: err}
		return
	}
	if res == nil { // tolerate a pilot returning a nil result when it locks no jobs
		res = &riverdriver.JobGetAvailableResult{}
	}

	if len(p.metricEmitHooks) > 0 {
		p.emitMetric(ctx, &rivertype.HookMetricEmitParams{
			Metric: &rivertype.JobGetAvailableDurationMetric{
				Duration: time.Since(startedAt),
				Queue:    p.config.Queue,
			},
		})
		p.emitMetric(ctx, &rivertype.HookMetricEmitParams{
			Metric: &rivertype.JobGetAvailableCountMetric{
				Count: len(res.Jobs),
				Queue: p.config.Queue,
			},
		})
	}

	fetchResultCh <- producerFetchResult{decodeErrors: res.DecodeErrors, jobs: res.Jobs}
}

func (p *producer) emitMetric(ctx context.Context, params *rivertype.HookMetricEmitParams) {
	for _, hook := range p.metricEmitHooks {
		hook.MetricEmit(ctx, params)
	}
}

// Periodically logs an informational log line giving some insight into the
// current state of the producer.
func (p *producer) heartbeatLogLoop(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	type jobCount struct {
		active int
		ran    uint64
		stuck  int
	}
	var prevCount jobCount
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			curCount := jobCount{
				active: int(p.numJobsActive.Load()),
				ran:    p.numJobsRan.Load(),
				stuck:  int(p.numJobsStuck.Load()),
			}
			if curCount != prevCount {
				p.Logger.InfoContext(ctx, p.Name+": Producer job counts",
					slog.Uint64("num_completed_jobs", curCount.ran),
					slog.Int("num_jobs_running", curCount.active),
					slog.Int("num_jobs_stuck", curCount.stuck),
					slog.String("queue", p.config.Queue),
				)
			}
			prevCount = curCount
		}
	}
}

// startNewExecutors starts an executor for each locked job. A job whose row
// couldn't be decoded isn't worked, but it still gets an executor that fails
// its attempt with the decode error, so that it's retried or discarded
// through the normal error handling path instead of being left running.
func (p *producer) startNewExecutors(workCtx context.Context, jobs []*rivertype.JobRow, decodeErrors map[int64]error, pendingCancelJobs map[int64]struct{}) {
	defaultClientRetryPolicy := retrypolicy.NewDefault(p.Time)

	for _, job := range jobs {
		decodeErr := decodeErrors[job.ID]
		var workUnit workunit.WorkUnit
		if decodeErr == nil {
			if workInfo, ok := p.workers.workersMap[job.Kind]; ok {
				workUnit = workInfo.workUnitFactory.MakeUnit(job)
			}
		}

		// jobCancel will always be called by the executor to prevent leaks.
		jobCtx, jobCancel := context.WithCancelCause(workCtx)

		var executor *jobexecutor.JobExecutor
		executor = baseservice.Init(&p.Archetype, &jobexecutor.JobExecutor{
			CancelFunc:               jobCancel,
			ClientJobTimeout:         p.jobTimeout,
			ClientRetryPolicy:        p.retryPolicy,
			Completer:                p.completer,
			DefaultClientRetryPolicy: defaultClientRetryPolicy,
			ErrorHandler:             p.errorHandler,
			PluginLookupByJob:        p.config.PluginLookupByJob,
			PluginLookupGlobal:       p.config.PluginLookupGlobal,
			JobRow:                   job,
			JobRowDecodeErr:          decodeErr,
			ProducerCallbacks: struct {
				JobDone func(jobRow *rivertype.JobRow)
				Stuck   func(ctx context.Context, jobRow *rivertype.JobRow)
				Unstuck func()
			}{
				JobDone: func(_ *rivertype.JobRow) { p.handleWorkerDone(executor) },
				Stuck:   func(ctx context.Context, jobRow *rivertype.JobRow) { p.handleWorkerStuck(ctx, executor, jobRow) },
				Unstuck: p.handleWorkerUnstuck,
			},
			SchedulerInterval:      p.config.SchedulerInterval,
			StuckThresholdOverride: p.config.JobStuckThreshold,
			WorkUnit:               workUnit,
		})
		p.addActiveJob(job.ID, executor)
		if _, ok := pendingCancelJobs[job.ID]; ok {
			// Cancel before execution so the worker starts with a cancelled context.
			executor.Cancel(workCtx)
		}

		go executor.Execute(jobCtx)
	}

	p.Logger.DebugContext(workCtx, p.Name+": Distributed batch of jobs to executors", "num_jobs", len(jobs))

	p.testSignals.StartedExecutors.Signal(struct{}{})
}

// listeningSession returns the notifier's listening session, or zero if there's
// no notifier.
func (p *producer) listeningSession() int64 {
	if p.config.Notifier == nil {
		return 0
	}
	return p.config.Notifier.ListeningSession()
}

func (p *producer) maxJobsToFetch() int {
	return p.config.MaxWorkers - int(p.numJobsActive.Load())
}

func (p *producer) handleWorkerDone(executor *jobexecutor.JobExecutor) {
	p.jobResultCh <- executor
}

// Cancellation polling is independent of fetching: saturated and paused producers
// must still cancel jobs, including while draining during graceful shutdown.
//
// Without a notifier, polling is the only way to learn about cancellations.
// With one that's listening, it's only a slower fallback. Notifications are lost
// while it isn't, such as while it reconnects, or during a graceful stop, which
// stops it right away. Poll as if there were none then, and once more after it
// starts to listen again, or after that poll failed or missed new jobs.
func (p *producer) pollForJobCancellations(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()

	var (
		lastPoll     = time.Now()
		lastSession  int64 // zero if the next poll may find cancellations that were missed
		tickInterval = min(p.config.NotificationPollInterval, p.config.QueuePollInterval)
	)

	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			interval, session := tickInterval, p.listeningSession()
			if session != 0 && session == lastSession && !p.cancelPollMissedJobs.Load() {
				interval = p.config.NotificationPollInterval
			}
			// Ticks aren't exact, so allow for one that's slightly early.
			if time.Since(lastPoll) < interval-tickInterval/2 {
				continue
			}
			lastPoll, lastSession = time.Now(), session
			p.cancelPollMissedJobs.Store(false)

			if err := p.pollForJobCancellationsOnce(ctx); err != nil {
				lastSession = 0 // poll again on the next tick
				if !errors.Is(context.Cause(ctx), startstop.ErrStop) {
					p.Logger.ErrorContext(ctx, p.Name+": Error fetching job cancellation requests", slog.String("err", err.Error()))
				}
				continue
			}
		}
	}
}

func (p *producer) pollForJobCancellationsOnce(ctx context.Context) error {
	// Snapshot executors rather than IDs. By the time a query returns, a job
	// could have finished and been retried, with a new attempt running under
	// the same ID that must not be cancelled. Cancelling an executor that's
	// already finished only logs a warning.
	p.activeJobsMu.Lock()
	executors := maps.Clone(p.activeJobs)
	p.activeJobsMu.Unlock()
	jobIDs := slices.Collect(maps.Keys(executors))

	// Bound query size (including SQLite's parameter count) and skip database
	// access entirely when there are no active jobs.
	for batch := range slices.Chunk(jobIDs, jobCancelPollBatchSize) {
		cancelIDs, err := timeoututil.WithTimeoutV(ctx, 10*time.Second, p.Name+".pollForJobCancellations", func(ctx context.Context) ([]int64, error) {
			return p.exec.JobGetCancelRequested(ctx, &riverdriver.JobGetCancelRequestedParams{
				ID:     batch,
				Schema: p.config.Schema,
			})
		})
		if err != nil {
			return err
		}

		for _, id := range cancelIDs {
			if executor := executors[id]; executor != nil {
				executor.Cancel(ctx)
			}
		}
	}
	return nil
}

// Without a notifier, polling is the only way to learn about queue setting
// changes. With one, it's a slower fallback because a notification is lost if
// it's sent while the notifier isn't listening, like while it's reconnecting.
// Pause and resume are idempotent, so a change seen by both is applied once.
func (p *producer) pollForSettingChanges(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()

	interval := p.config.QueuePollInterval
	if p.config.Notifier != nil {
		interval = p.config.NotificationPollInterval
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			updatedQueue, err := timeoututil.WithTimeoutV(ctx, 10*time.Second, p.Name+".pollForSettingChanges", func(ctx context.Context) (*rivertype.Queue, error) {
				return p.exec.QueueGet(ctx, &riverdriver.QueueGetParams{
					Name:   p.config.Queue,
					Schema: p.config.Schema,
				})
			})
			if err != nil {
				// Don't log if this is part of a standard shutdown.
				if !errors.Is(context.Cause(ctx), startstop.ErrStop) {
					p.Logger.ErrorContext(ctx, p.Name+": Error fetching queue settings", slog.String("err", err.Error()))
				}
				continue
			}

			if updatedQueue == nil {
				p.Logger.ErrorContext(ctx, p.Name+": Queue row not found when polling for setting changes", slog.String("queue", p.config.Queue))
				continue
			}

			// Reconcile every snapshot with the state the main goroutine actually
			// applied, including notifications received between polls. Comparing
			// only with the last poll would miss a notified pause followed by a
			// lost resume that returns the database to its previous state.
			action := controlActionPause
			if updatedQueue.PausedAt == nil {
				action = controlActionResume
			}
			for _, payload := range []*controlEventPayload{
				{Action: action, Queue: p.config.Queue},
				{Action: controlActionMetadataChanged, Metadata: updatedQueue.Metadata, Queue: p.config.Queue, fromPoll: true},
			} {
				select {
				case p.queueControlCh <- payload:
				default:
					p.Logger.WarnContext(ctx, p.Name+": Queue control notification dropped due to full buffer", slog.String("action", string(payload.Action)))
				}
			}

			p.testSignals.PolledQueueConfig.Signal(struct{}{})
		}
	}
}

func (p *producer) reportProducerStatusLoop(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()

	serviceutil.CancellableSleep(ctx, randutil.DurationBetween(0, time.Second))
	reportTicker := timeutil.NewTickerWithInitialTick(ctx, p.config.ProducerReportInterval)
	for {
		select {
		case <-ctx.Done():
			return
		case <-reportTicker.C:
			p.reportProducerStatusOnce(ctx)
		}
	}
}

func (p *producer) reportProducerStatusOnce(ctx context.Context) {
	err := timeoututil.WithTimeout(ctx, 10*time.Second, p.Name+".reportProducerStatusOnce", func(ctx context.Context) error {
		p.Logger.DebugContext(ctx, p.Name+": Reporting producer status", slog.Int64("id", p.id.Load()), slog.String("queue", p.config.Queue))
		return p.pilot.ProducerKeepAlive(ctx, p.exec, &riverdriver.ProducerKeepAliveParams{
			ID:                    p.id.Load(),
			QueueName:             p.config.Queue,
			Schema:                p.config.Schema,
			StaleUpdatedAtHorizon: p.Time.Now().Add(-p.config.StaleProducerRetentionPeriod),
		})
	})
	if err != nil && errors.Is(context.Cause(ctx), startstop.ErrStop) {
		return
	}
	if err != nil {
		p.Logger.ErrorContext(ctx, p.Name+": Producer status update, error updating in database",
			slog.Int64("id", p.id.Load()),
			slog.String("queue", p.config.Queue),
			slog.String("err", err.Error()),
		)
		return
	}
	p.testSignals.ReportedProducerStatus.Signal(struct{}{})
}

func (p *producer) reportQueueStatusLoop(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()

	serviceutil.CancellableSleep(ctx, randutil.DurationBetween(0, time.Second))
	reportTicker := time.NewTicker(p.config.QueueReportInterval)
	for {
		select {
		case <-ctx.Done():
			reportTicker.Stop()
			return
		case <-reportTicker.C:
			p.reportQueueStatusOnce(ctx)
		}
	}
}

func (p *producer) reportQueueStatusOnce(ctx context.Context) {
	err := timeoututil.WithTimeout(ctx, 10*time.Second, p.Name+".reportQueueStatusOnce", func(ctx context.Context) error {
		p.Logger.DebugContext(ctx, p.Name+": Reporting queue status", slog.String("queue", p.config.Queue))
		_, err := p.exec.QueueCreateOrSetUpdatedAt(ctx, &riverdriver.QueueCreateOrSetUpdatedAtParams{
			Metadata: []byte("{}"),
			Name:     p.config.Queue,
			Now:      p.Time.NowOrNil(),
			Schema:   p.config.Schema,
		})
		return err
	})
	if err != nil && errors.Is(context.Cause(ctx), startstop.ErrStop) {
		return
	}
	if err != nil {
		p.Logger.ErrorContext(ctx, p.Name+": Queue status update, error updating in database", slog.String("err", err.Error()))
		return
	}
	p.testSignals.ReportedQueueStatus.Signal(struct{}{})
}

type producerFetchResult struct {
	decodeErrors map[int64]error
	err          error
	jobs         []*rivertype.JobRow
}

type errorHandlerAdapter struct {
	errorHandler ErrorHandler
}

func (e *errorHandlerAdapter) HandleError(ctx context.Context, job *rivertype.JobRow, err error) *jobexecutor.ErrorHandlerResult {
	result := e.errorHandler.HandleError(ctx, job, err)
	return (*jobexecutor.ErrorHandlerResult)(result)
}

func (e *errorHandlerAdapter) HandlePanic(ctx context.Context, job *rivertype.JobRow, panicVal any, trace string) *jobexecutor.ErrorHandlerResult {
	result := e.errorHandler.HandlePanic(ctx, job, panicVal, trace)
	return (*jobexecutor.ErrorHandlerResult)(result)
}

// metadataEqual compares two JSON byte slices for semantic equality by parsing
// them into maps and re-marshaling them. This handles cases where the JSON is
// equivalent but formatted differently (whitespace, field order, etc).
func metadataEqual(a, b []byte) bool {
	var unmarshaledA, unmarshaledB map[string]any
	if err := json.Unmarshal(a, &unmarshaledA); err != nil {
		return false
	}
	if err := json.Unmarshal(b, &unmarshaledB); err != nil {
		return false
	}
	marshaledA, err := json.Marshal(unmarshaledA)
	if err != nil {
		return false
	}
	marshaledB, err := json.Marshal(unmarshaledB)
	if err != nil {
		return false
	}
	return bytes.Equal(marshaledA, marshaledB)
}
