package river

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/internal/notifier"
	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivershared/baseservice"
	"github.com/riverqueue/river/rivershared/riverpilot"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivershared/testsignal"
	"github.com/riverqueue/river/rivershared/util/testutil"
	"github.com/riverqueue/river/rivertype"
)

type failingControlListener struct {
	riverdriver.Listener

	insertListens   int
	unlistenErr     error
	unlistenedTopic string
}

func (l *failingControlListener) Listen(ctx context.Context, topic string) error {
	if topic == string(notifier.NotificationTopicControl) {
		return errors.New("control subscription failed")
	}
	if topic == string(notifier.NotificationTopicInsert) {
		l.insertListens++
	}
	return l.Listener.Listen(ctx, topic)
}

func (l *failingControlListener) Unlisten(ctx context.Context, topic string) error {
	l.unlistenedTopic = topic
	if l.unlistenErr != nil {
		return l.unlistenErr
	}
	return l.Listener.Unlisten(ctx, topic)
}

type pilotSpy struct {
	riverpilot.StandardPilot

	jobCancelCalls                atomic.Int64
	jobCleanerQueuesExcludedCalls atomic.Int64
	jobDeleteCalls                atomic.Int64
	jobDeleteManyCalls            atomic.Int64
	jobInsertManyCalls            atomic.Int64
	jobInsertManyFastCalls        atomic.Int64
	jobInsertManyFastErr          error
	jobRetryCalls                 atomic.Int64
	pilotInitCalls                atomic.Int64
	producerInitContinue          <-chan struct{}
	producerInitErr               error
	producerInitID                int64
	producerShutdownErr           error

	testSignals pilotSpyTestSignals
}

type pilotSpyTestSignals struct {
	JobGetAvailable          testsignal.TestSignal[struct{}]
	JobSetStateIfRunningMany testsignal.TestSignal[struct{}]
	PeriodicJobGetAll        testsignal.TestSignal[struct{}]
	PeriodicJobKeepAlive     testsignal.TestSignal[struct{}]
	PeriodicJobUpsertMany    testsignal.TestSignal[struct{}]
	PilotInit                testsignal.TestSignal[*riverpilot.PilotInitParams]
	ProducerInit             testsignal.TestSignal[struct{}]
	ProducerKeepAlive        testsignal.TestSignal[struct{}]
	ProducerShutdown         testsignal.TestSignal[*riverpilot.ProducerShutdownParams]
	QueueMetadataChanged     testsignal.TestSignal[struct{}]
}

func (ts *pilotSpyTestSignals) Init(tb testutil.TestingTB) {
	ts.JobGetAvailable.Init(tb)
	ts.JobSetStateIfRunningMany.Init(tb)
	ts.PeriodicJobGetAll.Init(tb)
	ts.PeriodicJobKeepAlive.Init(tb)
	ts.PeriodicJobUpsertMany.Init(tb)
	ts.PilotInit.Init(tb)
	ts.ProducerInit.Init(tb)
	ts.ProducerKeepAlive.Init(tb)
	ts.ProducerShutdown.Init(tb)
	ts.QueueMetadataChanged.Init(tb)
}

func (p *pilotSpy) JobCancel(ctx context.Context, exec riverdriver.Executor, params *riverdriver.JobCancelParams) (*rivertype.JobRow, error) {
	p.jobCancelCalls.Add(1)
	return p.StandardPilot.JobCancel(ctx, exec, params)
}

func (p *pilotSpy) JobCleanerQueuesExcluded() []string {
	p.jobCleanerQueuesExcludedCalls.Add(1)
	return p.StandardPilot.JobCleanerQueuesExcluded()
}

func (p *pilotSpy) JobDelete(ctx context.Context, exec riverdriver.Executor, params *riverdriver.JobDeleteParams) (*rivertype.JobRow, error) {
	p.jobDeleteCalls.Add(1)
	return p.StandardPilot.JobDelete(ctx, exec, params)
}

func (p *pilotSpy) JobDeleteMany(ctx context.Context, exec riverdriver.Executor, params *riverdriver.JobDeleteManyParams) ([]*rivertype.JobRow, error) {
	p.jobDeleteManyCalls.Add(1)
	return p.StandardPilot.JobDeleteMany(ctx, exec, params)
}

func (p *pilotSpy) JobGetAvailable(ctx context.Context, exec riverdriver.Executor, state riverpilot.ProducerState, params *riverdriver.JobGetAvailableParams) (*riverdriver.JobGetAvailableResult, error) {
	p.testSignals.JobGetAvailable.Signal(struct{}{})
	return p.StandardPilot.JobGetAvailable(ctx, exec, state, params)
}

func (p *pilotSpy) JobInsertMany(ctx context.Context, execTx riverdriver.ExecutorTx, params *riverdriver.JobInsertFastManyParams) ([]*riverdriver.JobInsertFastResult, error) {
	p.jobInsertManyCalls.Add(1)
	return p.StandardPilot.JobInsertMany(ctx, execTx, params)
}

func (p *pilotSpy) JobInsertManyFast(ctx context.Context, execTx riverdriver.ExecutorTx, params *riverdriver.JobInsertFastManyParams) (int, error) {
	p.jobInsertManyFastCalls.Add(1)
	if p.jobInsertManyFastErr != nil {
		return 0, p.jobInsertManyFastErr
	}
	return p.StandardPilot.JobInsertManyFast(ctx, execTx, params)
}

func (p *pilotSpy) JobRetry(ctx context.Context, exec riverdriver.Executor, params *riverdriver.JobRetryParams) (*rivertype.JobRow, error) {
	p.jobRetryCalls.Add(1)
	return p.StandardPilot.JobRetry(ctx, exec, params)
}

func (p *pilotSpy) JobSetStateIfRunningMany(ctx context.Context, exec riverdriver.Executor, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
	p.testSignals.JobSetStateIfRunningMany.Signal(struct{}{})
	return p.StandardPilot.JobSetStateIfRunningMany(ctx, exec, params)
}

func (p *pilotSpy) PeriodicJobGetAll(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error) {
	p.testSignals.PeriodicJobGetAll.Signal(struct{}{})
	return p.StandardPilot.PeriodicJobGetAll(ctx, exec, params)
}

func (p *pilotSpy) PeriodicJobKeepAliveAndReap(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobKeepAliveAndReapParams) ([]*riverpilot.PeriodicJob, error) {
	p.testSignals.PeriodicJobKeepAlive.Signal(struct{}{})
	return p.StandardPilot.PeriodicJobKeepAliveAndReap(ctx, exec, params)
}

func (p *pilotSpy) PeriodicJobUpsertMany(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobUpsertManyParams) ([]*riverpilot.PeriodicJob, error) {
	p.testSignals.PeriodicJobUpsertMany.Signal(struct{}{})
	return p.StandardPilot.PeriodicJobUpsertMany(ctx, exec, params)
}

func (p *pilotSpy) PilotInit(archetype *baseservice.Archetype, params *riverpilot.PilotInitParams) {
	p.pilotInitCalls.Add(1)
	p.testSignals.PilotInit.Signal(params)
	p.StandardPilot.PilotInit(archetype, params)
}

func (p *pilotSpy) ProducerInit(ctx context.Context, exec riverdriver.Executor, params *riverpilot.ProducerInitParams) (int64, riverpilot.ProducerState, error) {
	p.testSignals.ProducerInit.Signal(struct{}{})
	if p.producerInitContinue != nil {
		select {
		case <-ctx.Done():
			return 0, nil, ctx.Err()
		case <-p.producerInitContinue:
		}
	}
	if p.producerInitErr != nil {
		return p.producerInitID, nil, p.producerInitErr
	}
	return p.StandardPilot.ProducerInit(ctx, exec, params)
}

func (p *pilotSpy) ProducerKeepAlive(ctx context.Context, exec riverdriver.Executor, params *riverdriver.ProducerKeepAliveParams) error {
	p.testSignals.ProducerKeepAlive.Signal(struct{}{})
	return p.StandardPilot.ProducerKeepAlive(ctx, exec, params)
}

func (p *pilotSpy) ProducerShutdown(ctx context.Context, exec riverdriver.Executor, params *riverpilot.ProducerShutdownParams) error {
	p.testSignals.ProducerShutdown.Signal(params)
	if p.producerShutdownErr != nil {
		return p.producerShutdownErr
	}
	return p.StandardPilot.ProducerShutdown(ctx, exec, params)
}

func (p *pilotSpy) QueueMetadataChanged(ctx context.Context, exec riverdriver.Executor, params *riverpilot.QueueMetadataChangedParams) error {
	p.testSignals.QueueMetadataChanged.Signal(struct{}{})
	return p.StandardPilot.QueueMetadataChanged(ctx, exec, params)
}

// pilotWithoutJobDeleter hides PilotJobDeleter to simulate a pilot built
// against a River version from before it existed.
type pilotWithoutJobDeleter struct {
	riverpilot.Pilot
}

func Test_Client_PilotUsage(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	setup := func(t *testing.T, configMutate func(*Config)) (*Client[pgx.Tx], *pilotSpy) {
		t.Helper()

		var (
			dbPool = riversharedtest.DBPool(ctx, t)
			driver = riverpgxv5.New(dbPool)
			schema = riverdbtest.TestSchema(ctx, t, driver, nil)
			config = newTestConfig(t, schema)
		)

		if configMutate != nil {
			configMutate(config)
		}

		pilot := &pilotSpy{}
		pilot.testSignals.Init(t)
		pluginDriver := newDriverWithPlugin(t, dbPool)
		pluginDriver.pilot = pilot

		client, err := NewClient(pluginDriver, config)
		require.NoError(t, err)

		return client, pilot
	}

	withClientTx := func(t *testing.T, client *Client[pgx.Tx], callback func(tx pgx.Tx)) {
		t.Helper()

		exec := client.Driver().GetExecutor()
		execTx, err := exec.Begin(ctx)
		require.NoError(t, err)

		committed := false
		t.Cleanup(func() {
			if !committed {
				_ = execTx.Rollback(ctx)
			}
		})

		tx := client.Driver().UnwrapTx(execTx)
		callback(tx)

		require.NoError(t, execTx.Commit(ctx))
		committed = true
	}

	t.Run("InitUsesPilot", func(t *testing.T) {
		t.Parallel()

		client, pilot := setup(t, nil)
		require.NotNil(t, client)
		require.Equal(t, int64(1), pilot.jobCleanerQueuesExcludedCalls.Load())
		require.Equal(t, int64(1), pilot.pilotInitCalls.Load())
		pilotInitParams := pilot.testSignals.PilotInit.WaitOrTimeout()
		require.Equal(t, producerReportIntervalDefault, pilotInitParams.ProducerReportInterval)
	})

	t.Run("JobCancelUsesPilot", func(t *testing.T) {
		t.Parallel()

		client, pilot := setup(t, nil)

		insertRes, err := client.Insert(ctx, noOpArgs{}, &InsertOpts{
			ScheduledAt: time.Now().Add(5 * time.Minute),
		})
		require.NoError(t, err)

		_, err = client.JobCancel(ctx, insertRes.Job.ID)
		require.NoError(t, err)
		require.Equal(t, int64(1), pilot.jobCancelCalls.Load())
	})

	t.Run("JobCancelTxUsesPilot", func(t *testing.T) {
		t.Parallel()

		client, pilot := setup(t, nil)

		insertRes, err := client.Insert(ctx, noOpArgs{}, &InsertOpts{
			ScheduledAt: time.Now().Add(5 * time.Minute),
		})
		require.NoError(t, err)

		withClientTx(t, client, func(tx pgx.Tx) {
			_, err = client.JobCancelTx(ctx, tx, insertRes.Job.ID)
			require.NoError(t, err)
			require.Equal(t, int64(1), pilot.jobCancelCalls.Load())
		})
	})

	t.Run("JobDeleteManyTxUsesPilot", func(t *testing.T) {
		t.Parallel()

		client, pilot := setup(t, nil)

		insertRes, err := client.Insert(ctx, noOpArgs{}, nil)
		require.NoError(t, err)

		withClientTx(t, client, func(tx pgx.Tx) {
			deleteRes, err := client.JobDeleteManyTx(ctx, tx, NewJobDeleteManyParams().IDs(insertRes.Job.ID))
			require.NoError(t, err)
			require.Len(t, deleteRes.Jobs, 1)
			require.Equal(t, int64(1), pilot.jobDeleteManyCalls.Load())
		})
	})

	t.Run("JobDeleteManyUsesPilot", func(t *testing.T) {
		t.Parallel()

		client, pilot := setup(t, nil)

		insertRes, err := client.Insert(ctx, noOpArgs{}, nil)
		require.NoError(t, err)

		deleteRes, err := client.JobDeleteMany(ctx, NewJobDeleteManyParams().IDs(insertRes.Job.ID))
		require.NoError(t, err)
		require.Len(t, deleteRes.Jobs, 1)
		require.Equal(t, int64(1), pilot.jobDeleteManyCalls.Load())
	})

	t.Run("JobDeleteTxUsesPilot", func(t *testing.T) {
		t.Parallel()

		client, pilot := setup(t, nil)

		insertRes, err := client.Insert(ctx, noOpArgs{}, nil)
		require.NoError(t, err)

		withClientTx(t, client, func(tx pgx.Tx) {
			_, err = client.JobDeleteTx(ctx, tx, insertRes.Job.ID)
			require.NoError(t, err)
			require.Equal(t, int64(1), pilot.jobDeleteCalls.Load())
		})
	})

	t.Run("JobDeleteUsesExecutorFallbackForPilotWithoutJobDeleter", func(t *testing.T) {
		t.Parallel()

		var (
			dbPool       = riversharedtest.DBPool(ctx, t)
			driver       = riverpgxv5.New(dbPool)
			schema       = riverdbtest.TestSchema(ctx, t, driver, nil)
			pilot        = &pilotWithoutJobDeleter{Pilot: &pilotSpy{}}
			pluginDriver = newDriverWithPlugin(t, dbPool)
		)
		pluginDriver.pilot = pilot

		_, implementsJobDeleter := riverpilot.Pilot(pilot).(riverpilot.PilotJobDeleter)
		require.False(t, implementsJobDeleter)

		client, err := NewClient(pluginDriver, newTestConfig(t, schema))
		require.NoError(t, err)

		insertRes1, err := client.Insert(ctx, noOpArgs{}, nil)
		require.NoError(t, err)
		insertRes2, err := client.Insert(ctx, noOpArgs{}, nil)
		require.NoError(t, err)

		_, err = client.JobDelete(ctx, insertRes1.Job.ID)
		require.NoError(t, err)

		deleteRes, err := client.JobDeleteMany(ctx, NewJobDeleteManyParams().IDs(insertRes2.Job.ID))
		require.NoError(t, err)
		require.Len(t, deleteRes.Jobs, 1)

		_, err = client.JobGet(ctx, insertRes1.Job.ID)
		require.ErrorIs(t, err, ErrNotFound)
		_, err = client.JobGet(ctx, insertRes2.Job.ID)
		require.ErrorIs(t, err, ErrNotFound)
	})

	t.Run("JobDeleteUsesPilot", func(t *testing.T) {
		t.Parallel()

		client, pilot := setup(t, nil)

		insertRes, err := client.Insert(ctx, noOpArgs{}, nil)
		require.NoError(t, err)

		_, err = client.JobDelete(ctx, insertRes.Job.ID)
		require.NoError(t, err)
		require.Equal(t, int64(1), pilot.jobDeleteCalls.Load())
	})

	t.Run("JobInsertManyFastPropagatesPilotErrors", func(t *testing.T) {
		t.Parallel()

		client, pilot := setup(t, nil)
		pilot.jobInsertManyFastErr = errors.New("insert failed")
		params := []InsertManyParams{{Args: noOpArgs{}}}
		_, err := client.InsertManyFast(ctx, params)
		require.ErrorIs(t, err, pilot.jobInsertManyFastErr)
		withClientTx(t, client, func(tx pgx.Tx) {
			_, err := client.InsertManyFastTx(ctx, tx, params)
			require.ErrorIs(t, err, pilot.jobInsertManyFastErr)
		})
	})

	t.Run("JobInsertManyFastTxUsesPilot", func(t *testing.T) {
		t.Parallel()

		client, pilot := setup(t, nil)

		withClientTx(t, client, func(tx pgx.Tx) {
			count, err := client.InsertManyFastTx(ctx, tx, []InsertManyParams{{Args: noOpArgs{}}, {Args: noOpArgs{}}})
			require.NoError(t, err)
			require.Equal(t, 2, count)
			require.Equal(t, int64(1), pilot.jobInsertManyFastCalls.Load())
		})
	})

	t.Run("JobInsertManyFastUsesPilot", func(t *testing.T) {
		t.Parallel()

		client, pilot := setup(t, nil)

		count, err := client.InsertManyFast(ctx, []InsertManyParams{{Args: noOpArgs{}}, {Args: noOpArgs{}}})
		require.NoError(t, err)
		require.Equal(t, 2, count)
		require.Equal(t, int64(1), pilot.jobInsertManyFastCalls.Load())
	})

	t.Run("JobInsertManyUsesPilot", func(t *testing.T) {
		t.Parallel()

		client, pilot := setup(t, nil)

		_, err := client.Insert(ctx, noOpArgs{}, nil)
		require.NoError(t, err)
		require.Equal(t, int64(1), pilot.jobInsertManyCalls.Load())
	})

	t.Run("JobRetryUsesPilot", func(t *testing.T) {
		t.Parallel()

		client, pilot := setup(t, nil)

		insertRes, err := client.Insert(ctx, noOpArgs{}, &InsertOpts{
			ScheduledAt: time.Now().Add(5 * time.Minute),
		})
		require.NoError(t, err)

		_, err = client.JobRetry(ctx, insertRes.Job.ID)
		require.NoError(t, err)
		require.Equal(t, int64(1), pilot.jobRetryCalls.Load())
	})

	t.Run("JobRetryTxUsesPilot", func(t *testing.T) {
		t.Parallel()

		client, pilot := setup(t, nil)

		insertRes, err := client.Insert(ctx, noOpArgs{}, &InsertOpts{
			ScheduledAt: time.Now().Add(5 * time.Minute),
		})
		require.NoError(t, err)

		withClientTx(t, client, func(tx pgx.Tx) {
			_, err = client.JobRetryTx(ctx, tx, insertRes.Job.ID)
			require.NoError(t, err)
			require.Equal(t, int64(1), pilot.jobRetryCalls.Load())
		})
	})

	t.Run("PeriodicJobsUsePilot", func(t *testing.T) {
		t.Parallel()

		client, pilot := setup(t, func(config *Config) {
			config.PeriodicJobs = []*PeriodicJob{
				NewPeriodicJob(PeriodicInterval(time.Second), func() (JobArgs, *InsertOpts) {
					return noOpArgs{}, nil
				}, &PeriodicJobOpts{
					ID:         "pilot_periodic_job",
					RunOnStart: true,
				}),
			}
		})

		client.testSignals.Init(t)
		pilot.testSignals.Init(t)

		startClient(ctx, t, client)
		client.queueMaintainerLeader.TestSignals.ElectedLeader.WaitOrTimeout()

		pilot.testSignals.PeriodicJobGetAll.WaitOrTimeout()
		pilot.testSignals.PeriodicJobUpsertMany.WaitOrTimeout()
		pilot.testSignals.PeriodicJobKeepAlive.WaitOrTimeout()
	})

	t.Run("ProducerAndCompleterUsePilot", func(t *testing.T) {
		t.Parallel()

		client, pilot := setup(t, nil)

		jobDone := make(chan struct{})

		type JobArgs struct {
			testutil.JobArgsReflectKind[JobArgs]
		}

		AddWorker(client.config.Workers, WorkFunc(func(ctx context.Context, job *Job[JobArgs]) error {
			close(jobDone)
			return nil
		}))

		pilot.testSignals.Init(t)

		require.NoError(t, client.Start(ctx))

		stopOnce := sync.Once{}
		stopClient := func() {
			stopOnce.Do(func() {
				stopCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				require.NoError(t, client.Stop(stopCtx))
			})
		}
		t.Cleanup(stopClient)

		insertRes, err := client.Insert(ctx, &JobArgs{}, nil)
		require.NoError(t, err)

		riversharedtest.WaitOrTimeout(t, jobDone)
		require.NotZero(t, insertRes.Job.ID)

		pilot.testSignals.JobGetAvailable.WaitOrTimeout()
		pilot.testSignals.JobSetStateIfRunningMany.WaitOrTimeout()
		pilot.testSignals.ProducerInit.WaitOrTimeout()
		pilot.testSignals.ProducerKeepAlive.WaitOrTimeout()
		pilot.testSignals.QueueMetadataChanged.WaitOrTimeout()

		stopClient()

		pilot.testSignals.ProducerShutdown.WaitOrTimeout()
	})

	t.Run("QueueAddCleansUpFailedProducerStartup", func(t *testing.T) {
		t.Parallel()

		client, pilot := setup(t, nil)
		startClient(ctx, t, client)

		startupErr := errors.New("producer startup failed")
		pilot.producerInitErr = startupErr
		pilot.producerInitID = 123

		err := client.Queues().Add("dynamic_queue", QueueConfig{MaxWorkers: 1})
		require.ErrorIs(t, err, startupErr)
		require.Equal(t, int64(123), pilot.testSignals.ProducerShutdown.WaitOrTimeout().ProducerID)

		pilot.producerInitErr = nil
		require.NoError(t, client.Queues().Add("dynamic_queue", QueueConfig{MaxWorkers: 1}))
	})

	t.Run("QueueAddHandlesPauseDuringProducerInit", func(t *testing.T) {
		t.Parallel()

		client, pilot := setup(t, func(config *Config) {
			config.FetchPollInterval = time.Hour
			config.queuePollInterval = time.Hour
		})
		client.driver = NewDriverWithoutListenNotify(riversharedtest.DBPool(ctx, t))
		// Only the dynamically added queue should signal initialization or fetches.
		require.NoError(t, client.Queues().Remove(ctx, QueueDefault))
		startClient(ctx, t, client)

		paused, unsubscribe := client.Subscribe(EventKindQueuePaused)
		defer unsubscribe()

		resumeInit := make(chan struct{})
		pilot.producerInitContinue = resumeInit
		var added testsignal.TestSignal[error]
		added.Init(t)
		go func() {
			added.Signal(client.Queues().Add("dynamic_queue", QueueConfig{MaxWorkers: 1}))
		}()

		// The initial settings read has completed, but startup hasn't.
		pilot.testSignals.ProducerInit.WaitOrTimeout()
		err := client.QueuePause(ctx, "dynamic_queue", nil)
		close(resumeInit)
		require.NoError(t, err)
		require.NoError(t, added.WaitOrTimeout())
		require.Equal(t, "dynamic_queue", riversharedtest.WaitOrTimeout(t, paused).Queue.Name)
		pilot.testSignals.JobGetAvailable.RequireEmpty()

		require.NoError(t, client.QueueResume(ctx, "dynamic_queue", nil))
		pilot.testSignals.JobGetAvailable.WaitOrTimeout()
	})

	t.Run("QueueAddReleasesPartialSubscription", func(t *testing.T) {
		t.Parallel()

		client, pilot := setup(t, nil)
		startClient(ctx, t, client)

		// Use a fresh notifier so the existing queue's subscriptions don't
		// prevent Listen from reaching the driver.
		listener := &failingControlListener{
			Listener:    client.Driver().GetListener(&riverdriver.GetListenenerParams{Schema: client.config.Schema}),
			unlistenErr: errors.New("insert unlisten failed"),
		}
		client.notifier = notifier.New(&client.baseService.Archetype, listener)
		err := client.Queues().Add("dynamic_queue", QueueConfig{MaxWorkers: 1})
		require.ErrorContains(t, err, "control subscription failed")
		require.Equal(t, string(notifier.NotificationTopicInsert), listener.unlistenedTopic)
		require.Equal(t, "dynamic_queue", pilot.testSignals.ProducerShutdown.WaitOrTimeout().Queue)
		require.ErrorIs(t, client.Queues().Remove(ctx, "dynamic_queue"), &QueueNotFoundError{})

		// A leaked local subscription would suppress the next insert LISTEN.
		listener.unlistenErr = nil
		require.ErrorContains(t, client.Queues().Add("dynamic_queue", QueueConfig{MaxWorkers: 1}), "control subscription failed")
		require.Equal(t, 2, listener.insertListens)
	})

	t.Run("QueueAddRetainsProducerUntilCleanupSucceeds", func(t *testing.T) {
		t.Parallel()

		client, pilot := setup(t, nil)
		startClient(ctx, t, client)

		startupErr := errors.New("producer startup failed")
		cleanupErr := errors.New("producer cleanup failed")
		pilot.producerInitErr = startupErr
		pilot.producerInitID = 123
		pilot.producerShutdownErr = cleanupErr

		err := client.Queues().Add("dynamic_queue", QueueConfig{MaxWorkers: 1})
		var queueAddCleanupErr *QueueAddCleanupError
		require.ErrorAs(t, err, &queueAddCleanupErr)
		require.ErrorIs(t, err, startupErr)
		require.ErrorIs(t, err, cleanupErr)

		err = client.Queues().Add("dynamic_queue", QueueConfig{MaxWorkers: 1})
		require.ErrorIs(t, err, &QueueAlreadyAddedError{})

		require.Equal(t, "dynamic_queue", queueAddCleanupErr.Name)
		require.ErrorIs(t, client.Queues().Remove(ctx, "dynamic_queue"), cleanupErr)

		pilot.producerShutdownErr = nil
		require.NoError(t, client.Stop(ctx))
		pilot.producerInitErr = nil
		require.NoError(t, client.Start(ctx))
		require.NotContains(t, client.producersByQueueName, "dynamic_queue")
		require.ErrorIs(t, client.Queues().Add("dynamic_queue", QueueConfig{MaxWorkers: 1}), &QueueAlreadyAddedError{})

		require.NoError(t, client.Queues().Remove(ctx, "dynamic_queue"))

		require.NoError(t, client.Queues().Add("dynamic_queue", QueueConfig{MaxWorkers: 1}))
	})

	t.Run("QueueAddWithoutProducerIDSkipsCleanup", func(t *testing.T) {
		t.Parallel()

		client, pilot := setup(t, nil)
		startClient(ctx, t, client)

		pilot.producerInitErr = errors.New("conn closed")
		require.ErrorIs(t, client.Queues().Add("dynamic_queue", QueueConfig{MaxWorkers: 1}), pilot.producerInitErr)
		pilot.testSignals.ProducerShutdown.RequireEmpty()

		pilot.producerInitErr = nil
		require.NoError(t, client.Queues().Add("dynamic_queue", QueueConfig{MaxWorkers: 1}))
	})
}
