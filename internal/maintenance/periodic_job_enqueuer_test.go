package maintenance

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/riverqueue/river/internal/dbunique"
	"github.com/riverqueue/river/internal/pluginlookup"
	"github.com/riverqueue/river/internal/rivercommon"
	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivershared/riverpilot"
	"github.com/riverqueue/river/rivershared/riversharedmaintenance"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivershared/startstop"
	"github.com/riverqueue/river/rivershared/startstoptest"
	"github.com/riverqueue/river/rivershared/testsignal"
	"github.com/riverqueue/river/rivershared/util/randutil"
	"github.com/riverqueue/river/rivershared/util/sliceutil"
	"github.com/riverqueue/river/rivertype"
)

func TestPeriodicJob(t *testing.T) {
	t.Parallel()

	validPeriodicJob := func() *PeriodicJob {
		return &PeriodicJob{
			ConstructorFunc: func() (*rivertype.JobInsertParams, error) { return nil, nil },
			ScheduleFunc:    func(t time.Time) time.Time { return time.Time{} },
		}
	}

	t.Run("Valid", func(t *testing.T) {
		t.Parallel()

		require.NoError(t, validPeriodicJob().validate())
	})

	t.Run("IDTooLong", func(t *testing.T) {
		t.Parallel()

		periodicJob := validPeriodicJob()
		periodicJob.ID = strings.Repeat("a", 128)
		require.EqualError(t, periodicJob.validate(), "PeriodicJob.ID must be less than 128 characters")
	})

	t.Run("IDIllegalCharacters", func(t *testing.T) {
		t.Parallel()

		periodicJob := validPeriodicJob()
		periodicJob.ID = "shouldn't have spaces and stuff"
		require.EqualError(t, periodicJob.validate(), `PeriodicJob.ID "shouldn't have spaces and stuff" should match regex `+rivercommon.UserSpecifiedIDOrKindRE.String())
	})

	t.Run("ConstructorFuncMissing", func(t *testing.T) {
		t.Parallel()

		periodicJob := validPeriodicJob()
		periodicJob.ConstructorFunc = nil
		require.EqualError(t, periodicJob.validate(), "PeriodicJob.ConstructorFunc must be set")
	})

	t.Run("ScheduleFuncMissing", func(t *testing.T) {
		t.Parallel()

		periodicJob := validPeriodicJob()
		periodicJob.ScheduleFunc = nil
		require.EqualError(t, periodicJob.validate(), "PeriodicJob.ScheduleFunc must be set")
	})
}

type noOpArgs struct{}

func (noOpArgs) Kind() string { return "no_op" }

func TestPeriodicJobEnqueuer(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	type testBundle struct {
		exec                 riverdriver.Executor
		notificationsByQueue map[string]int
		pilotMock            *PilotPeriodicJobMock
		schema               string
		waitChan             chan (struct{})
	}

	stubSvc := &riversharedtest.TimeStub{}
	stubSvc.StubNow(time.Now().UTC())

	jobConstructorWithQueueFunc := func(name string, unique bool, queue string) func() (*rivertype.JobInsertParams, error) {
		return func() (*rivertype.JobInsertParams, error) {
			params := &rivertype.JobInsertParams{
				Args:        noOpArgs{},
				EncodedArgs: []byte("{}"),
				Kind:        name,
				MaxAttempts: rivercommon.MaxAttemptsDefault,
				Priority:    rivercommon.PriorityDefault,
				Queue:       queue,
				State:       rivertype.JobStateAvailable,
			}
			if unique {
				uniqueOpts := &dbunique.UniqueOpts{ByArgs: true}
				var err error
				params.UniqueKey, err = dbunique.UniqueKey(stubSvc, uniqueOpts, params)
				if err != nil {
					return nil, err
				}

				params.UniqueStates = uniqueOpts.StateBitmask()
			}

			return params, nil
		}
	}

	jobConstructorFunc := func(name string, unique bool) func() (*rivertype.JobInsertParams, error) {
		return jobConstructorWithQueueFunc(name, unique, rivercommon.QueueDefault)
	}

	periodicIntervalSchedule := func(d time.Duration) func(time.Time) time.Time {
		return func(t time.Time) time.Time {
			return t.Add(d)
		}
	}

	// A simplified version of `Client.insertMany` that only inserts jobs directly
	// via the driver instead of using the pilot.
	makeInsertFunc := func(schema string) func(ctx context.Context, execTx riverdriver.ExecutorTx, insertParams []*rivertype.JobInsertParams) ([]*rivertype.JobInsertResult, error) {
		return func(ctx context.Context, tx riverdriver.ExecutorTx, insertParams []*rivertype.JobInsertParams) ([]*rivertype.JobInsertResult, error) {
			_, err := tx.JobInsertFastMany(ctx, &riverdriver.JobInsertFastManyParams{
				Jobs: sliceutil.Map(insertParams, func(params *rivertype.JobInsertParams) *riverdriver.JobInsertFastParams {
					return (*riverdriver.JobInsertFastParams)(params)
				}),
				Schema: schema,
			})
			return nil, err
		}
	}

	setup := func(t *testing.T) (*PeriodicJobEnqueuer, *testBundle) {
		t.Helper()

		var (
			dbPool = riversharedtest.DBPool(ctx, t)
			driver = riverpgxv5.New(dbPool)
			schema = riverdbtest.TestSchema(ctx, t, driver, nil)
		)

		bundle := &testBundle{
			exec:                 riverpgxv5.New(dbPool).GetExecutor(),
			notificationsByQueue: make(map[string]int),
			pilotMock:            NewPilotPeriodicJobMock(),
			schema:               schema,
			waitChan:             make(chan struct{}),
		}

		svc, err := NewPeriodicJobEnqueuer(riversharedtest.BaseServiceArchetype(t), &PeriodicJobEnqueuerConfig{
			Insert: makeInsertFunc(schema),
			Pilot:  bundle.pilotMock,
			Schema: schema,
		}, bundle.exec)
		require.NoError(t, err)
		svc.StaggerStartupDisable(true)
		svc.TestSignals.Init(t)

		return svc, bundle
	}

	requireNJobs := func(t *testing.T, bundle *testBundle, kind string, expectedNumJobs int) []*rivertype.JobRow {
		t.Helper()

		jobs, err := bundle.exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
			Kind:   []string{kind},
			Schema: bundle.schema,
		})
		require.NoError(t, err)
		require.Len(t, jobs, expectedNumJobs, "Expected to find exactly %d job(s) of kind: %s, but found %d", expectedNumJobs, kind, len(jobs))

		return jobs
	}

	startService := func(t *testing.T, svc *PeriodicJobEnqueuer) {
		t.Helper()

		require.NoError(t, svc.Start(ctx))
		t.Cleanup(svc.Stop)

		riversharedtest.WaitOrTimeout(t, startstop.WaitAllStartedC(svc))
	}

	t.Run("StartStopStress", func(t *testing.T) {
		t.Parallel()

		svc, _ := setup(t)
		svc.Logger = riversharedtest.LoggerWarn(t)         // loop started/stop log is very noisy; suppress
		svc.TestSignals = PeriodicJobEnqueuerTestSignals{} // deinit so channels don't fill

		startstoptest.Stress(ctx, t, svc)
	})

	// This test run is somewhat susceptible to the "ready margin" applied on
	// enqueuer loops to find jobs that aren't quite ready yet, but close
	// enough. The 500 ms/1500 ms job types can have their ready times diverge
	// slightly as they're enqueued separately. Usually they're ~identical, but
	// a large enough divergence which can occur with `-race` and a hundred test
	// iterations can cause the test to fail as an expected job wasn't enqueued
	// on the expected loop. The ready margin is currently high enough (100 ms)
	// that this problem won't occur, but in case it's ever substantially
	// lowered, this test will need to be rewritten.
	t.Run("EnqueuesPeriodicJobs", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)

		_, err := svc.AddManySafely([]*PeriodicJob{
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms", false)},
			{ScheduleFunc: periodicIntervalSchedule(1500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_1500ms", false)},
		})
		require.NoError(t, err)

		startService(t, svc)

		// Should be no jobs to start.
		requireNJobs(t, bundle, "periodic_job_500ms", 0)

		svc.TestSignals.InsertedJobs.WaitOrTimeout()
		insertedPeriodicJobs := requireNJobs(t, bundle, "periodic_job_500ms", 1)

		require.Empty(t, gjson.GetBytes(insertedPeriodicJobs[0].Metadata, rivercommon.MetadataKeyPeriodicJobID).Str) // no metadata set without periodic job ID

		svc.TestSignals.InsertedJobs.WaitOrTimeout()
		requireNJobs(t, bundle, "periodic_job_500ms", 2)

		svc.TestSignals.InsertedJobs.WaitOrTimeout()
		requireNJobs(t, bundle, "periodic_job_500ms", 3)
		requireNJobs(t, bundle, "periodic_job_1500ms", 1)
	})

	t.Run("SetsPeriodicMetadataAttribute", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)

		jobConstructorWithMetadata := func(name string, metadata []byte) func() (*rivertype.JobInsertParams, error) {
			return func() (*rivertype.JobInsertParams, error) {
				params, err := jobConstructorFunc(name, false)()
				if err != nil {
					return nil, err
				}
				params.Metadata = metadata
				return params, nil
			}
		}

		_, err := svc.AddManySafely([]*PeriodicJob{
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorWithMetadata("p_md_nil", nil)},
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorWithMetadata("p_md_empty_string", []byte(""))},
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorWithMetadata("p_md_empty_obj", []byte("{}"))},
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorWithMetadata("p_md_existing", []byte(`{"key": "value"}`))},
		})
		require.NoError(t, err)

		startService(t, svc)

		svc.TestSignals.InsertedJobs.WaitOrTimeout()

		assertMetadata := func(name string, expected string) {
			job := requireNJobs(t, bundle, name, 1)[0]
			require.JSONEq(t, expected, string(job.Metadata))
		}

		assertMetadata("p_md_nil", `{"periodic": true}`)
		assertMetadata("p_md_empty_string", `{"periodic": true}`)
		assertMetadata("p_md_empty_obj", `{"periodic": true}`)
		assertMetadata("p_md_existing", `{"key": "value", "periodic": true}`)
	})

	t.Run("SetsScheduledAtAccordingToExpectedNextRunAt", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)

		_, err := svc.AddManySafely([]*PeriodicJob{
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms", false), RunOnStart: true},
		})
		require.NoError(t, err)

		startService(t, svc)

		svc.TestSignals.InsertedJobs.WaitOrTimeout()
		job1 := requireNJobs(t, bundle, "periodic_job_500ms", 1)[0]
		require.Equal(t, rivertype.JobStateAvailable, job1.State)
		require.WithinDuration(t, time.Now(), job1.ScheduledAt, 1*time.Second)

		svc.TestSignals.InsertedJobs.WaitOrTimeout()
		job2 := requireNJobs(t, bundle, "periodic_job_500ms", 2)[1] // ordered by ID

		// The new `scheduled_at` is *exactly* the original `scheduled_at` plus
		// 500 milliseconds because the enqueuer used the target next run time
		// to calculate the new `scheduled_at`.
		require.Equal(t, job1.ScheduledAt.Add(500*time.Millisecond), job2.ScheduledAt)

		require.Equal(t, rivertype.JobStateAvailable, job2.State)
	})

	t.Run("RespectsJobUniqueness", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)

		_, err := svc.AddManySafely([]*PeriodicJob{
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("unique_periodic_job_500ms", true)},
		})
		require.NoError(t, err)

		startService(t, svc)

		// Should be no jobs to start.
		requireNJobs(t, bundle, "unique_periodic_job_500ms", 0)

		svc.TestSignals.InsertedJobs.WaitOrTimeout()
		requireNJobs(t, bundle, "unique_periodic_job_500ms", 1)

		// Another insert was attempted, but there's still only one job due to
		// uniqueness conditions.
		svc.TestSignals.InsertedJobs.WaitOrTimeout()
		requireNJobs(t, bundle, "unique_periodic_job_500ms", 1)

		svc.TestSignals.InsertedJobs.WaitOrTimeout()
		requireNJobs(t, bundle, "unique_periodic_job_500ms", 1)
	})

	t.Run("RunOnStart", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)

		_, err := svc.AddManySafely([]*PeriodicJob{
			{ScheduleFunc: periodicIntervalSchedule(5 * time.Second), ConstructorFunc: jobConstructorFunc("periodic_job_5s", false), RunOnStart: true},
			{ScheduleFunc: periodicIntervalSchedule(5 * time.Second), ConstructorFunc: jobConstructorFunc("unique_periodic_job_5s", true), RunOnStart: true},
		})
		require.NoError(t, err)

		start := time.Now()
		startService(t, svc)

		svc.TestSignals.InsertedJobs.WaitOrTimeout()
		requireNJobs(t, bundle, "periodic_job_5s", 1)
		requireNJobs(t, bundle, "unique_periodic_job_5s", 1)

		// Should've happened quite quickly.
		require.WithinDuration(t, time.Now(), start, 1*time.Second)
	})

	t.Run("ErrNoJobToInsert", func(t *testing.T) {
		t.Parallel()

		svc, _ := setup(t)

		_, err := svc.AddManySafely([]*PeriodicJob{
			// skip this insert when it returns nil:
			{ScheduleFunc: periodicIntervalSchedule(time.Second), ConstructorFunc: func() (*rivertype.JobInsertParams, error) {
				return nil, ErrNoJobToInsert
			}, RunOnStart: true},
		})
		require.NoError(t, err)

		startService(t, svc)

		svc.TestSignals.SkippedJob.WaitOrTimeout()
	})

	t.Run("InitialScheduling", func(t *testing.T) {
		t.Parallel()

		svc, _ := setup(t)

		now := svc.Time.StubNow(time.Now())

		svc.periodicJobs = make(map[rivertype.PeriodicJobHandle]*PeriodicJob)
		periodicJobHandles, err := svc.AddManySafely([]*PeriodicJob{
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms", false)},
			{ScheduleFunc: periodicIntervalSchedule(1500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_1500ms", false)},
			{ScheduleFunc: periodicIntervalSchedule(5 * time.Second), ConstructorFunc: jobConstructorFunc("periodic_job_5s", false)},
			{ScheduleFunc: periodicIntervalSchedule(15 * time.Minute), ConstructorFunc: jobConstructorFunc("periodic_job_15m", false)},
			{ScheduleFunc: periodicIntervalSchedule(3 * time.Hour), ConstructorFunc: jobConstructorFunc("periodic_job_3h", false)},
			{ScheduleFunc: periodicIntervalSchedule(7 * 24 * time.Hour), ConstructorFunc: jobConstructorFunc("periodic_job_7d", false)},
		})
		require.NoError(t, err)

		startService(t, svc)

		svc.TestSignals.EnteredLoop.WaitOrTimeout()

		require.Equal(t, now.Add(500*time.Millisecond), svc.periodicJobs[periodicJobHandles[0]].nextRunAt)
		require.Equal(t, now.Add(1500*time.Millisecond), svc.periodicJobs[periodicJobHandles[1]].nextRunAt)
		require.Equal(t, now.Add(5*time.Second), svc.periodicJobs[periodicJobHandles[2]].nextRunAt)
		require.Equal(t, now.Add(15*time.Minute), svc.periodicJobs[periodicJobHandles[3]].nextRunAt)
		require.Equal(t, now.Add(3*time.Hour), svc.periodicJobs[periodicJobHandles[4]].nextRunAt)
		require.Equal(t, now.Add(7*24*time.Hour), svc.periodicJobs[periodicJobHandles[5]].nextRunAt)

		// Schedules a job for the distant future. This is so that we can remove
		// jobs from the running and verify that waiting until each successive
		// periodic job really works.
		scheduleDistantFuture := func(periodicJob *PeriodicJob) {
			// It may feel a little heavy-handed to stop and start the service
			// for each job we check, but the alternative is an internal locking
			// system needed for the tests only because modifying a job while
			// the service is running will be detected by `-race`.
			svc.Stop()

			periodicJob.ScheduleFunc = periodicIntervalSchedule(365 * 24 * time.Hour)

			require.NoError(t, svc.Start(ctx))
			svc.TestSignals.EnteredLoop.WaitOrTimeout()
		}

		require.Equal(t, 500*time.Millisecond, svc.timeUntilNextRun())

		scheduleDistantFuture(svc.periodicJobs[periodicJobHandles[0]])
		require.Equal(t, 1500*time.Millisecond, svc.timeUntilNextRun())

		scheduleDistantFuture(svc.periodicJobs[periodicJobHandles[1]])
		require.Equal(t, 5*time.Second, svc.timeUntilNextRun())

		scheduleDistantFuture(svc.periodicJobs[periodicJobHandles[2]])
		require.Equal(t, 15*time.Minute, svc.timeUntilNextRun())

		scheduleDistantFuture(svc.periodicJobs[periodicJobHandles[3]])
		require.Equal(t, 3*time.Hour, svc.timeUntilNextRun())

		scheduleDistantFuture(svc.periodicJobs[periodicJobHandles[4]])
		require.Equal(t, 7*24*time.Hour, svc.timeUntilNextRun())
	})

	// To ensure we are protected against runs that are supposed to have already happened,
	// this test uses a totally-not-safe schedule to enqueue every 0.5ms.
	t.Run("RapidScheduling", func(t *testing.T) {
		t.Parallel()

		svc, _ := setup(t)

		_, err := svc.AddSafely(&PeriodicJob{ScheduleFunc: periodicIntervalSchedule(time.Microsecond), ConstructorFunc: jobConstructorFunc("periodic_job_1us", false)})
		require.NoError(t, err)

		// make a longer list of jobs so the loop has to run for longer
		for i := 1; i < 100; i++ {
			_, err := svc.AddSafely(&PeriodicJob{
				ScheduleFunc:    periodicIntervalSchedule(time.Duration(i) * time.Hour),
				ConstructorFunc: jobConstructorFunc(fmt.Sprintf("periodic_job_%dh", i), false),
			})
			require.NoError(t, err)
		}

		startService(t, svc)

		svc.TestSignals.EnteredLoop.WaitOrTimeout()

		for range 100 {
			svc.TestSignals.InsertedJobs.WaitOrTimeout()
		}
	})

	t.Run("ConfigurableViaConstructor", func(t *testing.T) {
		t.Parallel()

		_, bundle := setup(t)

		svc, err := NewPeriodicJobEnqueuer(
			riversharedtest.BaseServiceArchetype(t),
			&PeriodicJobEnqueuerConfig{
				Insert: makeInsertFunc(bundle.schema),
				PeriodicJobs: []*PeriodicJob{
					{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms", false), RunOnStart: true},
					{ScheduleFunc: periodicIntervalSchedule(1500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_1500ms", false), RunOnStart: true},
				},
			}, bundle.exec)
		require.NoError(t, err)
		svc.StaggerStartupDisable(true)
		svc.TestSignals.Init(t)

		startService(t, svc)

		svc.TestSignals.InsertedJobs.WaitOrTimeout()
		requireNJobs(t, bundle, "periodic_job_500ms", 1)
		requireNJobs(t, bundle, "periodic_job_1500ms", 1)
	})

	t.Run("AddAfterStart", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)

		startService(t, svc)

		_, err := svc.AddSafely(
			&PeriodicJob{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms", false)},
		)
		require.NoError(t, err)
		_, err = svc.AddSafely(
			&PeriodicJob{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms_start", false), RunOnStart: true},
		)
		require.NoError(t, err)

		svc.TestSignals.InsertedJobs.WaitOrTimeout()
		requireNJobs(t, bundle, "periodic_job_500ms", 0)
		requireNJobs(t, bundle, "periodic_job_500ms_start", 1)
	})

	t.Run("AddManyAfterStart", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)

		startService(t, svc)

		_, err := svc.AddManySafely([]*PeriodicJob{
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms", false)},
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms_start", false), RunOnStart: true},
		})
		require.NoError(t, err)

		svc.TestSignals.InsertedJobs.WaitOrTimeout()
		requireNJobs(t, bundle, "periodic_job_500ms", 0)
		requireNJobs(t, bundle, "periodic_job_500ms_start", 1)
	})

	t.Run("ClearAfterStart", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)

		startService(t, svc)

		handles, err := svc.AddManySafely([]*PeriodicJob{
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms", false)},
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms_start", false), RunOnStart: true},
		})
		require.NoError(t, err)

		svc.TestSignals.InsertedJobs.WaitOrTimeout()
		requireNJobs(t, bundle, "periodic_job_500ms", 0)
		requireNJobs(t, bundle, "periodic_job_500ms_start", 1)

		svc.Clear()

		require.Empty(t, svc.periodicJobIDs)
		require.Empty(t, svc.periodicJobs)

		handleAfterClear, err := svc.AddSafely(
			&PeriodicJob{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms_new", false)},
		)
		require.NoError(t, err)

		// Handles are not reused.
		require.NotEqual(t, handles[0], handleAfterClear)
		require.NotEqual(t, handles[1], handleAfterClear)
	})

	t.Run("RemoveAfterStart", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)

		startService(t, svc)

		handles, err := svc.AddManySafely([]*PeriodicJob{
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms", false)},
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms_start", false), RunOnStart: true},
		})
		require.NoError(t, err)

		svc.TestSignals.InsertedJobs.WaitOrTimeout()
		requireNJobs(t, bundle, "periodic_job_500ms", 0)
		requireNJobs(t, bundle, "periodic_job_500ms_start", 1)

		svc.Remove(handles[1])

		require.Len(t, svc.periodicJobs, 1)
	})

	t.Run("RemoveWithID", func(t *testing.T) {
		t.Parallel()

		svc, _ := setup(t)

		handles, err := svc.AddManySafely([]*PeriodicJob{
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms", false), ID: "periodic_job_500ms"},
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms_start", false), ID: "periodic_job_500ms_start", RunOnStart: true},
		})
		require.NoError(t, err)

		svc.Remove(handles[1])

		require.Len(t, svc.periodicJobIDs, 1)
		require.Len(t, svc.periodicJobs, 1)
	})

	t.Run("RemoveByID", func(t *testing.T) {
		t.Parallel()

		svc, _ := setup(t)

		_, err := svc.AddManySafely([]*PeriodicJob{
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms", false), ID: "periodic_job_500ms"},
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms_start", false), ID: "periodic_job_500ms_start", RunOnStart: true},
		})
		require.NoError(t, err)

		require.True(t, svc.RemoveByID("periodic_job_500ms_start"))
		require.False(t, svc.RemoveByID("does_not_exist"))

		require.Contains(t, svc.periodicJobIDs, "periodic_job_500ms")
		require.NotContains(t, svc.periodicJobIDs, "periodic_job_500ms_start")

		require.Len(t, svc.periodicJobIDs, 1)
		require.Len(t, svc.periodicJobs, 1)
	})

	t.Run("RemoveManyAfterStart", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)

		startService(t, svc)

		handles, err := svc.AddManySafely([]*PeriodicJob{
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms", false)},
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms_other", false)},
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms_start", false), RunOnStart: true},
		})
		require.NoError(t, err)

		svc.TestSignals.InsertedJobs.WaitOrTimeout()
		requireNJobs(t, bundle, "periodic_job_500ms", 0)
		requireNJobs(t, bundle, "periodic_job_500ms_other", 0)
		requireNJobs(t, bundle, "periodic_job_500ms_start", 1)

		svc.RemoveMany([]rivertype.PeriodicJobHandle{handles[1], handles[2]})

		require.Len(t, svc.periodicJobs, 1)
	})

	t.Run("RemoveManyWithID", func(t *testing.T) {
		t.Parallel()

		svc, _ := setup(t)

		handles, err := svc.AddManySafely([]*PeriodicJob{
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms", false), ID: "periodic_job_500ms"},
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms_other", false), ID: "periodic_job_500ms_other"},
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms_start", false), ID: "periodic_job_500ms_start", RunOnStart: true},
		})
		require.NoError(t, err)

		svc.RemoveMany([]rivertype.PeriodicJobHandle{handles[1], handles[2]})

		require.Contains(t, svc.periodicJobIDs, "periodic_job_500ms")
		require.NotContains(t, svc.periodicJobIDs, "periodic_job_500ms_other")
		require.NotContains(t, svc.periodicJobIDs, "periodic_job_500ms_start")

		require.Len(t, svc.periodicJobIDs, 1)
		require.Len(t, svc.periodicJobs, 1)
	})

	t.Run("RemoveManyByID", func(t *testing.T) {
		t.Parallel()

		svc, _ := setup(t)

		_, err := svc.AddManySafely([]*PeriodicJob{
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms", false), ID: "periodic_job_500ms"},
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms_other", false), ID: "periodic_job_500ms_other"},
			{ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms_start", false), ID: "periodic_job_500ms_start", RunOnStart: true},
		})
		require.NoError(t, err)

		svc.RemoveManyByID([]string{"periodic_job_500ms_other", "periodic_job_500ms_start", "does_not_exist"})

		require.Contains(t, svc.periodicJobIDs, "periodic_job_500ms")
		require.NotContains(t, svc.periodicJobIDs, "periodic_job_500ms_other")
		require.NotContains(t, svc.periodicJobIDs, "periodic_job_500ms_start")

		require.Len(t, svc.periodicJobIDs, 1)
		require.Len(t, svc.periodicJobs, 1)
	})

	// Exercise concurrent changes to the in-memory periodic job registry.
	t.Run("AddRemoveStress", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			// This test only mutates the in-memory registry; no service is started.
			svc, err := NewPeriodicJobEnqueuer(riversharedtest.BaseServiceArchetype(t), &PeriodicJobEnqueuerConfig{}, nil)
			require.NoError(t, err)

			var wg sync.WaitGroup

			randomSleepFunc := func() {
				time.Sleep(time.Duration(randutil.IntBetween(1, 5)) * time.Millisecond)
			}

			for i := range 10 {
				wg.Add(1)

				jobBaseName := fmt.Sprintf("periodic_job_1ms_%02d", i)

				go func() {
					defer wg.Done()

					for range 50 {
						handle, err := svc.AddSafely(&PeriodicJob{ScheduleFunc: periodicIntervalSchedule(time.Millisecond), ConstructorFunc: jobConstructorFunc(jobBaseName, false)})
						require.NoError(t, err)
						randomSleepFunc()

						_, err = svc.AddSafely(&PeriodicJob{ScheduleFunc: periodicIntervalSchedule(time.Millisecond), ConstructorFunc: jobConstructorFunc(jobBaseName+"_second", false)})
						require.NoError(t, err)
						randomSleepFunc()

						svc.Remove(handle)
						randomSleepFunc()

						svc.Clear()
						randomSleepFunc()
					}
				}()
			}

			wg.Wait()
		})
	})

	t.Run("NoJobsConfigured", func(t *testing.T) {
		t.Parallel()

		svc, _ := setup(t)

		startService(t, svc)

		svc.TestSignals.EnteredLoop.WaitOrTimeout()

		require.LessOrEqual(t, svc.timeUntilNextRun(), 24*time.Hour)
	})

	t.Run("StopsImmediately", func(t *testing.T) {
		t.Parallel()

		svc, _ := setup(t)

		startService(t, svc)
		svc.Stop()
	})

	t.Run("RespectsContextCancellation", func(t *testing.T) {
		t.Parallel()

		svc, _ := setup(t)

		ctx, cancelFunc := context.WithCancel(ctx)
		require.NoError(t, svc.Start(ctx))

		// To avoid a potential race, make sure to get a reference to the
		// service's stopped channel _before_ cancellation as it's technically
		// possible for the cancel to "win" and remove the stopped channel
		// before we can start waiting on it.
		stopped := svc.Stopped()
		cancelFunc()
		riversharedtest.WaitOrTimeout(t, stopped)
	})

	t.Run("TimeUntilNextRun", func(t *testing.T) {
		t.Parallel()

		svc, _ := setup(t)

		now := svc.Time.StubNow(time.Now())

		// no jobs
		require.Equal(t, periodicJobEnqueuerVeryLongDuration, svc.timeUntilNextRun())

		svc.periodicJobs = map[rivertype.PeriodicJobHandle]*PeriodicJob{
			1: {nextRunAt: now.Add(2 * time.Hour)},
			2: {nextRunAt: now.Add(1 * time.Hour)},
			3: {nextRunAt: now.Add(3 * time.Hour)},
		}

		// pick job with soonest next run
		require.Equal(t, 1*time.Hour, svc.timeUntilNextRun())

		svc.periodicJobs = map[rivertype.PeriodicJobHandle]*PeriodicJob{
			1: {nextRunAt: now.Add(2 * time.Hour)},
			2: {nextRunAt: now.Add(-1 * time.Hour)},
			3: {nextRunAt: now.Add(3 * time.Hour)},
		}

		// job is already behind so time until next run is 0
		require.Equal(t, time.Duration(0), svc.timeUntilNextRun())

		svc.periodicJobs = map[rivertype.PeriodicJobHandle]*PeriodicJob{
			1: {},
			2: {},
		}

		// jobs not scheduled yet
		require.Equal(t, periodicJobEnqueuerVeryLongDuration, svc.timeUntilNextRun())

		svc.periodicJobs = map[rivertype.PeriodicJobHandle]*PeriodicJob{
			1: {},
			2: {nextRunAt: now.Add(1 * time.Hour)},
			3: {},
		}

		// pick job with soonest next run amongst some not scheduled yet
		require.Equal(t, 1*time.Hour, svc.timeUntilNextRun())
	})

	t.Run("InvokesPilotStartupDurableState", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)

		now := time.Now()

		bundle.pilotMock.PeriodicJobGetAllMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error) {
			require.Equal(t, bundle.schema, params.Schema)
			return []*riverpilot.PeriodicJob{
				{ID: "pilot_startup_durable_1h", NextRunAt: now.Add(1 * time.Hour)},
				{ID: "pilot_startup_durable_2h", NextRunAt: now.Add(2 * time.Hour)},
				{ID: "pilot_unmatched_job", NextRunAt: now.Add(3 * time.Hour)},
			}, nil
		}

		var periodicJobKeepAliveAndReapMockCalled bool
		bundle.pilotMock.PeriodicJobKeepAliveAndReapMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobKeepAliveAndReapParams) ([]*riverpilot.PeriodicJob, error) {
			periodicJobKeepAliveAndReapMockCalled = true
			// The first keep-alive tick can run before or after the startup
			// upsert commits, so the new job may or may not be included.
			require.Subset(t, []string{"pilot_startup_new_job", "pilot_startup_durable_1h", "pilot_startup_durable_2h"}, params.ID)
			require.Contains(t, params.ID, "pilot_startup_durable_1h")
			require.Contains(t, params.ID, "pilot_startup_durable_2h")
			require.Equal(t, bundle.schema, params.Schema)
			return nil, nil
		}

		var insertedPeriodicJobIDs [][]string
		bundle.pilotMock.PeriodicJobUpsertManyMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobUpsertManyParams) ([]*riverpilot.PeriodicJob, error) {
			insertedPeriodicJobIDs = append(insertedPeriodicJobIDs, sliceutil.Map(params.Jobs, func(j *riverpilot.PeriodicJobUpsertParams) string { return j.ID }))
			require.Equal(t, bundle.schema, params.Schema)
			for _, job := range params.Jobs {
				require.NotZero(t, job.NextRunAt)
				require.NotZero(t, job.UpdatedAt)
			}
			return nil, nil
		}

		_, err := svc.AddManySafely([]*PeriodicJob{
			{ID: "pilot_startup_new_job", ScheduleFunc: periodicIntervalSchedule(10 * time.Second), ConstructorFunc: jobConstructorFunc("pilot_startup_new_job", false)},
			{ID: "pilot_startup_durable_1h", ScheduleFunc: periodicIntervalSchedule(10 * time.Second), ConstructorFunc: jobConstructorFunc("pilot_startup_durable_1h", false)},
			{ID: "pilot_startup_durable_2h", ScheduleFunc: periodicIntervalSchedule(10 * time.Second), ConstructorFunc: jobConstructorFunc("pilot_startup_durable_2h", false)},
		})
		require.NoError(t, err)

		startService(t, svc)

		requireNJobs(t, bundle, "pilot_startup_new_job", 0)
		requireNJobs(t, bundle, "pilot_startup_durable_1h", 0)
		requireNJobs(t, bundle, "pilot_startup_durable_2h", 0)

		svc.TestSignals.PeriodicJobUpserted.WaitOrTimeout()
		svc.TestSignals.PeriodicJobKeepAliveAndReap.WaitOrTimeout()
		require.True(t, periodicJobKeepAliveAndReapMockCalled)

		svc.Stop()

		require.Equal(t, [][]string{
			{"pilot_startup_new_job", "pilot_startup_durable_1h", "pilot_startup_durable_2h"},
		}, insertedPeriodicJobIDs)

		require.WithinDuration(t, now.Add(1*time.Hour), svc.periodicJobs[svc.periodicJobIDs["pilot_startup_durable_1h"]].nextRunAt, time.Microsecond)
		require.WithinDuration(t, now.Add(2*time.Hour), svc.periodicJobs[svc.periodicJobIDs["pilot_startup_durable_2h"]].nextRunAt, time.Microsecond)
	})

	t.Run("InsertErrorDoesNotAdvanceDurableNextRun", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)

		svc.Config.Insert = func(ctx context.Context, tx riverdriver.ExecutorTx, insertParams []*rivertype.JobInsertParams) ([]*rivertype.JobInsertResult, error) {
			return nil, errors.New("insert failed before database write")
		}

		var periodicJobUpsertManyMockCalled bool
		bundle.pilotMock.PeriodicJobUpsertManyMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobUpsertManyParams) ([]*riverpilot.PeriodicJob, error) {
			periodicJobUpsertManyMockCalled = true
			return nil, nil
		}

		now := time.Now().UTC()
		svc.insertRuns(ctx, []*periodicJobRun{{
			insertParams: &rivertype.JobInsertParams{
				Kind:  "periodic_insert_error",
				Queue: rivercommon.QueueDefault,
				State: rivertype.JobStateAvailable,
			},
			periodicJob: &PeriodicJob{ID: "periodic_insert_error"},
			upsertParams: &riverpilot.PeriodicJobUpsertParams{
				ID:        "periodic_insert_error",
				NextRunAt: now.Add(time.Minute),
				UpdatedAt: now,
			},
		}})

		require.False(t, periodicJobUpsertManyMockCalled)
	})

	// A periodic job whose args the database rejects is skipped on every run,
	// but other periodic jobs that are always due at the same time still run
	// and save their next run times.
	t.Run("InsertErrorSkipsOnlyFailingJob", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)

		var (
			mu              sync.Mutex
			numUpsertsByID  = make(map[string]int)
			scheduleFunc    = periodicIntervalSchedule(500 * time.Millisecond)
			rejectedJobFunc = func() (*rivertype.JobInsertParams, error) {
				params, err := jobConstructorFunc("periodic_rejected", false)()
				if err != nil {
					return nil, err
				}
				params.EncodedArgs = []byte("{")
				return params, nil
			}
		)
		bundle.pilotMock.PeriodicJobUpsertManyMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobUpsertManyParams) ([]*riverpilot.PeriodicJob, error) {
			mu.Lock()
			defer mu.Unlock()
			for _, job := range params.Jobs {
				numUpsertsByID[job.ID]++
			}
			return nil, nil
		}

		_, err := svc.AddManySafely([]*PeriodicJob{
			{ID: "healthy_first", ConstructorFunc: jobConstructorFunc("periodic_healthy_first", false), RunOnStart: true, ScheduleFunc: scheduleFunc},
			{ID: "rejected", ConstructorFunc: rejectedJobFunc, RunOnStart: true, ScheduleFunc: scheduleFunc},
			{ID: "healthy_last", ConstructorFunc: jobConstructorFunc("periodic_healthy_last", false), RunOnStart: true, ScheduleFunc: scheduleFunc},
		})
		require.NoError(t, err)

		startService(t, svc)

		// Each pass commits once per healthy job.
		for range 2 {
			svc.TestSignals.InsertedJobs.WaitOrTimeout()
		}
		requireNJobs(t, bundle, "periodic_healthy_first", 1)
		requireNJobs(t, bundle, "periodic_healthy_last", 1)

		for range 2 {
			svc.TestSignals.InsertedJobs.WaitOrTimeout()
		}
		svc.Stop()
		requireNJobs(t, bundle, "periodic_healthy_first", 2)
		requireNJobs(t, bundle, "periodic_healthy_last", 2)
		requireNJobs(t, bundle, "periodic_rejected", 0)

		require.Equal(t, map[string]int{"healthy_first": 2, "healthy_last": 2}, numUpsertsByID)
	})

	// Jobs aren't tried again separately when the whole transaction failed. In
	// particular, a failed commit may have taken effect, so trying again could
	// insert jobs twice. Separate inserts share one time limit.
	t.Run("InsertErrorLimits", func(t *testing.T) {
		t.Parallel()

		for _, tt := range []struct {
			name       string
			commitErr  error
			insertErr  error
			insertTime time.Duration
			numInserts int
		}{
			{name: "CommitError", commitErr: errors.New("commit failed"), numInserts: 1},
			{name: "InsertTimeout", insertTime: riversharedmaintenance.TimeoutDefault * 2, numInserts: 1},
			{name: "SlowInsertErrors", insertErr: errors.New("database is locked"), insertTime: riversharedmaintenance.TimeoutDefault * 2 / 5, numInserts: 4},
		} {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				synctest.Test(t, func(t *testing.T) {
					var numInserts int
					svc, err := NewPeriodicJobEnqueuer(riversharedtest.BaseServiceArchetype(t), &PeriodicJobEnqueuerConfig{
						Insert: func(ctx context.Context, tx riverdriver.ExecutorTx, insertParams []*rivertype.JobInsertParams) ([]*rivertype.JobInsertResult, error) {
							numInserts++
							select {
							case <-ctx.Done():
								return nil, ctx.Err()
							case <-time.After(tt.insertTime):
								return nil, tt.insertErr
							}
						},
						Pilot: NewPilotPeriodicJobMock(),
					}, &periodicShutdownExecutor{
						beginFunc: func(ctx context.Context) error { return nil },
						tx: &periodicShutdownTx{
							commitFunc:   func(ctx context.Context) error { return tt.commitErr },
							rollbackFunc: func(ctx context.Context) error { return nil },
						},
					})
					require.NoError(t, err)

					runs := make([]*periodicJobRun, 5)
					for i := range runs {
						runs[i] = &periodicJobRun{insertParams: &rivertype.JobInsertParams{}, periodicJob: &PeriodicJob{}}
					}
					require.Zero(t, svc.insertRuns(t.Context(), runs))
					require.Equal(t, tt.numInserts, numInserts)
				})
			})
		}
	})

	// Insert hooks and middleware may change params, for example to encrypt
	// args. That mustn't happen twice to a job that's inserted again.
	t.Run("InsertErrorTriesAgainWithOriginalParams", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)

		insertFunc := svc.Config.Insert
		svc.Config.Insert = func(ctx context.Context, tx riverdriver.ExecutorTx, insertParams []*rivertype.JobInsertParams) ([]*rivertype.JobInsertResult, error) {
			for _, params := range insertParams {
				params.EncodedArgs = fmt.Appendf(nil, `{"wrapped": %s}`, params.EncodedArgs)
			}
			if len(insertParams) > 1 {
				return nil, errors.New("batch rejected")
			}
			return insertFunc(ctx, tx, insertParams)
		}

		runs := sliceutil.Map([]string{"periodic_a", "periodic_b"}, func(kind string) *periodicJobRun {
			insertParams, err := jobConstructorFunc(kind, false)()
			require.NoError(t, err)
			return &periodicJobRun{insertParams: insertParams, periodicJob: &PeriodicJob{}}
		})
		require.Equal(t, 2, svc.insertRuns(ctx, runs))
		require.JSONEq(t, `{"wrapped": {}}`, string(requireNJobs(t, bundle, "periodic_b", 1)[0].EncodedArgs))
	})

	// Runs a durable batch through a real database transaction. A job becomes
	// eligible for keep-alive only when its insertion and next run time
	// commit together; a rolled back batch leaves no job and no eligibility.
	t.Run("InsertBatchKeepsAliveOnlyAfterCommit", func(t *testing.T) {
		t.Parallel()

		for _, committed := range []bool{false, true} {
			t.Run(fmt.Sprintf("Committed=%t", committed), func(t *testing.T) {
				t.Parallel()

				svc, bundle := setup(t)

				bundle.pilotMock.PeriodicJobUpsertManyMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobUpsertManyParams) ([]*riverpilot.PeriodicJob, error) {
					if !committed {
						return nil, errors.New("upsert failed after job insert")
					}
					return nil, nil
				}

				periodicJob := &PeriodicJob{
					ID:              "insert_batch_keep_alive",
					ConstructorFunc: jobConstructorFunc("insert_batch_keep_alive", false),
					ScheduleFunc:    periodicIntervalSchedule(time.Hour),
				}
				handle, err := svc.AddSafely(periodicJob)
				require.NoError(t, err)

				insertParams, err := periodicJob.ConstructorFunc()
				require.NoError(t, err)

				now := time.Now().UTC()
				svc.insertRuns(ctx, []*periodicJobRun{{
					handle:       handle,
					insertParams: insertParams,
					periodicJob:  periodicJob,
					upsertParams: &riverpilot.PeriodicJobUpsertParams{
						ID:        periodicJob.ID,
						NextRunAt: now.Add(time.Hour),
						UpdatedAt: now,
					},
				}})

				expectedNumJobs := 0
				if committed {
					expectedNumJobs = 1
				}
				requireNJobs(t, bundle, "insert_batch_keep_alive", expectedNumJobs)

				svc.mu.RLock()
				defer svc.mu.RUnlock()
				require.Equal(t, committed, periodicJob.keepAlive)
			})
		}
	})

	t.Run("InvokesPilotDueDurableJobRunsOnce", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)

		now := time.Now()

		bundle.pilotMock.PeriodicJobGetAllMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error) {
			require.Equal(t, bundle.schema, params.Schema)
			return []*riverpilot.PeriodicJob{
				{ID: "pilot_due_job", NextRunAt: now.Add(-1 * time.Second)},
			}, nil
		}

		bundle.pilotMock.PeriodicJobKeepAliveAndReapMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobKeepAliveAndReapParams) ([]*riverpilot.PeriodicJob, error) {
			return nil, nil
		}

		var insertedPeriodicJobIDs [][]string
		bundle.pilotMock.PeriodicJobUpsertManyMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobUpsertManyParams) ([]*riverpilot.PeriodicJob, error) {
			insertedPeriodicJobIDs = append(insertedPeriodicJobIDs, sliceutil.Map(params.Jobs, func(j *riverpilot.PeriodicJobUpsertParams) string { return j.ID }))
			require.Equal(t, bundle.schema, params.Schema)
			for _, job := range params.Jobs {
				require.NotZero(t, job.NextRunAt)
				require.NotZero(t, job.UpdatedAt)
			}
			return nil, nil
		}

		_, err := svc.AddManySafely([]*PeriodicJob{
			{ID: "pilot_due_job", ScheduleFunc: periodicIntervalSchedule(10 * time.Second), ConstructorFunc: jobConstructorFunc("pilot_due_job", false)},
		})
		require.NoError(t, err)

		startService(t, svc)

		// First upsert is startup durable-state sync.
		svc.TestSignals.PeriodicJobUpserted.WaitOrTimeout()
		svc.TestSignals.InsertedJobs.WaitOrTimeout()
		// Second upsert happens after the due job runs.
		svc.TestSignals.PeriodicJobUpserted.WaitOrTimeout()

		svc.Stop()

		insertedPeriodicJobs := requireNJobs(t, bundle, "pilot_due_job", 1)
		require.Equal(t, "pilot_due_job", gjson.GetBytes(insertedPeriodicJobs[0].Metadata, rivercommon.MetadataKeyPeriodicJobID).Str)

		// First upsert is startup state sync; second is after running the due job.
		require.Equal(t, [][]string{
			{"pilot_due_job"},
			{"pilot_due_job"},
		}, insertedPeriodicJobIDs)

		require.WithinDuration(t, now.Add(9*time.Second), svc.periodicJobs[svc.periodicJobIDs["pilot_due_job"]].nextRunAt, time.Microsecond)
	})

	t.Run("PilotNotInvokedWithoutID", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)

		bundle.pilotMock.PeriodicJobGetAllMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error) {
			return nil, nil
		}

		var periodicJobKeepAliveAndReapMockCalled bool
		bundle.pilotMock.PeriodicJobKeepAliveAndReapMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobKeepAliveAndReapParams) ([]*riverpilot.PeriodicJob, error) {
			periodicJobKeepAliveAndReapMockCalled = true
			return nil, nil
		}

		var periodicJobUpsertManyMockCalled bool
		bundle.pilotMock.PeriodicJobUpsertManyMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobUpsertManyParams) ([]*riverpilot.PeriodicJob, error) {
			periodicJobUpsertManyMockCalled = true
			return nil, nil
		}

		_, err := svc.AddManySafely([]*PeriodicJob{
			{
				ConstructorFunc: jobConstructorFunc("periodic_job_no_id_start", false),
				RunOnStart:      true,
				ScheduleFunc:    periodicIntervalSchedule(10 * time.Second),
			},
		})
		require.NoError(t, err)

		startService(t, svc)

		svc.TestSignals.InsertedJobs.WaitOrTimeout()

		requireNJobs(t, bundle, "periodic_job_no_id_start", 1)

		svc.TestSignals.PeriodicJobKeepAliveAndReap.WaitOrTimeout()

		svc.Stop()

		require.False(t, periodicJobUpsertManyMockCalled)
		require.False(t, periodicJobKeepAliveAndReapMockCalled)
	})

	t.Run("PeriodicJobsWithIDAlwaysUpserted", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)

		bundle.pilotMock.PeriodicJobGetAllMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error) {
			return []*riverpilot.PeriodicJob{}, nil
		}

		bundle.pilotMock.PeriodicJobKeepAliveAndReapMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobKeepAliveAndReapParams) ([]*riverpilot.PeriodicJob, error) {
			return nil, nil
		}

		var insertedPeriodicJobIDs [][]string
		bundle.pilotMock.PeriodicJobUpsertManyMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobUpsertManyParams) ([]*riverpilot.PeriodicJob, error) {
			insertedPeriodicJobIDs = append(insertedPeriodicJobIDs, sliceutil.Map(params.Jobs, func(j *riverpilot.PeriodicJobUpsertParams) string { return j.ID }))
			return nil, nil
		}

		_, err := svc.AddManySafely([]*PeriodicJob{
			{ID: "periodic_job_10m", ScheduleFunc: periodicIntervalSchedule(10 * time.Minute), ConstructorFunc: jobConstructorFunc("periodic_job_10m", false)},
			{ID: "periodic_job_20m", ScheduleFunc: periodicIntervalSchedule(20 * time.Minute), ConstructorFunc: jobConstructorFunc("periodic_job_20m", false)},

			// this one doesn't have an ID and won't get an initial insert
			{ScheduleFunc: periodicIntervalSchedule(30 * time.Minute), ConstructorFunc: jobConstructorFunc("periodic_job_30m", false)},
		})
		require.NoError(t, err)

		startService(t, svc)

		svc.TestSignals.PeriodicJobUpserted.WaitOrTimeout()

		require.Equal(t, [][]string{
			{"periodic_job_10m", "periodic_job_20m"},
		}, insertedPeriodicJobIDs)
	})

	t.Run("DuplicateIDError", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)

		periodicJobs := []*PeriodicJob{
			{ID: "periodic_job_100ms", ScheduleFunc: periodicIntervalSchedule(100 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_100ms", false)},
			{ID: "periodic_job_100ms", ScheduleFunc: periodicIntervalSchedule(100 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_500ms", false)},
		}

		_, err := NewPeriodicJobEnqueuer(riversharedtest.BaseServiceArchetype(t), &PeriodicJobEnqueuerConfig{
			Insert:       makeInsertFunc(bundle.schema),
			PeriodicJobs: periodicJobs,
			Pilot:        bundle.pilotMock,
			Schema:       bundle.schema,
		}, bundle.exec)
		require.EqualError(t, err, "periodic job with ID already registered: periodic_job_100ms")

		_, err = svc.AddManySafely(periodicJobs)
		require.EqualError(t, err, "periodic job with ID already registered: periodic_job_100ms")
	})

	t.Run("PeriodicJobsStartHookNoDurableJobs", func(t *testing.T) {
		t.Parallel()

		svc, _ := setup(t)

		_, err := svc.AddManySafely([]*PeriodicJob{
			{ID: "periodic_job_10s", ScheduleFunc: periodicIntervalSchedule(10 * time.Second), ConstructorFunc: jobConstructorFunc("periodic_job_10s", false)},
			{ID: "periodic_job_50s", ScheduleFunc: periodicIntervalSchedule(50 * time.Second), ConstructorFunc: jobConstructorFunc("periodic_job_50s", false)},
		})
		require.NoError(t, err)

		var periodicJobsStartHookCalled bool
		svc.Config.PluginLookupGlobal = pluginlookup.NewPluginLookup([]any{
			HookPeriodicJobsStartFunc(func(ctx context.Context, params *rivertype.HookPeriodicJobsStartParams) error {
				periodicJobsStartHookCalled = true

				require.Empty(t, params.DurableJobs)

				require.True(t, svc.RemoveByID("periodic_job_10s"))
				require.True(t, svc.RemoveByID("periodic_job_50s"))

				_, err := svc.AddManySafely([]*PeriodicJob{
					{
						ID:              "periodic_job_10s",
						ConstructorFunc: jobConstructorFunc("periodic_job_10s", false),
						RunOnStart:      true,
						ScheduleFunc:    periodicIntervalSchedule(10 * time.Second),
					},
					{
						ID:              "periodic_job_50s",
						ConstructorFunc: jobConstructorFunc("periodic_job_50s", false),
						ScheduleFunc:    periodicIntervalSchedule(50 * time.Second),
					},
				})
				require.NoError(t, err)

				return nil
			}),
		})

		startService(t, svc)

		svc.TestSignals.InsertedJobs.WaitOrTimeout() // this works because `periodic_job_10s` is RunOnStart

		require.True(t, periodicJobsStartHookCalled)

		require.Contains(t, svc.periodicJobIDs, "periodic_job_10s")
		require.Contains(t, svc.periodicJobIDs, "periodic_job_50s")

		require.Len(t, svc.periodicJobIDs, 2)
	})

	t.Run("PeriodicJobsStartHookWithDurableJobs", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)

		_, err := svc.AddManySafely([]*PeriodicJob{
			{ID: "periodic_job_10s", ScheduleFunc: periodicIntervalSchedule(100 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_10s", false)},
			{ID: "periodic_job_50s", ScheduleFunc: periodicIntervalSchedule(500 * time.Millisecond), ConstructorFunc: jobConstructorFunc("periodic_job_50s", false)},
		})
		require.NoError(t, err)

		now := time.Now()

		bundle.pilotMock.PeriodicJobGetAllMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error) {
			require.Equal(t, bundle.schema, params.Schema)
			return []*riverpilot.PeriodicJob{
				{ID: "periodic_job_10s", NextRunAt: now.Add(-1 * time.Second)}, // will run immediately so we can wait on a test signal
				{ID: "periodic_job_50s", NextRunAt: now.Add(5 * time.Hour)},
			}, nil
		}

		var periodicJobsStartHookCalled bool
		svc.Config.PluginLookupGlobal = pluginlookup.NewPluginLookup([]any{
			HookPeriodicJobsStartFunc(func(ctx context.Context, params *rivertype.HookPeriodicJobsStartParams) error {
				periodicJobsStartHookCalled = true

				svc.Clear()

				durationRE := regexp.MustCompile(`([0-9]+)s\z`)

				for _, durableJob := range params.DurableJobs {
					// Match should look like: [[10s 100]]
					matches := durationRE.FindAllStringSubmatch(durableJob.ID, 1)
					require.Len(t, matches, 1, "Couldn't extract a second duration from: %s", durableJob.ID)
					require.Len(t, matches[0], 2)

					msStr := matches[0][1]

					msInt, err := strconv.Atoi(msStr)
					require.NoError(t, err)

					_, err = svc.AddSafely(&PeriodicJob{
						ID:              durableJob.ID,
						ConstructorFunc: jobConstructorFunc(durableJob.ID, false),
						ScheduleFunc:    periodicIntervalSchedule(time.Duration(msInt) * time.Second),
					})
					require.NoError(t, err)
				}

				return nil
			}),
		})

		startService(t, svc)

		svc.TestSignals.InsertedJobs.WaitOrTimeout()

		require.True(t, periodicJobsStartHookCalled)

		require.Contains(t, svc.periodicJobIDs, "periodic_job_10s")
		require.Contains(t, svc.periodicJobIDs, "periodic_job_50s")

		require.Len(t, svc.periodicJobIDs, 2)

		{
			periodicJob := svc.periodicJobs[svc.periodicJobIDs["periodic_job_10s"]]
			// This durable job's next one was one second in the past so it'll
			// be scheduled immediately, despite no RunOnStart attribute. Don't
			// have to use WithinDuration because the previous `next_run_at` is
			// used to calculate the next one, meaning we know exactly what its
			// value will be by comparing to `now`.
			require.Equal(t, now.Add(-1*time.Second).Add(10*time.Second), periodicJob.nextRunAt)
		}

		{
			periodicJob := svc.periodicJobs[svc.periodicJobIDs["periodic_job_50s"]]
			// This should be *exactly* the same as the durable job aove because
			// its `next_run_at` was in the future so it wasn't rescheduled.
			require.Equal(t, now.Add(5*time.Hour), periodicJob.nextRunAt)
		}
	})

	t.Run("PeriodicJobsStartHookCancelsStart", func(t *testing.T) {
		t.Parallel()

		svc, _ := setup(t)

		svc.Config.PluginLookupGlobal = pluginlookup.NewPluginLookup([]any{
			HookPeriodicJobsStartFunc(func(ctx context.Context, params *rivertype.HookPeriodicJobsStartParams) error {
				return errors.New("hook start error")
			}),
		})

		require.EqualError(t, svc.Start(ctx), "hook start error")
	})
}

func TestPeriodicJobEnqueuerAddManySafely(t *testing.T) {
	t.Parallel()

	type testBundle struct {
		svc *PeriodicJobEnqueuer
	}

	newValidJob := func(id string) *PeriodicJob {
		return &PeriodicJob{
			ConstructorFunc: func() (*rivertype.JobInsertParams, error) { return nil, ErrNoJobToInsert },
			ID:              id,
			ScheduleFunc:    func(now time.Time) time.Time { return now.Add(time.Hour) },
		}
	}

	setup := func(t *testing.T) *testBundle {
		t.Helper()

		svc, err := NewPeriodicJobEnqueuer(riversharedtest.BaseServiceArchetype(t), &PeriodicJobEnqueuerConfig{}, nil)
		require.NoError(t, err)

		return &testBundle{svc: svc}
	}

	t.Run("DuplicateExistingIDLeavesRegistryUnchanged", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)

		existingHandle, err := bundle.svc.AddSafely(newValidJob("existing"))
		require.NoError(t, err)
		<-bundle.svc.recalculateNextRun

		handles, err := bundle.svc.AddManySafely([]*PeriodicJob{
			newValidJob(""),
			newValidJob("new"),
			newValidJob("existing"),
		})
		require.EqualError(t, err, "periodic job with ID already registered: existing")
		require.Nil(t, handles)

		require.Len(t, bundle.svc.periodicJobs, 1)
		require.Contains(t, bundle.svc.periodicJobs, existingHandle)
		require.Equal(t, map[string]rivertype.PeriodicJobHandle{"existing": existingHandle}, bundle.svc.periodicJobIDs)
		require.Equal(t, existingHandle+1, bundle.svc.nextHandle)
		require.Empty(t, bundle.svc.recalculateNextRun)

		newHandle, err := bundle.svc.AddSafely(newValidJob("new"))
		require.NoError(t, err)
		require.Equal(t, existingHandle+1, newHandle)
	})

	t.Run("DuplicateIDWithinBatchLeavesRegistryUnchanged", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)

		handles, err := bundle.svc.AddManySafely([]*PeriodicJob{
			newValidJob("dup"),
			newValidJob("dup"),
		})
		require.EqualError(t, err, "periodic job with ID already registered: dup")
		require.Nil(t, handles)

		require.Empty(t, bundle.svc.periodicJobs)
		require.Empty(t, bundle.svc.periodicJobIDs)
		require.Zero(t, bundle.svc.nextHandle)
		require.Empty(t, bundle.svc.recalculateNextRun)

		handle, err := bundle.svc.AddSafely(newValidJob("dup"))
		require.NoError(t, err)
		require.Zero(t, handle)
	})

	t.Run("InvalidJobLeavesRegistryUnchanged", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)

		validNamed := newValidJob("named")
		validNamed.keepAlive = true
		invalidJob := &PeriodicJob{
			ConstructorFunc: func() (*rivertype.JobInsertParams, error) { return nil, ErrNoJobToInsert },
		}

		handles, err := bundle.svc.AddManySafely([]*PeriodicJob{
			newValidJob(""),
			validNamed,
			invalidJob,
		})
		require.EqualError(t, err, "PeriodicJob.ScheduleFunc must be set")
		require.Nil(t, handles)

		require.Empty(t, bundle.svc.periodicJobs)
		require.Empty(t, bundle.svc.periodicJobIDs)
		require.Zero(t, bundle.svc.nextHandle)
		require.True(t, validNamed.keepAlive)
		require.Empty(t, bundle.svc.recalculateNextRun)
	})

	t.Run("RunningEnqueuerDoesNotScheduleRejectedBatch", func(t *testing.T) {
		t.Parallel()

		var insertedKind testsignal.TestSignal[string]
		insertedKind.Init(t)

		svc, err := NewPeriodicJobEnqueuer(riversharedtest.BaseServiceArchetype(t), &PeriodicJobEnqueuerConfig{
			Insert: func(_ context.Context, _ riverdriver.ExecutorTx, insertParams []*rivertype.JobInsertParams) ([]*rivertype.JobInsertResult, error) {
				for _, params := range insertParams {
					insertedKind.Signal(params.Kind)
				}
				return nil, nil
			},
			Pilot: NewPilotPeriodicJobMock(),
		}, &periodicKeepAliveExecutor{})
		require.NoError(t, err)
		svc.StaggerStartupDisable(true)
		svc.TestSignals.Init(t)

		require.NoError(t, svc.Start(t.Context()))
		t.Cleanup(svc.Stop)
		svc.TestSignals.EnteredLoop.WaitOrTimeout()

		rejectedJob := &PeriodicJob{
			ConstructorFunc: func() (*rivertype.JobInsertParams, error) {
				return &rivertype.JobInsertParams{Kind: "rejected_job"}, nil
			},
			RunOnStart:   true,
			ScheduleFunc: func(now time.Time) time.Time { return now.Add(time.Hour) },
		}
		invalidJob := &PeriodicJob{
			ConstructorFunc: func() (*rivertype.JobInsertParams, error) { return nil, ErrNoJobToInsert },
		}

		_, err = svc.AddManySafely([]*PeriodicJob{rejectedJob, invalidJob})
		require.EqualError(t, err, "PeriodicJob.ScheduleFunc must be set")

		validJob := &PeriodicJob{
			ConstructorFunc: func() (*rivertype.JobInsertParams, error) {
				return &rivertype.JobInsertParams{Kind: "valid_job"}, nil
			},
			RunOnStart:   true,
			ScheduleFunc: func(now time.Time) time.Time { return now.Add(time.Hour) },
		}
		_, err = svc.AddSafely(validJob)
		require.NoError(t, err)

		svc.TestSignals.InsertedJobs.WaitOrTimeout()
		require.Equal(t, "valid_job", insertedKind.WaitOrTimeout())
		insertedKind.RequireEmpty()
	})
}

type PilotPeriodicJobMock struct {
	PeriodicJobGetAllMock           func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error)
	PeriodicJobKeepAliveAndReapMock func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobKeepAliveAndReapParams) ([]*riverpilot.PeriodicJob, error)
	PeriodicJobUpsertManyMock       func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobUpsertManyParams) ([]*riverpilot.PeriodicJob, error)
}

func NewPilotPeriodicJobMock() *PilotPeriodicJobMock {
	return &PilotPeriodicJobMock{
		PeriodicJobGetAllMock: func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error) {
			return nil, nil
		},
		PeriodicJobKeepAliveAndReapMock: func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobKeepAliveAndReapParams) ([]*riverpilot.PeriodicJob, error) {
			return nil, nil
		},
		PeriodicJobUpsertManyMock: func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobUpsertManyParams) ([]*riverpilot.PeriodicJob, error) {
			return nil, nil
		},
	}
}

func (p *PilotPeriodicJobMock) PeriodicJobGetAll(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error) {
	return p.PeriodicJobGetAllMock(ctx, exec, params)
}

func (p *PilotPeriodicJobMock) PeriodicJobKeepAliveAndReap(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobKeepAliveAndReapParams) ([]*riverpilot.PeriodicJob, error) {
	return p.PeriodicJobKeepAliveAndReapMock(ctx, exec, params)
}

func (p *PilotPeriodicJobMock) PeriodicJobUpsertMany(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobUpsertManyParams) ([]*riverpilot.PeriodicJob, error) {
	return p.PeriodicJobUpsertManyMock(ctx, exec, params)
}

//
// *Func types are copied from the top level River package because they can't be
// accessed from here.
//

type HookPeriodicJobsStartFunc func(ctx context.Context, params *rivertype.HookPeriodicJobsStartParams) error

func (f HookPeriodicJobsStartFunc) IsHook() bool   { return true }
func (f HookPeriodicJobsStartFunc) IsPlugin() bool { return true }

func (f HookPeriodicJobsStartFunc) Start(ctx context.Context, params *rivertype.HookPeriodicJobsStartParams) error {
	return f(ctx, params)
}

var (
	_ rivertype.Hook                  = HookPeriodicJobsStartFunc(func(ctx context.Context, params *rivertype.HookPeriodicJobsStartParams) error { return nil })
	_ rivertype.HookPeriodicJobsStart = HookPeriodicJobsStartFunc(func(ctx context.Context, params *rivertype.HookPeriodicJobsStartParams) error { return nil })
)
