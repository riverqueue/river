package maintenance

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/tidwall/sjson"

	"github.com/riverqueue/river/internal/pluginlookup"
	"github.com/riverqueue/river/internal/rivercommon"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivershared/baseservice"
	"github.com/riverqueue/river/rivershared/riverpilot"
	"github.com/riverqueue/river/rivershared/riversharedmaintenance"
	"github.com/riverqueue/river/rivershared/startstop"
	"github.com/riverqueue/river/rivershared/testsignal"
	"github.com/riverqueue/river/rivershared/util/dbutil"
	"github.com/riverqueue/river/rivershared/util/maputil"
	"github.com/riverqueue/river/rivershared/util/sliceutil"
	"github.com/riverqueue/river/rivershared/util/testutil"
	"github.com/riverqueue/river/rivershared/util/timeutil"
	"github.com/riverqueue/river/rivertype"
)

// ErrNoJobToInsert can be returned by a PeriodicJob's JobToInsertFunc to
// signal that there's no job to insert at this time.
var ErrNoJobToInsert = errors.New("a nil job was returned, nothing to insert")

// PeriodicJobEnqueuerTestSignals are internal signals used exclusively in tests.
type PeriodicJobEnqueuerTestSignals struct {
	EnteredLoop                 testsignal.TestSignal[struct{}] // notifies when the enqueuer finishes start up and enters its initial run loop
	InsertedJobs                testsignal.TestSignal[struct{}] // notifies when a batch of jobs is inserted
	PeriodicJobKeepAliveAndReap testsignal.TestSignal[struct{}] // notifies when the background services that runs keep alive and reap on periodic jobs ticks
	PeriodicJobUpserted         testsignal.TestSignal[struct{}] // notifies when a batch of periodic job records are upserted to pilot
	SkippedJob                  testsignal.TestSignal[struct{}] // notifies when a job is skipped because of nil JobInsertParams
}

func (ts *PeriodicJobEnqueuerTestSignals) Init(tb testutil.TestingTB) {
	ts.EnteredLoop.Init(tb)
	ts.InsertedJobs.Init(tb)
	ts.PeriodicJobKeepAliveAndReap.Init(tb)
	ts.PeriodicJobUpserted.Init(tb)
	ts.SkippedJob.Init(tb)
}

// PeriodicJob is a periodic job to be run. It's similar to the top-level
// river.PeriodicJobArgs, but needs a separate type because the enqueuer is in a
// subpackage.
type PeriodicJob struct {
	ID              string
	ConstructorFunc func() (*rivertype.JobInsertParams, error)
	RunOnStart      bool
	ScheduleFunc    func(time.Time) time.Time

	keepAlive bool      // true once nextRunAt is loaded from the pilot or committed in this leadership term
	nextRunAt time.Time // set on service start
}

func (j *PeriodicJob) mustValidate() *PeriodicJob {
	if err := j.validate(); err != nil {
		panic(err)
	}
	return j
}

func (j *PeriodicJob) validate() error {
	if j.ID != "" {
		if len(j.ID) >= 128 {
			return errors.New("PeriodicJob.ID must be less than 128 characters")
		}
		if !rivercommon.UserSpecifiedIDOrKindRE.MatchString(j.ID) {
			return fmt.Errorf("PeriodicJob.ID %q should match regex %s", j.ID, rivercommon.UserSpecifiedIDOrKindRE.String())
		}
	}
	if j.ConstructorFunc == nil {
		return errors.New("PeriodicJob.ConstructorFunc must be set")
	}
	if j.ScheduleFunc == nil {
		return errors.New("PeriodicJob.ScheduleFunc must be set")
	}

	return nil
}

// periodicJobRun is a periodic job whose job and next run time should be written.
type periodicJobRun struct {
	handle       rivertype.PeriodicJobHandle
	insertParams *rivertype.JobInsertParams // nil if there's no job to insert
	periodicJob  *PeriodicJob
	upsertParams *riverpilot.PeriodicJobUpsertParams // nil if the periodic job has no ID
}

type InsertFunc func(ctx context.Context, tx riverdriver.ExecutorTx, insertParams []*rivertype.JobInsertParams) ([]*rivertype.JobInsertResult, error)

type PeriodicJobEnqueuerConfig struct {
	AdvisoryLockPrefix int32

	PluginLookupGlobal *pluginlookup.PluginLookup

	// Insert is the function to call to insert jobs into the database.
	Insert InsertFunc

	// PeriodicJobs are the periodic jobs with which to configure the enqueuer.
	PeriodicJobs []*PeriodicJob

	// Pilot is a plugin module providing additional non-standard functionality.
	Pilot riverpilot.PilotPeriodicJob

	// Schema where River tables are located. Empty string omits schema, causing
	// Postgres to default to `search_path`.
	Schema string
}

func (c *PeriodicJobEnqueuerConfig) mustValidate() *PeriodicJobEnqueuerConfig {
	// no validations currently
	return c
}

// PeriodicJobEnqueuer inserts jobs configured to run periodically as unique
// jobs to make sure they'll run as frequently as their period dictates.
type PeriodicJobEnqueuer struct {
	riversharedmaintenance.QueueMaintainerServiceBase
	startstop.BaseStartStop

	// exported for test purposes
	Config      *PeriodicJobEnqueuerConfig
	TestSignals PeriodicJobEnqueuerTestSignals

	exec               riverdriver.Executor
	mu                 sync.RWMutex
	nextHandle         rivertype.PeriodicJobHandle
	periodicJobIDs     map[string]rivertype.PeriodicJobHandle
	periodicJobs       map[rivertype.PeriodicJobHandle]*PeriodicJob
	recalculateNextRun chan struct{}
}

func NewPeriodicJobEnqueuer(archetype *baseservice.Archetype, config *PeriodicJobEnqueuerConfig, exec riverdriver.Executor) (*PeriodicJobEnqueuer, error) {
	var (
		nextHandle     rivertype.PeriodicJobHandle
		periodicJobIDs = make(map[string]rivertype.PeriodicJobHandle)
		periodicJobs   = make(map[rivertype.PeriodicJobHandle]*PeriodicJob, len(config.PeriodicJobs))
	)

	for _, periodicJob := range config.PeriodicJobs {
		if err := periodicJob.validate(); err != nil {
			return nil, err
		}

		handle := nextHandle

		if err := addUniqueID(periodicJobIDs, periodicJob.ID, handle); err != nil {
			return nil, err
		}

		periodicJobs[handle] = periodicJob
		nextHandle++
	}

	pluginLookupGlobal := config.PluginLookupGlobal
	if pluginLookupGlobal == nil {
		pluginLookupGlobal = pluginlookup.NewPluginLookup(nil)
	}

	pilot := config.Pilot
	if pilot == nil {
		pilot = &riverpilot.StandardPilot{}
	}

	svc := baseservice.Init(archetype, &PeriodicJobEnqueuer{
		Config: (&PeriodicJobEnqueuerConfig{
			AdvisoryLockPrefix: config.AdvisoryLockPrefix,
			PluginLookupGlobal: pluginLookupGlobal,
			Insert:             config.Insert,
			PeriodicJobs:       config.PeriodicJobs,
			Pilot:              pilot,
			Schema:             config.Schema,
		}).mustValidate(),

		exec:               exec,
		nextHandle:         nextHandle,
		periodicJobIDs:     periodicJobIDs,
		periodicJobs:       periodicJobs,
		recalculateNextRun: make(chan struct{}, 1),
	})

	return svc, nil
}

// AddSafely adds a new periodic job to the enqueuer. The service's run loop is
// woken immediately so that the job is scheduled appropriately, and inserted if
// its RunOnStart flag is set to true.
func (s *PeriodicJobEnqueuer) AddSafely(periodicJob *PeriodicJob) (rivertype.PeriodicJobHandle, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := periodicJob.validate(); err != nil {
		return 0, err
	}

	handle := s.nextHandle

	if err := addUniqueID(s.periodicJobIDs, periodicJob.ID, handle); err != nil {
		return 0, err
	}

	periodicJob.keepAlive = false
	s.periodicJobs[handle] = periodicJob
	s.nextHandle++

	select {
	case s.recalculateNextRun <- struct{}{}:
	default:
	}

	return handle, nil
}

// AddManySafely adds many new periodic jobs to the enqueuer atomically. If any
// job fails validation or has a duplicate ID, no jobs are added and the
// registry is left unchanged. Otherwise, the service's run loop is woken
// immediately so that the jobs are scheduled appropriately, and inserted if any
// RunOnStart flags are set to true.
func (s *PeriodicJobEnqueuer) AddManySafely(periodicJobs []*PeriodicJob) ([]rivertype.PeriodicJobHandle, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Validate all jobs and check for duplicate IDs before mutating any state so
	// a failing batch does not partially register earlier jobs.
	seenIDs := make(map[string]struct{}, len(periodicJobs))
	for _, periodicJob := range periodicJobs {
		if err := periodicJob.validate(); err != nil {
			return nil, err
		}

		if periodicJob.ID == "" {
			continue
		}

		if _, ok := s.periodicJobIDs[periodicJob.ID]; ok {
			return nil, duplicatePeriodicJobIDError(periodicJob.ID)
		}
		if _, ok := seenIDs[periodicJob.ID]; ok {
			return nil, duplicatePeriodicJobIDError(periodicJob.ID)
		}
		seenIDs[periodicJob.ID] = struct{}{}
	}

	handles := make([]rivertype.PeriodicJobHandle, len(periodicJobs))

	for i, periodicJob := range periodicJobs {
		handles[i] = s.nextHandle

		if periodicJob.ID != "" {
			s.periodicJobIDs[periodicJob.ID] = handles[i]
		}

		periodicJob.keepAlive = false
		s.periodicJobs[handles[i]] = periodicJob
		s.nextHandle++
	}

	select {
	case s.recalculateNextRun <- struct{}{}:
	default:
	}

	return handles, nil
}

// Clear clears all periodic jobs from the enqueuer.
func (s *PeriodicJobEnqueuer) Clear() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.periodicJobIDs = make(map[string]rivertype.PeriodicJobHandle)

	// `nextHandle` is _not_ reset so that even across multiple generations of
	// jobs, handles aren't reused.
	s.periodicJobs = make(map[rivertype.PeriodicJobHandle]*PeriodicJob)
}

// Remove removes a periodic job from the enqueuer. Its current target run time
// and all future runs are cancelled.
func (s *PeriodicJobEnqueuer) Remove(periodicJobHandle rivertype.PeriodicJobHandle) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if periodicJob, ok := s.periodicJobs[periodicJobHandle]; ok {
		s.removeJobLockFree(periodicJob, periodicJobHandle)
	}
}

// RemoveByID removes a periodic job from the enqueuer by ID. Its current target run
// time and all future runs are cancelled.
func (s *PeriodicJobEnqueuer) RemoveByID(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if handle, ok := s.periodicJobIDs[id]; ok {
		delete(s.periodicJobIDs, id)
		delete(s.periodicJobs, handle)
		return true
	}

	return false
}

// RemoveMany removes many periodic jobs from the enqueuer. Their current target
// run time and all future runs are cancelled.
func (s *PeriodicJobEnqueuer) RemoveMany(periodicJobHandles []rivertype.PeriodicJobHandle) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, periodicJobHandle := range periodicJobHandles {
		if periodicJob, ok := s.periodicJobs[periodicJobHandle]; ok {
			s.removeJobLockFree(periodicJob, periodicJobHandle)
		}
	}
}

// RemoveManyByID removes many periodic jobs from the enqueuer by ID. Their
// current target run time and all future runs are cancelled.
func (s *PeriodicJobEnqueuer) RemoveManyByID(ids []string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, id := range ids {
		if handle, ok := s.periodicJobIDs[id]; ok {
			delete(s.periodicJobIDs, id)
			delete(s.periodicJobs, handle)
		}
	}
}

func (s *PeriodicJobEnqueuer) removeJobLockFree(periodicJob *PeriodicJob, periodicJobHandle rivertype.PeriodicJobHandle) {
	delete(s.periodicJobs, periodicJobHandle)
	delete(s.periodicJobIDs, periodicJob.ID)
}

func (s *PeriodicJobEnqueuer) Start(ctx context.Context) error {
	ctx, shouldStart, started, stopped := s.StartInit(ctx)
	if !shouldStart {
		return nil
	}

	if !s.StaggerStart(ctx) {
		stopped()
		return nil
	}

	var (
		initialPeriodicJobs    []*riverpilot.PeriodicJob
		initialPeriodicJobsMap map[string]time.Time
		subServices            []startstop.Service
	)
	if err := func() error {
		var err error
		initialPeriodicJobs, err = s.Config.Pilot.PeriodicJobGetAll(ctx, s.exec, &riverpilot.PeriodicJobGetAllParams{
			Schema: s.Config.Schema,
		})
		if err != nil {
			return err
		}

		for _, hook := range s.Config.PluginLookupGlobal.ByKind(pluginlookup.PluginKindHookPeriodicJobsStart) {
			if err := hook.(rivertype.HookPeriodicJobsStart).Start(ctx, &rivertype.HookPeriodicJobsStartParams{ //nolint:forcetypeassert
				DurableJobs: sliceutil.Map(initialPeriodicJobs, func(job *riverpilot.PeriodicJob) *rivertype.DurablePeriodicJob {
					return (*rivertype.DurablePeriodicJob)(job)
				}),
			}); err != nil {
				return err
			}
		}

		initialPeriodicJobsMap = sliceutil.KeyBy(initialPeriodicJobs,
			func(j *riverpilot.PeriodicJob) (string, time.Time) { return j.ID, j.NextRunAt })
		s.mu.Lock()
		for _, periodicJob := range s.periodicJobs {
			_, periodicJob.keepAlive = initialPeriodicJobsMap[periodicJob.ID]
		}
		s.mu.Unlock()

		subServices = []startstop.Service{
			startstop.StartStopFunc(s.periodicJobKeepAliveAndReapPeriodically),
		}
		stopServicesOnError := func() {
			startstop.StopAllParallel(subServices...)
		}
		if err := startstop.StartAll(ctx, subServices...); err != nil {
			stopServicesOnError()
			return err
		}

		return nil
	}(); err != nil {
		stopped()
		return err
	}

	go func() {
		started()
		defer stopped() // this defer should come first so it's last out

		s.Logger.DebugContext(ctx, s.Name+riversharedmaintenance.LogPrefixRunLoopStarted)
		defer s.Logger.DebugContext(ctx, s.Name+riversharedmaintenance.LogPrefixRunLoopStopped)

		defer startstop.StopAllParallel(subServices...)

		// Drain the signal to recalculate next run if it's been sent (i.e. Add
		// or AddMany called before Start). We're about to schedule jobs from
		// scratch, and therefore don't need to immediately do so again.
		select {
		case <-s.recalculateNextRun:
		default:
		}

		var lastHandleSeen rivertype.PeriodicJobHandle = -1 // so handle 0 is considered

		validateInsertRunOnStartAndScheduleNewlyAdded := func() {
			if ctx.Err() != nil {
				return
			}

			var (
				now  = s.Time.Now()
				runs []*periodicJobRun
			)

			func() {
				s.mu.RLock()
				defer s.mu.RUnlock()

				// Handle periodic jobs in sorted order so we can correctly account
				// for the most recently added one that we've seen.
				sortedPeriodicJobHandles := maputil.Keys(s.periodicJobs)
				slices.Sort(sortedPeriodicJobHandles)

				for _, handle := range sortedPeriodicJobHandles {
					if handle <= lastHandleSeen {
						continue
					}

					lastHandleSeen = handle

					periodicJob := s.periodicJobs[handle].mustValidate()

					if nextRunAt, ok := initialPeriodicJobsMap[periodicJob.ID]; periodicJob.ID != "" && ok {
						periodicJob.nextRunAt = nextRunAt
						delete(initialPeriodicJobsMap, periodicJob.ID)
					} else {
						periodicJob.nextRunAt = periodicJob.ScheduleFunc(now)
					}

					run := &periodicJobRun{handle: handle, periodicJob: periodicJob, upsertParams: s.upsertParams(periodicJob)}
					if periodicJob.RunOnStart {
						run.insertParams = s.insertParamsFromConstructor(ctx, periodicJob.ID, periodicJob.ConstructorFunc, now)
					}
					runs = append(runs, run)
				}
			}()

			numInserted := s.insertRuns(ctx, runs)

			if numInserted > 0 {
				s.Logger.DebugContext(ctx, s.Name+": Inserted RunOnStart jobs", "num_jobs", numInserted)
			}
		}

		// Run any jobs that need to run on start and calculate initial runs.
		validateInsertRunOnStartAndScheduleNewlyAdded()

		s.TestSignals.EnteredLoop.Signal(struct{}{})

		timerUntilNextRun := time.NewTimer(s.timeUntilNextRun())

		for {
			select {
			case <-timerUntilNextRun.C:
				var (
					now  = s.Time.Now()
					runs []*periodicJobRun
				)

				// Add a small margin to the current time so we're not only
				// running jobs that are already ready, but also ones ready at
				// this exact moment or ready in the very near future.
				nowWithMargin := now.Add(100 * time.Millisecond)

				func() {
					s.mu.RLock()
					defer s.mu.RUnlock()

					for handle, periodicJob := range s.periodicJobs {
						if periodicJob.nextRunAt.IsZero() || !periodicJob.nextRunAt.Before(nowWithMargin) {
							continue
						}

						run := &periodicJobRun{handle: handle, periodicJob: periodicJob}
						run.insertParams = s.insertParamsFromConstructor(ctx, periodicJob.ID, periodicJob.ConstructorFunc, periodicJob.nextRunAt)

						// Although we may have inserted a new job a little
						// preemptively due to the margin applied above, try to stay
						// as true as possible to the original schedule by using the
						// original run time when calculating the next one.
						periodicJob.nextRunAt = periodicJob.ScheduleFunc(periodicJob.nextRunAt)

						run.upsertParams = s.upsertParams(periodicJob)
						runs = append(runs, run)
					}
				}()

				s.insertRuns(ctx, runs)

			case <-s.recalculateNextRun:
				if !timerUntilNextRun.Stop() {
					<-timerUntilNextRun.C
				}

			case <-ctx.Done():
				// Clean up timer resources. We know it has _not_ received from the
				// timer since its last reset because that would have led us to the case
				// above instead of here.
				if !timerUntilNextRun.Stop() {
					<-timerUntilNextRun.C
				}
				return
			}

			// Insert any RunOnStart initial runs for new jobs that've been
			// added since the last run loop.
			validateInsertRunOnStartAndScheduleNewlyAdded()

			// Reset the timer after the insert loop has finished so it's
			// paused during work. Makes its firing more deterministic.
			timerUntilNextRun.Reset(s.timeUntilNextRun())
		}
	}()

	return nil
}

// insertRuns inserts the jobs and next run times of the given runs, and returns
// the number of jobs inserted.
//
// All runs normally share one transaction. If inserting or upserting them
// fails, each is tried again in a transaction of its own, because otherwise a
// periodic job that can never be inserted would also lose the runs of every job
// that's due at the same time as it. Runs that still fail are logged and
// skipped until their next scheduled time.
//
// The failure may also come from the database, such as a lock timeout. That
// isn't told apart from a job that can't be inserted, so all separate inserts
// share one time limit to not hold up other periodic jobs for long.
func (s *PeriodicJobEnqueuer) insertRuns(ctx context.Context, runs []*periodicJobRun) int {
	numInserted, rejected, err := s.insertRunsTx(ctx, runs)
	if err == nil || ctx.Err() != nil {
		return numInserted
	}
	if !rejected || len(runs) < 2 {
		s.logInsertRunsError(ctx, runs, err)
		return 0
	}

	s.Logger.WarnContext(ctx, s.Name+": Error inserting periodic jobs together; inserting each one separately",
		"error", err.Error(), "num_periodic_jobs", len(runs))

	separateCtx, cancel := context.WithTimeout(ctx, riversharedmaintenance.TimeoutDefault)
	defer cancel()

	for i, run := range runs {
		numInsertedRun, rejected, err := s.insertRunsTx(separateCtx, []*periodicJobRun{run})
		numInserted += numInsertedRun
		switch {
		case ctx.Err() != nil:
			return numInserted
		case err != nil && !rejected:
			s.logInsertRunsError(ctx, runs[i:], err)
			return numInserted
		case err != nil:
			s.logInsertRunsError(ctx, []*periodicJobRun{run}, err)
		}
	}

	return numInserted
}

// insertRunsTx inserts the jobs and next run times of the given runs in one
// transaction. It returns the number of jobs inserted and, along with an error,
// whether one of the runs may have caused it. They didn't if time ran out, or if
// the transaction couldn't be started or committed. A failed commit may have
// taken effect, so trying again could insert its jobs twice.
func (s *PeriodicJobEnqueuer) insertRunsTx(ctx context.Context, runs []*periodicJobRun) (int, bool, error) {
	var (
		insertParamsMany = make([]*rivertype.JobInsertParams, 0, len(runs))
		upsertParams     = &riverpilot.PeriodicJobUpsertManyParams{Schema: s.Config.Schema}
	)
	for _, run := range runs {
		if run.insertParams != nil {
			// Insert hooks and middleware may change the params they're given,
			// so pass a copy in case the run has to be inserted again.
			insertParams := *run.insertParams
			insertParamsMany = append(insertParamsMany, &insertParams)
		}
		if run.upsertParams != nil {
			upsertParams.Jobs = append(upsertParams.Jobs, run.upsertParams)
		}
	}

	if len(insertParamsMany) < 1 && len(upsertParams.Jobs) < 1 {
		return 0, false, nil
	}

	ctx, cancel := context.WithTimeout(ctx, riversharedmaintenance.TimeoutDefault)
	defer cancel()

	if ctx.Err() != nil {
		return 0, false, ctx.Err()
	}

	tx, err := s.exec.Begin(ctx)
	if err != nil {
		return 0, false, fmt.Errorf("error starting transaction: %w", err)
	}
	defer dbutil.RollbackWithoutCancel(ctx, tx)

	if len(insertParamsMany) > 0 {
		if _, err := s.Config.Insert(ctx, tx, insertParamsMany); err != nil {
			return 0, ctx.Err() == nil, fmt.Errorf("error inserting jobs: %w", err)
		}
	}

	if len(upsertParams.Jobs) > 0 {
		if _, err := s.Config.Pilot.PeriodicJobUpsertMany(ctx, tx, upsertParams); err != nil {
			return 0, ctx.Err() == nil, fmt.Errorf("error upserting next run times: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, false, fmt.Errorf("error committing transaction: %w", err)
	}

	if len(upsertParams.Jobs) > 0 {
		s.mu.Lock()
		for _, run := range runs {
			if run.upsertParams != nil && s.periodicJobs[run.handle] == run.periodicJob {
				run.periodicJob.keepAlive = true
			}
		}
		s.mu.Unlock()
	}

	if len(insertParamsMany) > 0 {
		s.TestSignals.InsertedJobs.Signal(struct{}{})
	}
	if len(upsertParams.Jobs) > 0 {
		s.TestSignals.PeriodicJobUpserted.Signal(struct{}{})
	}

	return len(insertParamsMany), false, nil
}

// insertParamsFromConstructor returns params for the periodic job's next job, or
// nil if there's nothing to insert.
func (s *PeriodicJobEnqueuer) insertParamsFromConstructor(ctx context.Context, periodicJobID string, constructorFunc func() (*rivertype.JobInsertParams, error), scheduledAt time.Time) *rivertype.JobInsertParams {
	insertParams, err := constructorFunc()
	if err != nil {
		if errors.Is(err, ErrNoJobToInsert) {
			s.Logger.InfoContext(ctx, s.Name+": nil returned from periodic job constructor, skipping")
			s.TestSignals.SkippedJob.Signal(struct{}{})
			return nil
		}
		s.Logger.ErrorContext(ctx, s.Name+": Internal error generating periodic job", "error", err.Error())
		return nil
	}

	if insertParams.ScheduledAt == nil {
		insertParams.ScheduledAt = &scheduledAt
	}

	if periodicJobID != "" {
		var err error
		if insertParams.Metadata, err = sjson.SetBytes(insertParams.Metadata, rivercommon.MetadataKeyPeriodicJobID, periodicJobID); err != nil {
			s.Logger.ErrorContext(ctx, s.Name+": Error setting periodic metadata", "error", err.Error())
		}
	}

	if insertParams.Metadata, err = sjson.SetBytes(insertParams.Metadata, "periodic", true); err != nil {
		s.Logger.ErrorContext(ctx, s.Name+": Error setting periodic metadata", "error", err.Error())
		return nil
	}

	return insertParams
}

func (s *PeriodicJobEnqueuer) logInsertRunsError(ctx context.Context, runs []*periodicJobRun, err error) {
	attrs := []any{"error", err.Error(), "num_periodic_jobs", len(runs)}
	if len(runs) == 1 {
		if runs[0].periodicJob.ID != "" {
			attrs = append(attrs, "periodic_job_id", runs[0].periodicJob.ID)
		}
		if runs[0].insertParams != nil {
			attrs = append(attrs, "kind", runs[0].insertParams.Kind)
		}
	}
	s.Logger.ErrorContext(ctx, s.Name+": Error inserting periodic jobs", attrs...)
}

func (s *PeriodicJobEnqueuer) periodicJobKeepAliveAndReapPeriodically(ctx context.Context, shouldStart bool, started, stopped func()) error {
	if !shouldStart {
		return nil
	}

	go func() {
		started()
		defer stopped() // this defer should come first so it's last out

		ticker := timeutil.NewTickerWithInitialTick(ctx, 10*time.Minute)
		for {
			select {
			case <-ctx.Done():
				return

			case <-ticker.C:
				func() {
					s.mu.RLock()
					defer s.mu.RUnlock()

					if len(s.periodicJobIDs) > 0 {
						// Can be empty. The call still reaps expired rows.
						ids := make([]string, 0, len(s.periodicJobIDs))
						for id, handle := range s.periodicJobIDs {
							if s.periodicJobs[handle].keepAlive {
								ids = append(ids, id)
							}
						}

						if _, err := s.Config.Pilot.PeriodicJobKeepAliveAndReap(ctx, s.exec, &riverpilot.PeriodicJobKeepAliveAndReapParams{
							ID:     ids,
							Schema: s.Config.Schema,
						}); err != nil {
							if ctx.Err() == nil {
								s.Logger.ErrorContext(ctx, s.Name+": Error executing periodic job keep alive and reap", "error", err.Error())
							}
							return
						}
					}

					s.TestSignals.PeriodicJobKeepAliveAndReap.Signal(struct{}{})
				}()
			}
		}
	}()

	return nil
}

const periodicJobEnqueuerVeryLongDuration = 24 * time.Hour

func (s *PeriodicJobEnqueuer) timeUntilNextRun() time.Duration {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// With no configured jobs, just return a big duration for the loop to block
	// on.
	if len(s.periodicJobs) < 1 {
		return periodicJobEnqueuerVeryLongDuration
	}

	var (
		firstNextRunAt time.Time
		now            = s.Time.Now()
	)

	for _, periodicJob := range s.periodicJobs {
		// Jobs may have been added after service start, but before this
		// function runs for the first time. They're not scheduled properly yet,
		// but they will be soon, at which point this function will run again.
		// Skip them for now.
		if periodicJob.nextRunAt.IsZero() {
			continue
		}

		// In case we detect a job that should've run before now, immediately short
		// circuit with a 0 duration. This avoids needlessly iterating through the
		// rest of the loop when we already know we're overdue for the next job.
		if periodicJob.nextRunAt.Before(now) {
			return 0
		}

		if firstNextRunAt.IsZero() || periodicJob.nextRunAt.Before(firstNextRunAt) {
			firstNextRunAt = periodicJob.nextRunAt
		}
	}

	// Only encountered unscheduled jobs (see comment above). Don't schedule
	// anything for now.
	if firstNextRunAt.IsZero() {
		return periodicJobEnqueuerVeryLongDuration
	}

	return firstNextRunAt.Sub(now)
}

// upsertParams returns params to save a periodic job's next run time, or nil if
// it has no ID to save the time under.
func (s *PeriodicJobEnqueuer) upsertParams(periodicJob *PeriodicJob) *riverpilot.PeriodicJobUpsertParams {
	if periodicJob.ID == "" {
		return nil
	}

	return &riverpilot.PeriodicJobUpsertParams{
		ID:        periodicJob.ID,
		NextRunAt: periodicJob.nextRunAt,
		UpdatedAt: s.Time.Now(),
	}
}

// Adds a unique ID to known periodic job IDs, erroring in case of a duplicate.
func addUniqueID(periodicJobIDs map[string]rivertype.PeriodicJobHandle, id string, handle rivertype.PeriodicJobHandle) error {
	if id == "" {
		return nil
	}

	if _, ok := periodicJobIDs[id]; ok {
		return duplicatePeriodicJobIDError(id)
	}

	periodicJobIDs[id] = handle
	return nil
}

func duplicatePeriodicJobIDError(id string) error {
	return errors.New("periodic job with ID already registered: " + id)
}
