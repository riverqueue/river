// Package riverdriver exposes generic constructs to be implemented by specific
// drivers that wrap third party database packages, with the aim being to keep
// the main River interface decoupled from a specific database package so that
// other packages or other major versions of packages can be supported in future
// River versions.
//
// River currently only supports Pgx v5, and the interface here wrap it with
// only the thinnest possible layer. Adding support for alternate packages will
// require the interface to change substantially, and therefore it should not be
// implemented or invoked by user code. Changes to interfaces in this package
// WILL NOT be considered breaking changes for purposes of River's semantic
// versioning.
package riverdriver

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/riverqueue/river/rivertype"
)

const AllQueuesString = "*"

const (
	DatabaseNamePostgres = "postgres"
	DatabaseNameSQLite   = "sqlite"
)

const MigrationLineMain = "main"

var (
	ErrClosedPool     = errors.New("underlying driver pool is closed")
	ErrNotImplemented = errors.New("driver does not implement this functionality")

	// ErrStatementRejected matches an error from a statement that the database
	// rejected in a way that may be the fault of the values in it, like a null
	// character. The same statement would fail again, but others can succeed.
	ErrStatementRejected = errors.New("database rejected statement")

	// ErrStatementTimeout matches an error from a statement that the database gave
	// up on, like because it waited too long for a locked row. The same statement
	// can succeed later.
	ErrStatementTimeout = errors.New("database timed out statement")
)

// Driver provides a database driver for use with river.Client.
//
// Its purpose is to wrap the interface of a third party database package, with
// the aim being to keep the main River interface decoupled from a specific
// database package so that other packages or major versions of packages can be
// supported in future River versions.
//
// River currently only supports Pgx v5, and this interface wraps it with only
// the thinnest possible layer. Adding support for alternate packages will
// require it to change substantially, and therefore it should not be
// implemented or invoked by user code. Changes to this interface WILL NOT be
// considered breaking changes for purposes of River's semantic versioning.
//
// API is not stable. DO NOT IMPLEMENT.
type Driver[TTx any] interface {
	// ArgPlaceholder is the placeholder character used in query positional
	// arguments, so "$" for "$1", "$2", "$3", etc. This is a "$" for Postgres
	// and "?" for SQLite.
	//
	// API is not stable. DO NOT USE.
	ArgPlaceholder() string

	// DatabaseName is the name of the database that the driver targets like
	// "postgres" or "sqlite". This is used for purposes like a cache key prefix
	// in riverdbtest so that multiple drivers may share schemas as long as they
	// target the same database.
	//
	// API is not stable. DO NOT USE.
	DatabaseName() string

	// GetExecutor gets an executor for the driver.
	//
	// API is not stable. DO NOT USE.
	GetExecutor() Executor

	// GetListener gets a listener for purposes of receiving notifications.
	//
	// API is not stable. DO NOT USE.
	GetListener(params *GetListenenerParams) Listener

	// GetMigrationDefaultLines gets default migration lines that should be
	// applied when using this driver. This is mainly used by riverdbtest to
	// figure out what migration lines should be available by default for new
	// test schemas.
	//
	// API is not stable. DO NOT USE.
	GetMigrationDefaultLines() []string

	// GetMigrationFS gets a filesystem containing migrations for the driver.
	//
	// Each set of migration files is expected to exist within the filesystem as
	// `migration/<line>/`. For example:
	//
	//     migration/main/001_create_river_migration.up.sql
	//
	// API is not stable. DO NOT USE.
	GetMigrationFS(line string) fs.FS

	// GetMigrationLines gets supported migration lines from the driver. Most
	// drivers will only support a single line: MigrationLineMain.
	//
	// API is not stable. DO NOT USE.
	GetMigrationLines() []string

	// GetMigrationTruncateTables gets the tables that should be truncated
	// before or after tests for a specific migration line returned by this
	// driver. Tables to truncate doesn't need to consider intermediary states,
	// and should return tables for the latest migration version.
	//
	// API is not stable. DO NOT USE.
	GetMigrationTruncateTables(line string, version int) []string

	// PoolIsSet returns true if the driver is configured with a database pool.
	//
	// API is not stable. DO NOT USE.
	PoolIsSet() bool

	// PoolSet sets a database pool into a driver will a nil pool. This is meant
	// only for use in testing, and only in specific circumstances where it's
	// needed. The pool in a driver should generally be treated as immutable
	// because it's inherited by driver executors, and changing if when active
	// executors exist will cause problems.
	//
	// Most drivers don't implement this function and return ErrNotImplemented.
	//
	// Drivers should only set a pool if the previous pool was nil (to help root
	// out bugs where something unexpected is happening), and panic in case a
	// pool is set to a driver twice.
	//
	// API is not stable. DO NOT USE.
	PoolSet(dbPool any) error

	// SQLFragmentColumnContainsAll generates an SQL fragment to be included as
	// a predicate in a `WHERE` query for a collection column containing all of
	// the given values. Postgres uses array containment while SQLite compares
	// values from a JSON array.
	//
	// API is not stable. DO NOT USE.
	SQLFragmentColumnContainsAll(column, namedArg string, values []string) (string, any, error)

	// SQLFragmentColumnContainsAny generates an SQL fragment to be included as
	// a predicate in a `WHERE` query for a collection column containing at least
	// one of the given values. Postgres uses array overlap while SQLite
	// compares values from a JSON array.
	//
	// API is not stable. DO NOT USE.
	SQLFragmentColumnContainsAny(column, namedArg string, values []string) (string, any, error)

	// SQLFragmentColumnIn generates an SQL fragment to be included as a
	// predicate in a `WHERE` query for the existence of a set of values in a
	// column like `id IN (...)`. The actual implementation depends on support
	// for specific data types. Postgres uses arrays while SQLite uses a JSON
	// fragment with `json_each`.
	//
	// API is not stable. DO NOT USE.
	SQLFragmentColumnIn(column string, values any) (string, any, error)

	// SupportsListener gets whether this driver supports a listener. Drivers
	// that don't support a listener support poll only mode only.
	// Before InitDriver, this reports the driver's default capability; callers
	// must recheck after initialization to account for the database server.
	//
	// API is not stable. DO NOT USE.
	SupportsListener() bool

	// SupportsListenNotify indicates whether the driver can broadcast
	// notifications that a listener can receive, either through a native
	// database mechanism like Postgres LISTEN/NOTIFY or a driver-specific
	// emulation. This differs from SupportsListener in that even if a driver
	// doesn't support a listener but the database supports the underlying
	// notification mechanism, it will still broadcast in case there are other
	// clients/drivers on the database that do support a listener. If
	// notifications can't be supported at all, no broadcast attempt is made.
	// Like SupportsListener, this is refined by InitDriver. Executors also
	// initialize lazily before sending notifications for clients that never start.
	//
	// API is not stable. DO NOT USE.
	SupportsListenNotify() bool

	// TimePrecision returns the maximum time resolution supported by the
	// database. This is used in test assertions when checking round trips on
	// timestamps.
	//
	// API is not stable. DO NOT USE.
	TimePrecision() time.Duration

	// UnwrapExecutor gets an executor from a driver transaction.
	//
	// API is not stable. DO NOT USE.
	UnwrapExecutor(tx TTx) ExecutorTx

	// UnwrapTx gets a driver transaction from an executor. This is currently
	// only needed for test transaction helpers.
	//
	// API is not stable. DO NOT USE.
	UnwrapTx(execTx ExecutorTx) TTx
}

// Executor provides River operations against a database. It may be a database
// pool or transaction.
//
// API is not stable. DO NOT IMPLEMENT.
type Executor interface {
	// Begin begins a new subtransaction. ErrSubTxNotSupported may be returned
	// if the executor is a transaction and the driver doesn't support
	// subtransactions (like riverdriver/riverdatabasesql for database/sql).
	Begin(ctx context.Context) (ExecutorTx, error)

	// ColumnExists checks whether a column for a particular table exists for
	// the schema in the current search schema.
	ColumnExists(ctx context.Context, params *ColumnExistsParams) (bool, error)

	// Exec executes raw SQL. Used for migrations.
	Exec(ctx context.Context, sql string, args ...any) error

	// IndexDropIfExists drops a database index if exists. This abstraction is a
	// little leaky right now because Postgres runs this `CONCURRENTLY` and
	// that's not possible in SQLite.
	//
	// API is not stable. DO NOT USE.
	IndexDropIfExists(ctx context.Context, params *IndexDropIfExistsParams) error
	IndexExists(ctx context.Context, params *IndexExistsParams) (bool, error)
	IndexesExist(ctx context.Context, params *IndexesExistParams) (map[string]bool, error)

	// IndexReindex reindexes a database index. This abstraction is a little
	// leaky right now because Postgres runs this `CONCURRENTLY` and that's not
	// possible in SQLite.
	//
	// API is not stable. DO NOT USE.
	IndexReindex(ctx context.Context, params *IndexReindexParams) error
	IndexReindexArtifacts(ctx context.Context, params *IndexReindexArtifactsParams) ([]string, error)

	// InitDriver initializes driver-specific state using information read from
	// the database. Implementations must be safe to call concurrently and
	// repeatedly, and should cache successfully initialized state.
	InitDriver(ctx context.Context) error

	JobCancel(ctx context.Context, params *JobCancelParams) (*rivertype.JobRow, error)
	JobCountByAllStates(ctx context.Context, params *JobCountByAllStatesParams) (map[rivertype.JobState]int, error)
	JobCountByQueueAndState(ctx context.Context, params *JobCountByQueueAndStateParams) ([]*JobCountByQueueAndStateResult, error)
	JobCountByState(ctx context.Context, params *JobCountByStateParams) (int, error)
	JobDelete(ctx context.Context, params *JobDeleteParams) (*rivertype.JobRow, error)
	JobDeleteBefore(ctx context.Context, params *JobDeleteBeforeParams) (int, error)
	JobDeleteMany(ctx context.Context, params *JobDeleteManyParams) ([]*rivertype.JobRow, error)

	// JobGetAvailable locks available jobs for work, moving them to `running`.
	// A locked job whose row can't be fully decoded doesn't fail the call.
	// It's included in Jobs with an entry in DecodeErrors so that the caller
	// can fail its attempt instead of working the partial row.
	JobGetAvailable(ctx context.Context, params *JobGetAvailableParams) (*JobGetAvailableResult, error)

	JobGetByID(ctx context.Context, params *JobGetByIDParams) (*rivertype.JobRow, error)
	JobGetByIDMany(ctx context.Context, params *JobGetByIDManyParams) ([]*rivertype.JobRow, error)
	JobGetByKindMany(ctx context.Context, params *JobGetByKindManyParams) ([]*rivertype.JobRow, error)

	// JobGetCancelRequested returns IDs of running jobs with a cancellation request,
	// restricted to the provided IDs.
	JobGetCancelRequested(ctx context.Context, params *JobGetCancelRequestedParams) ([]int64, error)

	// JobGetStuck gets jobs that have been running since before a horizon. A
	// job row that can't be fully decoded is returned with the fields that
	// couldn't be decoded left empty so that one bad row can't prevent stuck
	// jobs from being rescued.
	JobGetStuck(ctx context.Context, params *JobGetStuckParams) ([]*rivertype.JobRow, error)

	JobInsertFastMany(ctx context.Context, params *JobInsertFastManyParams) ([]*JobInsertFastResult, error)
	JobInsertFastManyNoReturning(ctx context.Context, params *JobInsertFastManyParams) (int, error)
	JobInsertFull(ctx context.Context, params *JobInsertFullParams) (*rivertype.JobRow, error)
	JobInsertFullMany(ctx context.Context, jobs *JobInsertFullManyParams) ([]*rivertype.JobRow, error)
	JobKindList(ctx context.Context, params *JobKindListParams) ([]string, error)
	JobList(ctx context.Context, params *JobListParams) ([]*rivertype.JobRow, error)
	JobRescueMany(ctx context.Context, params *JobRescueManyParams) (*struct{}, error)
	JobRetry(ctx context.Context, params *JobRetryParams) (*rivertype.JobRow, error)
	JobSchedule(ctx context.Context, params *JobScheduleParams) ([]*JobScheduleResult, error)

	// JobSetStateIfRunningMany sets the state of running jobs, returning the
	// resulting rows. A job row that can't be fully decoded is returned with
	// the fields that couldn't be decoded left empty so that the state of an
	// undecodable job can be set without failing the other jobs set with it.
	//
	// A job that isn't running keeps its state, but still receives metadata
	// updates. A job that's on a different attempt than the expected one isn't
	// changed at all. Either way, its current row is returned.
	JobSetStateIfRunningMany(ctx context.Context, params *JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error)

	JobUpdate(ctx context.Context, params *JobUpdateParams) (*rivertype.JobRow, error)
	JobUpdateFull(ctx context.Context, params *JobUpdateFullParams) (*rivertype.JobRow, error)
	LeaderAttemptElect(ctx context.Context, params *LeaderElectParams) (*Leader, error)
	LeaderAttemptReelect(ctx context.Context, params *LeaderReelectParams) (*Leader, error)
	LeaderDeleteExpired(ctx context.Context, params *LeaderDeleteExpiredParams) (int, error)
	LeaderGetElectedLeader(ctx context.Context, params *LeaderGetElectedLeaderParams) (*Leader, error)
	LeaderInsert(ctx context.Context, params *LeaderInsertParams) (*Leader, error)
	LeaderResign(ctx context.Context, params *LeaderResignParams) (bool, error)

	// MigrationDeleteAssumingMainMany deletes many migrations assuming
	// everything is on the main line. This is suitable for use in databases on
	// a version before the `line` column exists.
	MigrationDeleteAssumingMainMany(ctx context.Context, params *MigrationDeleteAssumingMainManyParams) ([]*Migration, error)

	// MigrationDeleteByLineAndVersionMany deletes many migration versions on a
	// particular line.
	MigrationDeleteByLineAndVersionMany(ctx context.Context, params *MigrationDeleteByLineAndVersionManyParams) ([]*Migration, error)

	// MigrationGetAllAssumingMain gets all migrations assuming everything is on
	// the main line. This is suitable for use in databases on a version before
	// the `line` column exists.
	MigrationGetAllAssumingMain(ctx context.Context, params *MigrationGetAllAssumingMainParams) ([]*Migration, error)

	// MigrationGetByLine gets all currently applied migrations.
	MigrationGetByLine(ctx context.Context, params *MigrationGetByLineParams) ([]*Migration, error)

	// MigrationInsertMany inserts many migration versions.
	MigrationInsertMany(ctx context.Context, params *MigrationInsertManyParams) ([]*Migration, error)

	// MigrationInsertManyAssumingMain inserts many migrations, assuming they're
	// on the main line. This operation is necessary for compatibility before
	// the `line` column was added to the migrations table.
	MigrationInsertManyAssumingMain(ctx context.Context, params *MigrationInsertManyAssumingMainParams) ([]*Migration, error)

	// NotificationDeleteBefore deletes up to Max notifications before a certain
	// time horizon, oldest first.
	//
	// A "notification" in this context refers to a row in `river_notification`
	// which is a special table implemented in some databases (e.g. SQLite) that
	// simulates Postgres' listen/notify when not available.
	NotificationDeleteBefore(ctx context.Context, params *NotificationDeleteBeforeParams) (int, error)

	NotifyMany(ctx context.Context, params *NotifyManyParams) error

	// Ping checks that the database is reachable.
	Ping(ctx context.Context) error

	PGAdvisoryXactLock(ctx context.Context, key int64) (*struct{}, error)

	QueueCreateOrSetUpdatedAt(ctx context.Context, params *QueueCreateOrSetUpdatedAtParams) (*rivertype.Queue, error)
	QueueDeleteExpired(ctx context.Context, params *QueueDeleteExpiredParams) ([]string, error)
	QueueGet(ctx context.Context, params *QueueGetParams) (*rivertype.Queue, error)
	QueueList(ctx context.Context, params *QueueListParams) ([]*rivertype.Queue, error)
	QueueNameList(ctx context.Context, params *QueueNameListParams) ([]string, error)
	QueuePause(ctx context.Context, params *QueuePauseParams) error
	QueueResume(ctx context.Context, params *QueueResumeParams) error
	QueueUpdate(ctx context.Context, params *QueueUpdateParams) (*rivertype.Queue, error)
	QueryRow(ctx context.Context, sql string, args ...any) Row

	SchemaCreate(ctx context.Context, params *SchemaCreateParams) error
	SchemaDrop(ctx context.Context, params *SchemaDropParams) error
	SchemaGetExpired(ctx context.Context, params *SchemaGetExpiredParams) ([]string, error)

	// TableExists checks whether a table exists for the schema in the current
	// search schema.
	TableExists(ctx context.Context, params *TableExistsParams) (bool, error)

	// TableRepack repacks a table to reclaim space from dead tuples. On
	// Postgres >= 19, this uses `REPACK (CONCURRENTLY)` which doesn't take an
	// exclusive lock. On older versions, it falls back to `VACUUM FULL` which
	// does take an exclusive lock and blocks all access to the table.
	//
	// API is not stable. DO NOT USE.
	TableRepack(ctx context.Context, params *TableRepackParams) error

	TableTruncate(ctx context.Context, params *TableTruncateParams) error
}

// ExecutorTx is an executor which is a transaction. In addition to standard
// Executor operations, it may be committed or rolled back.
//
// API is not stable. DO NOT IMPLEMENT.
type ExecutorTx interface {
	Executor

	// Commit commits the transaction.
	//
	// API is not stable. DO NOT USE.
	Commit(ctx context.Context) error

	// Rollback rolls back the transaction.
	//
	// API is not stable. DO NOT USE.
	Rollback(ctx context.Context) error
}

type GetListenenerParams struct {
	Schema string
}

// Listener listens for notifications. In Postgres, this is a database
// connection where `LISTEN` has been run.
//
// API is not stable. DO NOT IMPLEMENT.
type Listener interface {
	Close(ctx context.Context) error
	Connect(ctx context.Context) error
	Listen(ctx context.Context, topic string) error
	Ping(ctx context.Context) error
	Schema() string
	SetAfterConnectExec(sql string) // should only ever be used in testing
	Unlisten(ctx context.Context, topic string) error
	WaitForNotification(ctx context.Context) (*Notification, error)
}

type Notification struct {
	Payload string
	Topic   string
}

type ColumnExistsParams struct {
	Column string
	Schema string
	Table  string
}

type IndexDropIfExistsParams struct {
	Index  string
	Schema string
}

type IndexExistsParams struct {
	Index  string
	Schema string
}

type IndexesExistParams struct {
	IndexNames []string
	Schema     string
}

type JobCancelParams struct {
	ID                int64
	CancelAttemptedAt time.Time
	ControlTopic      string
	Now               *time.Time
	Schema            string
}

type JobCountByAllStatesParams struct {
	Schema string
}

type JobCountByQueueAndStateParams struct {
	QueueNames []string
	Schema     string
}

type JobCountByQueueAndStateResult struct {
	CountAvailable int64
	CountRunning   int64
	Queue          string
}

type JobCountByStateParams struct {
	Schema string
	State  rivertype.JobState
}

type JobDeleteParams struct {
	ID     int64
	Schema string
}

type JobDeleteBeforeParams struct {
	CancelledDoDelete           bool
	CancelledFinalizedAtHorizon time.Time
	CompletedDoDelete           bool
	CompletedFinalizedAtHorizon time.Time
	DiscardedDoDelete           bool
	DiscardedFinalizedAtHorizon time.Time
	Max                         int
	QueuesExcluded              []string
	QueuesIncluded              []string
	Schema                      string
}

type JobDeleteManyParams JobListParams

type JobGetAvailableParams struct {
	ClientID string

	// Kind restricts claims to these kinds. Nil allows every kind; an empty,
	// non-nil slice allows none. Filtering occurs before the limit and locking.
	Kind []string

	MaxAttemptedBy int
	MaxToLock      int
	Now            *time.Time
	ProducerID     int64
	Queue          string
	Schema         string
}

// JobGetAvailableResult is the result of JobGetAvailable.
type JobGetAvailableResult struct {
	// DecodeErrors contains decode errors keyed by job ID. It's nil when all
	// rows decoded successfully. Each entry corresponds to a row in Jobs whose
	// attempt should be failed instead of worked.
	DecodeErrors map[int64]error

	// Jobs contains every locked job, including rows that couldn't be fully
	// decoded. Fields that couldn't be decoded are left empty, with the error
	// recorded in DecodeErrors. Every job has been moved to `running`.
	Jobs []*rivertype.JobRow
}

type JobGetByIDParams struct {
	ID     int64
	Schema string
}

type JobGetByIDManyParams struct {
	ID     []int64
	Schema string
}

type JobGetByKindManyParams struct {
	Kind   []string
	Schema string
}

// JobGetCancelRequestedParams restricts cancellation checks to specific job IDs.
type JobGetCancelRequestedParams struct {
	ID     []int64
	Schema string
}

type JobGetStuckParams struct {
	AfterID      int64
	Max          int
	Schema       string
	StuckHorizon time.Time
}

type JobInsertFastParams struct {
	ID *int64
	// Args contains the raw underlying job arguments struct. It has already been
	// encoded into EncodedArgs, but the original is kept here for to leverage its
	// struct tags and interfaces, such as for use in unique key generation.
	Args         rivertype.JobArgs
	CreatedAt    *time.Time
	EncodedArgs  []byte
	Kind         string
	MaxAttempts  int
	Metadata     []byte
	Priority     int
	Queue        string
	ScheduledAt  *time.Time
	State        rivertype.JobState
	Tags         []string
	UniqueKey    []byte
	UniqueStates byte
}

type JobInsertFastManyParams struct {
	Jobs   []*JobInsertFastParams
	Schema string
}

type JobInsertFastResult struct {
	Job                      *rivertype.JobRow
	UniqueSkippedAsDuplicate bool
}

type JobInsertFullParams struct {
	Attempt      int
	AttemptedAt  *time.Time
	AttemptedBy  []string
	CreatedAt    *time.Time
	EncodedArgs  []byte
	Errors       [][]byte
	FinalizedAt  *time.Time
	Kind         string
	MaxAttempts  int
	Metadata     []byte
	Priority     int
	Queue        string
	ScheduledAt  *time.Time
	Schema       string
	State        rivertype.JobState
	Tags         []string
	UniqueKey    []byte
	UniqueStates byte
}

type JobInsertFullManyParams struct {
	Jobs   []*JobInsertFullParams
	Schema string
}

type JobKindListParams struct {
	After   string
	Exclude []string
	Match   string
	Max     int
	Schema  string
}

type JobListParams struct {
	Max           int32
	NamedArgs     map[string]any
	OrderByClause string
	Schema        string
	WhereClause   string
}

type JobRescueManyParams struct {
	ID           []int64
	Error        [][]byte
	FinalizedAt  []*time.Time
	ScheduledAt  []time.Time
	Schema       string
	State        []string
	StuckHorizon time.Time
}

type JobRetryParams struct {
	ID     int64
	Now    *time.Time
	Schema string
}

type JobScheduleParams struct {
	Max    int
	Now    *time.Time
	Schema string
}

type JobScheduleResult struct {
	Job               rivertype.JobRow
	ConflictDiscarded bool
}

// JobSetStateIfRunningParams are parameters to update the state of a currently
// running job. Use one of the constructors below to ensure a correct
// combination of parameters.
type JobSetStateIfRunningParams struct {
	ID      int64
	Attempt *int
	ErrData []byte

	// ExpectedAttempt and ExpectedAttemptedAt identify the attempt that the
	// new state is the result of, and the job is only changed if it's still on
	// that attempt. Set them with ForAttemptOf. Nil skips the comparison.
	ExpectedAttempt     *int
	ExpectedAttemptedAt *time.Time

	FinalizedAt     *time.Time
	MetadataDoMerge bool
	MetadataUpdates []byte
	Reason          JobSetStateReason
	ScheduledAt     *time.Time
	Schema          string // added by completer
	State           rivertype.JobState
}

// ForAttemptOf makes the params apply only while the job is still on the
// attempt given by the job row, which should be as it was when the attempt was
// claimed. It protects a job that's been claimed again from the result of an
// earlier attempt that kept running, for example because it ignored its
// timeout and was rescued.
//
// Both the attempt number and the time it was claimed are compared. A snoozed or
// interrupted attempt is given back, so two attempts can share a number, and
// clocks may be stubbed so that two attempts share a time. A property that isn't
// set on the job row, which may have been built by hand, isn't compared.
//
// An attempt can't be told apart from an earlier one if both match, which takes
// a later attempt that was claimed at the same time, as precisely as the database
// stores it, and was then given back.
func (p *JobSetStateIfRunningParams) ForAttemptOf(job *rivertype.JobRow) *JobSetStateIfRunningParams {
	p.ExpectedAttempt, p.ExpectedAttemptedAt = expectedAttemptOf(job)
	return p
}

// IsForSameAttemptAs returns true if the params expect the same attempt as the
// other params, or if neither expects one.
func (p *JobSetStateIfRunningParams) IsForSameAttemptAs(other *JobSetStateIfRunningParams) bool {
	if (p.ExpectedAttempt == nil) != (other.ExpectedAttempt == nil) ||
		p.ExpectedAttempt != nil && *p.ExpectedAttempt != *other.ExpectedAttempt {
		return false
	}
	return (p.ExpectedAttemptedAt == nil) == (other.ExpectedAttemptedAt == nil) &&
		(p.ExpectedAttemptedAt == nil || p.ExpectedAttemptedAt.Equal(*other.ExpectedAttemptedAt))
}

// IsSuperseded returns true if a job row returned from JobSetStateIfRunningMany
// shows that the job is no longer on the attempt that the params are for, so the
// params weren't applied and the row's state isn't their result.
func (p *JobSetStateIfRunningParams) IsSuperseded(job *rivertype.JobRow) bool {
	if p.ExpectedAttemptedAt != nil && (job.AttemptedAt == nil || !isStoredTime(*job.AttemptedAt, *p.ExpectedAttemptedAt)) {
		return true
	}

	// The attempt may also be the one that these params set.
	return p.ExpectedAttempt != nil && job.Attempt != *p.ExpectedAttempt &&
		(p.Attempt == nil || job.Attempt != *p.Attempt)
}

// isStoredTime returns true if a time read from a database is what the database
// stores for the original time. That's the same time if the original came from
// the database too, as it does for every claimed job.
//
// A more precise time than databases store must have been set by hand, like in a
// test. Postgres stores microseconds, which some drivers truncate to and others
// round to, and SQLite milliseconds. Other times aren't rounded because Postgres
// can store two attempts that are less than a millisecond apart.
func isStoredTime(stored, original time.Time) bool {
	if stored.Equal(original) {
		return true
	}
	if original.Equal(original.Truncate(time.Microsecond)) {
		return false
	}
	return stored.Equal(original.Truncate(time.Microsecond)) ||
		stored.Equal(original.Round(time.Microsecond)) ||
		stored.Equal(original.Round(time.Millisecond))
}

// JobSetStateReason describes why a running job's state was changed. It lets
// callers distinguish transitions that result in the same state, like a failed
// job being retried and a job interrupted by client shutdown both becoming
// available.
type JobSetStateReason string

const (
	// JobSetStateReasonCancelled indicates that a job was cancelled.
	JobSetStateReasonCancelled JobSetStateReason = "cancelled"
	// JobSetStateReasonCompleted indicates that a job completed successfully.
	JobSetStateReasonCompleted JobSetStateReason = "completed"
	// JobSetStateReasonFailed indicates that a job failed.
	JobSetStateReasonFailed JobSetStateReason = "failed"
	// JobSetStateReasonInterrupted indicates that a job was interrupted by
	// client shutdown and made available to be worked again.
	JobSetStateReasonInterrupted JobSetStateReason = "interrupted"
	// JobSetStateReasonSnoozed indicates that a job was snoozed.
	JobSetStateReasonSnoozed JobSetStateReason = "snoozed"
)

func JobSetStateCancelled(id int64, finalizedAt time.Time, errData []byte, metadataUpdates []byte) *JobSetStateIfRunningParams {
	return &JobSetStateIfRunningParams{
		ID:              id,
		ErrData:         errData,
		MetadataDoMerge: len(metadataUpdates) > 0,
		MetadataUpdates: metadataUpdates,
		FinalizedAt:     &finalizedAt,
		Reason:          JobSetStateReasonCancelled,
		State:           rivertype.JobStateCancelled,
	}
}

func JobSetStateCompleted(id int64, finalizedAt time.Time, metadataUpdates []byte) *JobSetStateIfRunningParams {
	return &JobSetStateIfRunningParams{
		FinalizedAt:     &finalizedAt,
		ID:              id,
		MetadataDoMerge: len(metadataUpdates) > 0,
		MetadataUpdates: metadataUpdates,
		Reason:          JobSetStateReasonCompleted,
		State:           rivertype.JobStateCompleted,
	}
}

func JobSetStateDiscarded(id int64, finalizedAt time.Time, errData []byte, metadataUpdates []byte) *JobSetStateIfRunningParams {
	return &JobSetStateIfRunningParams{
		ID:              id,
		ErrData:         errData,
		MetadataDoMerge: len(metadataUpdates) > 0,
		MetadataUpdates: metadataUpdates,
		FinalizedAt:     &finalizedAt,
		Reason:          JobSetStateReasonFailed,
		State:           rivertype.JobStateDiscarded,
	}
}

// JobSetStateErrorAvailable makes an errored job immediately available.
func JobSetStateErrorAvailable(id int64, scheduledAt time.Time, errData []byte, metadataUpdates []byte) *JobSetStateIfRunningParams {
	return &JobSetStateIfRunningParams{
		ID:              id,
		ErrData:         errData,
		MetadataDoMerge: len(metadataUpdates) > 0,
		MetadataUpdates: metadataUpdates,
		Reason:          JobSetStateReasonFailed,
		ScheduledAt:     &scheduledAt,
		State:           rivertype.JobStateAvailable,
	}
}

func JobSetStateErrorRetryable(id int64, scheduledAt time.Time, errData []byte, metadataUpdates []byte) *JobSetStateIfRunningParams {
	return &JobSetStateIfRunningParams{
		ID:              id,
		ErrData:         errData,
		MetadataDoMerge: len(metadataUpdates) > 0,
		MetadataUpdates: metadataUpdates,
		Reason:          JobSetStateReasonFailed,
		ScheduledAt:     &scheduledAt,
		State:           rivertype.JobStateRetryable,
	}
}

// JobSetStateInterrupted makes a job that was interrupted by client shutdown
// immediately available without recording an error.
func JobSetStateInterrupted(id int64, scheduledAt time.Time, attempt int, metadataUpdates []byte) *JobSetStateIfRunningParams {
	return &JobSetStateIfRunningParams{
		Attempt:         &attempt,
		ID:              id,
		MetadataDoMerge: len(metadataUpdates) > 0,
		MetadataUpdates: metadataUpdates,
		Reason:          JobSetStateReasonInterrupted,
		ScheduledAt:     &scheduledAt,
		State:           rivertype.JobStateAvailable,
	}
}

func JobSetStateSnoozed(id int64, scheduledAt time.Time, attempt int, metadataUpdates []byte) *JobSetStateIfRunningParams {
	return &JobSetStateIfRunningParams{
		Attempt:         &attempt,
		ID:              id,
		MetadataDoMerge: len(metadataUpdates) > 0,
		MetadataUpdates: metadataUpdates,
		Reason:          JobSetStateReasonSnoozed,
		ScheduledAt:     &scheduledAt,
		State:           rivertype.JobStateScheduled,
	}
}

func JobSetStateSnoozedAvailable(id int64, scheduledAt time.Time, attempt int, metadataUpdates []byte) *JobSetStateIfRunningParams {
	return &JobSetStateIfRunningParams{
		Attempt:         &attempt,
		ID:              id,
		MetadataDoMerge: len(metadataUpdates) > 0,
		MetadataUpdates: metadataUpdates,
		Reason:          JobSetStateReasonSnoozed,
		ScheduledAt:     &scheduledAt,
		State:           rivertype.JobStateAvailable,
	}
}

// JobSetStateIfRunningManyParams are parameters to update the state of
// currently running jobs. Use one of the constructors below to ensure a correct
// combination of parameters.
type JobSetStateIfRunningManyParams struct {
	ID      []int64
	Attempt []*int
	ErrData [][]byte

	// ExpectedAttempt and ExpectedAttemptedAt are the attempt that each job
	// must still be on to be changed. See JobSetStateIfRunningParams. A nil
	// element skips the comparison for one job, and a nil slice for all of
	// them.
	ExpectedAttempt     []*int
	ExpectedAttemptedAt []*time.Time

	FinalizedAt     []*time.Time
	MetadataDoMerge []bool
	MetadataUpdates [][]byte
	Now             *time.Time
	ScheduledAt     []*time.Time
	Schema          string
	State           []rivertype.JobState
}

// JobUpdateParams are parameters to update a job's metadata.
type JobUpdateParams struct {
	ID int64

	// ExpectedAttempt and ExpectedAttemptedAt identify the attempt that the
	// job must still be on to be updated, regardless of its state. Set them with
	// ForAttemptOf. Nil skips the comparison.
	ExpectedAttempt     *int
	ExpectedAttemptedAt *time.Time

	MetadataDoMerge bool
	Metadata        []byte
	Schema          string
}

// ForAttemptOf makes the params apply only while the job is still on the
// attempt given by the job row, which should be as it was when the attempt was
// claimed. Otherwise, the job isn't updated and JobUpdate returns
// rivertype.ErrNotFound. See JobSetStateIfRunningParams.ForAttemptOf for what's
// compared.
func (p *JobUpdateParams) ForAttemptOf(job *rivertype.JobRow) *JobUpdateParams {
	p.ExpectedAttempt, p.ExpectedAttemptedAt = expectedAttemptOf(job)
	return p
}

// expectedAttemptOf returns the properties that identify the attempt a job row
// is on, leaving out those that aren't set.
func expectedAttemptOf(job *rivertype.JobRow) (*int, *time.Time) {
	var (
		attempt     *int
		attemptedAt *time.Time
	)
	if job.Attempt > 0 {
		attempt = new(job.Attempt)
	}
	if job.AttemptedAt != nil {
		attemptedAt = new(*job.AttemptedAt)
	}
	return attempt, attemptedAt
}

type JobUpdateFullParams struct {
	ID                  int64
	AttemptDoUpdate     bool
	Attempt             int
	AttemptedAtDoUpdate bool
	AttemptedAt         *time.Time
	AttemptedByDoUpdate bool
	AttemptedBy         []string
	ErrorsDoUpdate      bool
	Errors              [][]byte
	FinalizedAtDoUpdate bool
	FinalizedAt         *time.Time
	MaxAttemptsDoUpdate bool
	MaxAttempts         int
	MetadataDoUpdate    bool
	Metadata            []byte
	Schema              string
	StateDoUpdate       bool
	State               rivertype.JobState
	// Deprecated and will be removed when advisory lock unique path is removed.
	UniqueKeyDoUpdate bool
	// Deprecated and will be removed when advisory lock unique path is removed.
	UniqueKey []byte
}

// Leader represents a River leader.
//
// API is not stable. DO NOT USE.
type Leader struct {
	ElectedAt time.Time
	ExpiresAt time.Time
	LeaderID  string
}

type LeaderDeleteExpiredParams struct {
	Now    *time.Time
	Schema string
}

type LeaderGetElectedLeaderParams struct {
	Schema string
}

type LeaderInsertParams struct {
	ElectedAt *time.Time
	ExpiresAt *time.Time
	LeaderID  string
	Now       *time.Time
	Schema    string
	TTL       time.Duration
}

type LeaderElectParams struct {
	LeaderID string
	Now      *time.Time
	Schema   string
	TTL      time.Duration
}

type LeaderReelectParams struct {
	ElectedAt time.Time
	LeaderID  string
	Now       *time.Time
	Schema    string
	TTL       time.Duration
}

type LeaderResignParams struct {
	ElectedAt       time.Time
	LeaderID        string
	LeadershipTopic string
	Schema          string
}

// Migration represents a River migration.
//
// API is not stable. DO NOT USE.
type Migration struct {
	// CreatedAt is when the migration was initially created.
	//
	// API is not stable. DO NOT USE.
	CreatedAt time.Time

	// Line is the migration line that the migration belongs to.
	//
	// API is not stable. DO NOT USE.
	Line string

	// Version is the version of the migration.
	//
	// API is not stable. DO NOT USE.
	Version int
}

type MigrationDeleteAssumingMainManyParams struct {
	Schema   string
	Versions []int
}

type MigrationDeleteByLineAndVersionManyParams struct {
	Line     string
	Schema   string
	Versions []int
}

type MigrationGetAllAssumingMainParams struct {
	Schema string
}

type MigrationGetByLineParams struct {
	Line   string
	Schema string
}

type MigrationInsertManyParams struct {
	Line     string
	Schema   string
	Versions []int
}

type MigrationInsertManyAssumingMainParams struct {
	Schema   string
	Versions []int
}

// NotifyManyParams are parameters to issue many pubsub notifications all at
// once for a single topic.
type NotifyManyParams struct {
	Payload []string
	Topic   string
	Schema  string
}

type NotificationDeleteBeforeParams struct {
	CreatedAtHorizon time.Time
	Max              int
	Schema           string
}

type ProducerKeepAliveParams struct {
	ID                    int64
	QueueName             string
	Schema                string
	StaleUpdatedAtHorizon time.Time
}

type QueueCreateOrSetUpdatedAtParams struct {
	Metadata  []byte
	Name      string
	Now       *time.Time
	PausedAt  *time.Time
	Schema    string
	UpdatedAt *time.Time
}

type QueueDeleteExpiredParams struct {
	Max             int
	Now             *time.Time
	RetentionPeriod time.Duration
	Schema          string
}

type QueueGetParams struct {
	Name   string
	Schema string
}

type QueueListParams struct {
	Max    int
	Schema string
}

type QueueNameListParams struct {
	After   string
	Exclude []string
	Match   string
	Max     int
	Schema  string
}

type QueuePauseParams struct {
	Name   string
	Now    *time.Time
	Schema string
}

type QueueResumeParams struct {
	Name   string
	Now    *time.Time
	Schema string
}

type QueueUpdateParams struct {
	Metadata         []byte
	MetadataDoUpdate bool
	Name             string
	Schema           string
}

type Row interface {
	Scan(dest ...any) error
}

type IndexReindexParams struct {
	Index  string
	Schema string
}

type IndexReindexArtifactsParams struct {
	Index  string
	Schema string
}

type Schema struct {
	Name string
}

type SchemaCreateParams struct {
	Schema string
}

type SchemaDropParams struct {
	Schema string
}

type SchemaGetExpiredParams struct {
	BeforeName string
	Prefix     string
}

type TableExistsParams struct {
	Schema string
	Table  string
}

type TableRepackParams struct {
	// Schema where the table is located. Empty string omits schema, causing
	// Postgres to default to `search_path`.
	Schema string

	// Table is the name of the table to repack.
	Table string

	// UseVacuumFull forces the use of VACUUM FULL instead of REPACK
	// (CONCURRENTLY). VACUUM FULL takes an exclusive lock and should only be
	// used when REPACK is unavailable (Postgres < 19).
	UseVacuumFull bool
}

type TableTruncateParams struct {
	Schema string
	Table  []string
}

// MigrationLineMainTruncateTables is a shared helper that produces tables to
// truncate for the main migration line. It's reused across all drivers.
//
// API is not stable. DO NOT USE.
func MigrationLineMainTruncateTables(version int) []string {
	// 0 value must be handled and should always point to latest migration version
	switch version {
	case 1:
		return nil // don't truncate `river_migrate`
	case 2, 3:
		return []string{"river_job", "river_leader"}
	case 4:
		return []string{"river_job", "river_leader", "river_queue"}
	case 5, 6:
		return []string{"river_job", "river_leader", "river_queue", "river_client", "river_client_queue"}
	case 0, 7, 8:
		return []string{"river_job", "river_leader", "river_queue", "river_notification"}
	}

	panic(fmt.Sprintf("unrecognized migration version: %d", version))
}
