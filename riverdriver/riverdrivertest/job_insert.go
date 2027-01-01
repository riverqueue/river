package riverdrivertest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/sjson"
	"golang.org/x/text/cases"
	"golang.org/x/text/language"

	"github.com/riverqueue/river/internal/rivercommon"
	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivershared/testfactory"
	"github.com/riverqueue/river/rivershared/util/ptrutil"
	"github.com/riverqueue/river/rivershared/util/sliceutil"
	"github.com/riverqueue/river/rivertype"
)

// jsonValueArgs are encoded job args of every JSON type, including values that
// are easily stored as a different one. For example, the bytes of `3333` are also
// valid in SQLite's binary JSONB format, in which they mean 333. Every River
// implementation tests the same list in the same order, so keep it matching the
// others.
func jsonValueArgs() []string {
	return []string{
		`{"id":1}`,
		`{}`,
		`[1,"2"]`,
		`[]`,
		`3333`,
		`1.5`,
		`"hello"`,
		`""`,
		`"5"`,
		`"[1]"`,
		`"null"`,
		`"\u003ca\u003e \u0026 \u2028"`,
		`true`,
		`false`,
		`null`,
		`{"a":[{"b":9007199254740993},null]}`,
		`9007199254740993`,
	}
}

// requireSameJSON requires that actual is the same JSON value as expected.
// Unlike JSONEq, numbers are compared exactly.
func requireSameJSON(t *testing.T, expected string, actual []byte) {
	t.Helper()

	decode := func(encoded []byte) any {
		decoder := json.NewDecoder(bytes.NewReader(encoded))
		decoder.UseNumber()

		var value any
		require.NoError(t, decoder.Decode(&value))
		return value
	}
	require.Equal(t, decode([]byte(expected)), decode(actual))
}

// jsonLargeInteger is a JSON object with integers that a float64 can't hold
// exactly, so they change if a driver decodes and encodes the object again with
// Go's default number handling.
const jsonLargeInteger = `{"large":9007199254740993,"nested":{"list":[-9007199254740993]}}`

// requireStoredJobJSON requires that a job's JSON column holds the same value as
// expected, with numbers compared exactly. It reads the column straight from the
// database in case a driver changes values in the same way when both reading and
// writing.
func requireStoredJobJSON(ctx context.Context, t *testing.T, exec riverdriver.Executor, databaseName string, id int64, column, expected string) {
	t.Helper()

	columnSQL := "to_jsonb(" + column + ")::text"
	if databaseName == riverdriver.DatabaseNameSQLite {
		columnSQL = "json(" + column + ")"
	}

	var stored string
	require.NoError(t, exec.QueryRow(ctx, fmt.Sprintf("SELECT %s FROM river_job WHERE id = %d", columnSQL, id)).Scan(&stored))
	requireSameJSON(t, expected, []byte(stored))
}

// exerciseInsertMissingTimes verifies that jobs inserted without times get the
// database's, which may differ from this host's, and that others keep theirs.
// On Postgres, exec must be in a transaction so that now() doesn't change.
func exerciseInsertMissingTimes(ctx context.Context, t *testing.T, exec riverdriver.Executor, databaseName string, insert func(params *riverdriver.JobInsertFastManyParams) error) {
	t.Helper()

	if databaseName == riverdriver.DatabaseNameSQLite {
		t.Skip("SQLite's clock is this host's and doesn't stand still in a transaction")
	}

	var databaseNow time.Time
	require.NoError(t, exec.QueryRow(ctx, "SELECT now()").Scan(&databaseNow))

	var (
		createdAt   = databaseNow.Add(-2 * time.Hour)
		scheduledAt = databaseNow.Add(-1 * time.Hour)
		kinds       = []string{"a_neither", "b_created_at", "c_scheduled_at", "d_both"}
		jobs        = []*riverdriver.JobInsertFastParams{
			{},
			{CreatedAt: &createdAt},
			{ScheduledAt: &scheduledAt},
			{CreatedAt: &createdAt, ScheduledAt: &scheduledAt},
		}
	)
	for i, job := range jobs {
		job.EncodedArgs = []byte(`{}`)
		job.Kind = kinds[i]
		job.MaxAttempts = rivercommon.MaxAttemptsDefault
		job.Priority = rivercommon.PriorityDefault
		job.Queue = rivercommon.QueueDefault
		job.State = rivertype.JobStateAvailable
	}
	require.NoError(t, insert(&riverdriver.JobInsertFastManyParams{Jobs: jobs}))

	for i, kind := range kinds {
		insertedJobs, err := exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{Kind: []string{kind}})
		require.NoError(t, err)
		require.Len(t, insertedJobs, 1)
		require.WithinDuration(t, ptrutil.ValOrDefault(jobs[i].CreatedAt, databaseNow), insertedJobs[0].CreatedAt, 0)
		require.WithinDuration(t, ptrutil.ValOrDefault(jobs[i].ScheduledAt, databaseNow), insertedJobs[0].ScheduledAt, 0)
	}
}

func exerciseJobInsert[TTx any](ctx context.Context, t *testing.T,
	driverWithSchema func(ctx context.Context, t *testing.T, opts *riverdbtest.TestSchemaOpts) (riverdriver.Driver[TTx], string),
	executorWithTx func(ctx context.Context, t *testing.T) (riverdriver.Executor, riverdriver.Driver[TTx]),
) {
	t.Helper()

	type testBundle struct {
		driver riverdriver.Driver[TTx]
	}

	setup := func(ctx context.Context, t *testing.T) (riverdriver.Executor, *testBundle) {
		t.Helper()

		exec, driver := executorWithTx(ctx, t)

		return exec, &testBundle{
			driver: driver,
		}
	}

	t.Run("JobInsertFastMany", func(t *testing.T) {
		t.Parallel()

		t.Run("AllArgs", func(t *testing.T) {
			t.Parallel()

			exec, bundle := setup(ctx, t)

			var (
				idStart = rand.Int64()
				now     = time.Now().UTC()
			)

			insertParams := make([]*riverdriver.JobInsertFastParams, 10)
			for i := range insertParams {
				insertParams[i] = &riverdriver.JobInsertFastParams{
					ID:           new(idStart + int64(i)),
					CreatedAt:    new(now.Add(time.Duration(i) * 5 * time.Second)),
					EncodedArgs:  []byte(`{"encoded": "args"}`),
					Kind:         "test_kind",
					MaxAttempts:  rivercommon.MaxAttemptsDefault,
					Metadata:     []byte(`{"meta": "data"}`),
					Priority:     rivercommon.PriorityDefault,
					Queue:        rivercommon.QueueDefault,
					ScheduledAt:  new(now.Add(time.Duration(i) * time.Minute)),
					State:        rivertype.JobStateAvailable,
					Tags:         []string{"tag"},
					UniqueKey:    []byte("unique-key-fast-many-" + strconv.Itoa(i)),
					UniqueStates: 0xff,
				}
			}

			resultRows, err := exec.JobInsertFastMany(ctx, &riverdriver.JobInsertFastManyParams{
				Jobs: insertParams,
			})
			require.NoError(t, err)
			require.Len(t, resultRows, len(insertParams))

			uniqueNonces := make(map[string]bool, len(resultRows))
			for i, result := range resultRows {
				require.False(t, result.UniqueSkippedAsDuplicate)
				job := result.Job
				if bundle.driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
					nonce, ok := riverdriver.UniqueInsertMetadataNonce(job.Metadata)
					require.True(t, ok)
					require.Regexp(t, `^[0-9a-f]{16}$`, nonce)
					require.False(t, uniqueNonces[nonce])
					uniqueNonces[nonce] = true
				}

				// SQLite needs to set a special metadata key to be able to
				// check for duplicates. Remove this for purposes of comparing
				// inserted metadata.
				job.Metadata, err = sjson.DeleteBytes(job.Metadata, riverdriver.UniqueInsertMetadataKey)
				require.NoError(t, err)

				require.Equal(t, idStart+int64(i), job.ID)
				require.Equal(t, 0, job.Attempt)
				require.Nil(t, job.AttemptedAt)
				require.Empty(t, job.AttemptedBy)
				require.WithinDuration(t, now.Add(time.Duration(i)*5*time.Second), job.CreatedAt, time.Millisecond)
				require.JSONEq(t, `{"encoded": "args"}`, string(job.EncodedArgs))
				require.Empty(t, job.Errors)
				require.Nil(t, job.FinalizedAt)
				require.Equal(t, "test_kind", job.Kind)
				require.Equal(t, rivercommon.MaxAttemptsDefault, job.MaxAttempts)
				require.JSONEq(t, `{"meta": "data"}`, string(job.Metadata))
				require.Equal(t, rivercommon.PriorityDefault, job.Priority)
				require.Equal(t, rivercommon.QueueDefault, job.Queue)
				require.WithinDuration(t, now.Add(time.Duration(i)*time.Minute), job.ScheduledAt, bundle.driver.TimePrecision())
				require.Equal(t, rivertype.JobStateAvailable, job.State)
				require.Equal(t, []string{"tag"}, job.Tags)
				require.Equal(t, []byte("unique-key-fast-many-"+strconv.Itoa(i)), job.UniqueKey)
				require.Equal(t, rivertype.JobStates(), job.UniqueStates)
			}
		})

		t.Run("ArgsAnyJSONValue", func(t *testing.T) {
			t.Parallel()

			exec, _ := setup(ctx, t)

			jobs := sliceutil.Map(jsonValueArgs(), func(encodedArgs string) *riverdriver.JobInsertFastParams {
				return &riverdriver.JobInsertFastParams{
					EncodedArgs: []byte(encodedArgs),
					Kind:        "test_kind",
					MaxAttempts: rivercommon.MaxAttemptsDefault,
					Priority:    rivercommon.PriorityDefault,
					Queue:       rivercommon.QueueDefault,
					State:       rivertype.JobStateAvailable,
					Tags:        []string{},
				}
			})

			results, err := exec.JobInsertFastMany(ctx, &riverdriver.JobInsertFastManyParams{Jobs: jobs})
			require.NoError(t, err)
			require.Len(t, results, len(jobs))

			for i, encodedArgs := range jsonValueArgs() {
				requireSameJSON(t, encodedArgs, results[i].Job.EncodedArgs)

				job, err := exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: results[i].Job.ID})
				require.NoError(t, err)
				requireSameJSON(t, encodedArgs, job.EncodedArgs)
			}
		})

		t.Run("MetadataLargeInteger", func(t *testing.T) {
			t.Parallel()

			exec, bundle := setup(ctx, t)

			results, err := exec.JobInsertFastMany(ctx, &riverdriver.JobInsertFastManyParams{
				Jobs: []*riverdriver.JobInsertFastParams{
					{
						EncodedArgs: []byte(`{}`),
						Kind:        "test_kind",
						MaxAttempts: rivercommon.MaxAttemptsDefault,
						Metadata:    []byte(jsonLargeInteger),
						Priority:    rivercommon.PriorityDefault,
						Queue:       rivercommon.QueueDefault,
						State:       rivertype.JobStateAvailable,
						Tags:        []string{},
					},
				},
			})
			require.NoError(t, err)
			require.Len(t, results, 1)

			// SQLite and Yugabyte store an extra key to check for duplicates.
			expectedMetadata := jsonLargeInteger
			if nonce, ok := riverdriver.UniqueInsertMetadataNonce(results[0].Job.Metadata); ok {
				metadata, err := riverdriver.UniqueInsertMetadataWithNonce([]byte(jsonLargeInteger), nonce)
				require.NoError(t, err)
				expectedMetadata = string(metadata)
			}
			requireStoredJobJSON(ctx, t, exec, bundle.driver.DatabaseName(), results[0].Job.ID, "metadata", expectedMetadata)
		})

		t.Run("MissingTimesUseDatabaseTime", func(t *testing.T) {
			t.Parallel()

			exec, bundle := setup(ctx, t)
			exerciseInsertMissingTimes(ctx, t, exec, bundle.driver.DatabaseName(), func(params *riverdriver.JobInsertFastManyParams) error {
				_, err := exec.JobInsertFastMany(ctx, params)
				return err
			})
		})

		t.Run("MissingValuesDefaultAsExpected", func(t *testing.T) {
			t.Parallel()

			before := time.Now()
			exec, _ := setup(ctx, t)

			insertParams := make([]*riverdriver.JobInsertFastParams, 10)
			for i := range insertParams {
				insertParams[i] = &riverdriver.JobInsertFastParams{
					EncodedArgs:  []byte(`{"encoded": "args"}`),
					Kind:         "test_kind",
					MaxAttempts:  rivercommon.MaxAttemptsDefault,
					Metadata:     []byte(`{"meta": "data"}`),
					Priority:     rivercommon.PriorityDefault,
					Queue:        rivercommon.QueueDefault,
					ScheduledAt:  nil, // explicit nil
					State:        rivertype.JobStateAvailable,
					Tags:         []string{"tag"},
					UniqueKey:    nil,  // explicit nil
					UniqueStates: 0x00, // explicit 0
				}
			}

			results, err := exec.JobInsertFastMany(ctx, &riverdriver.JobInsertFastManyParams{
				Jobs: insertParams,
			})
			require.NoError(t, err)
			require.Len(t, results, len(insertParams))

			// Especially in SQLite where both the database and the drivers
			// suck, it's really easy to accidentally insert an empty value
			// instead of a real null so double check that we got real nulls.
			var (
				attemptedAtIsNull  bool
				attemptedByIsNull  bool
				uniqueKeyIsNull    bool
				uniqueStatesIsNull bool
			)
			require.NoError(t, exec.QueryRow(ctx, "SELECT attempted_at IS NULL, attempted_by IS NULL, unique_key IS NULL, unique_states IS NULL FROM river_job").Scan(
				&attemptedAtIsNull,
				&attemptedByIsNull,
				&uniqueKeyIsNull,
				&uniqueStatesIsNull,
			))
			require.True(t, attemptedAtIsNull)
			require.True(t, attemptedByIsNull)
			require.True(t, uniqueKeyIsNull)
			require.True(t, uniqueStatesIsNull)

			jobsAfter, err := exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
				Kind: []string{"test_kind"},
			})
			require.NoError(t, err)
			require.Len(t, jobsAfter, len(insertParams))
			for _, job := range jobsAfter {
				require.NotZero(t, job.ID)
				requireDatabaseTime(t, before, job.CreatedAt)
				requireDatabaseTime(t, before, job.ScheduledAt)

				// UniqueKey and UniqueStates are not set in the insert params, so they should
				// be nil and an empty slice respectively.
				require.Nil(t, job.UniqueKey)
				var emptyJobStates []rivertype.JobState
				require.Equal(t, emptyJobStates, job.UniqueStates)
			}
		})

		t.Run("UniqueConflict", func(t *testing.T) {
			t.Parallel()

			exec, _ := setup(ctx, t)

			uniqueKey := "unique-key-fast-conflict"

			results1, err := exec.JobInsertFastMany(ctx, &riverdriver.JobInsertFastManyParams{
				Jobs: []*riverdriver.JobInsertFastParams{
					{
						EncodedArgs:  []byte(`{"encoded": "args"}`),
						Kind:         "test_kind",
						MaxAttempts:  rivercommon.MaxAttemptsDefault,
						Metadata:     []byte(`{"meta": "data"}`),
						Priority:     rivercommon.PriorityDefault,
						Queue:        rivercommon.QueueDefault,
						State:        rivertype.JobStateAvailable,
						Tags:         []string{"tag"},
						UniqueKey:    []byte(uniqueKey),
						UniqueStates: 0xff,
					},
				},
			})
			require.NoError(t, err)
			require.Len(t, results1, 1)
			require.False(t, results1[0].UniqueSkippedAsDuplicate)

			results2, err := exec.JobInsertFastMany(ctx, &riverdriver.JobInsertFastManyParams{
				Jobs: []*riverdriver.JobInsertFastParams{
					{
						EncodedArgs:  []byte(`{"encoded": "args"}`),
						Kind:         "test_kind",
						MaxAttempts:  rivercommon.MaxAttemptsDefault,
						Metadata:     []byte(`{"meta": "data"}`),
						Priority:     rivercommon.PriorityDefault,
						Queue:        rivercommon.QueueDefault,
						State:        rivertype.JobStateAvailable,
						Tags:         []string{"tag"},
						UniqueKey:    []byte(uniqueKey),
						UniqueStates: 0xff,
					},
				},
			})
			require.NoError(t, err)
			require.Len(t, results2, 1)
			require.True(t, results2[0].UniqueSkippedAsDuplicate)

			require.Equal(t, results1[0].Job.ID, results2[0].Job.ID)
		})

		// With UniqueOpts.ExcludeKind, jobs of different kinds share a unique
		// key. A skipped insert must return the incumbent row unmodified rather
		// than rewriting its kind to the kind of the skipped job.
		t.Run("UniqueConflictDifferentKindLeavesIncumbentKind", func(t *testing.T) {
			t.Parallel()

			exec, _ := setup(ctx, t)

			insertParams := func(kind string) *riverdriver.JobInsertFastManyParams {
				return &riverdriver.JobInsertFastManyParams{
					Jobs: []*riverdriver.JobInsertFastParams{
						{
							EncodedArgs:  []byte(`{"encoded": "args"}`),
							Kind:         kind,
							MaxAttempts:  rivercommon.MaxAttemptsDefault,
							Priority:     rivercommon.PriorityDefault,
							Queue:        rivercommon.QueueDefault,
							State:        rivertype.JobStateAvailable,
							Tags:         []string{},
							UniqueKey:    []byte("unique-key-exclude-kind"),
							UniqueStates: 0xff,
						},
					},
				}
			}

			results1, err := exec.JobInsertFastMany(ctx, insertParams("kind_a"))
			require.NoError(t, err)
			require.Len(t, results1, 1)
			require.False(t, results1[0].UniqueSkippedAsDuplicate)

			results2, err := exec.JobInsertFastMany(ctx, insertParams("kind_b"))
			require.NoError(t, err)
			require.Len(t, results2, 1)
			require.True(t, results2[0].UniqueSkippedAsDuplicate)
			require.Equal(t, results1[0].Job.ID, results2[0].Job.ID)
			require.Equal(t, "kind_a", results2[0].Job.Kind)

			job, err := exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: results1[0].Job.ID})
			require.NoError(t, err)
			require.Equal(t, "kind_a", job.Kind)
		})

		t.Run("UniqueConflictWithinBatch", func(t *testing.T) {
			t.Parallel()

			driver, schema := driverWithSchema(ctx, t, nil)
			exec := driver.GetExecutor()
			job := &riverdriver.JobInsertFastParams{
				EncodedArgs:  []byte(`{"encoded": "args"}`),
				Kind:         "test_kind",
				MaxAttempts:  rivercommon.MaxAttemptsDefault,
				Priority:     rivercommon.PriorityDefault,
				Queue:        rivercommon.QueueDefault,
				State:        rivertype.JobStateAvailable,
				Tags:         []string{},
				UniqueKey:    []byte("unique-key-within-batch"),
				UniqueStates: 0xff,
			}

			results, err := exec.JobInsertFastMany(ctx, &riverdriver.JobInsertFastManyParams{
				Jobs:   []*riverdriver.JobInsertFastParams{job, job},
				Schema: schema,
			})
			if driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
				require.ErrorContains(t, err, "unique key appears more than once in batch")
			} else {
				require.ErrorContains(t, err, "ON CONFLICT DO UPDATE command cannot affect row a second time")
			}
			require.Empty(t, results)

			jobs, err := exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
				Kind:   []string{job.Kind},
				Schema: schema,
			})
			require.NoError(t, err)
			require.Empty(t, jobs)
		})

		t.Run("UniqueKeyOutsideEnforcedState", func(t *testing.T) {
			t.Parallel()

			exec, _ := setup(ctx, t)
			jobs := []*riverdriver.JobInsertFastParams{
				{
					EncodedArgs:  []byte(`{"encoded": "args"}`),
					Kind:         "test_kind",
					MaxAttempts:  rivercommon.MaxAttemptsDefault,
					Priority:     rivercommon.PriorityDefault,
					Queue:        rivercommon.QueueDefault,
					State:        rivertype.JobStateAvailable,
					Tags:         []string{},
					UniqueKey:    []byte("unique-key-outside-state"),
					UniqueStates: 0x01,
				},
				{
					EncodedArgs:  []byte(`{"encoded": "args"}`),
					Kind:         "test_kind",
					MaxAttempts:  rivercommon.MaxAttemptsDefault,
					Priority:     rivercommon.PriorityDefault,
					Queue:        rivercommon.QueueDefault,
					State:        rivertype.JobStateScheduled,
					Tags:         []string{},
					UniqueKey:    []byte("unique-key-outside-state"),
					UniqueStates: 0x01,
				},
			}

			results, err := exec.JobInsertFastMany(ctx, &riverdriver.JobInsertFastManyParams{Jobs: jobs})
			require.NoError(t, err)
			require.Len(t, results, 2)
			require.False(t, results[0].UniqueSkippedAsDuplicate)
			require.False(t, results[1].UniqueSkippedAsDuplicate)
			require.NotEqual(t, results[0].Job.ID, results[1].Job.ID)
		})

		t.Run("BinaryNonUTF8UniqueKey", func(t *testing.T) {
			t.Parallel()

			exec, _ := setup(ctx, t)

			uniqueKey := []byte{0x00, 0x01, 0x02}
			results, err := exec.JobInsertFastMany(ctx, &riverdriver.JobInsertFastManyParams{
				Jobs: []*riverdriver.JobInsertFastParams{
					{
						EncodedArgs:  []byte(`{"encoded": "args"}`),
						Kind:         "test_kind",
						MaxAttempts:  rivercommon.MaxAttemptsDefault,
						Metadata:     []byte(`{"meta": "data"}`),
						Priority:     rivercommon.PriorityDefault,
						Queue:        rivercommon.QueueDefault,
						ScheduledAt:  nil, // explicit nil
						State:        rivertype.JobStateAvailable,
						Tags:         []string{"tag"},
						UniqueKey:    uniqueKey,
						UniqueStates: 0xff,
					},
				},
			})
			require.NoError(t, err)
			require.Len(t, results, 1)
			require.Equal(t, uniqueKey, results[0].Job.UniqueKey)

			jobs, err := exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
				Kind: []string{"test_kind"},
			})
			require.NoError(t, err)
			require.Equal(t, uniqueKey, jobs[0].UniqueKey)
		})
	})

	t.Run("JobInsertFastManyNoReturning", func(t *testing.T) {
		t.Parallel()

		t.Run("AllArgs", func(t *testing.T) {
			exec, bundle := setup(ctx, t)

			// This test needs to use a time from before the transaction begins, otherwise
			// the newly-scheduled jobs won't yet show as available because their
			// scheduled_at (which gets a default value from time.Now() in code) will be
			// after the start of the transaction.
			now := time.Now().UTC().Add(-1 * time.Minute)

			insertParams := make([]*riverdriver.JobInsertFastParams, 10)
			for i := range insertParams {
				insertParams[i] = &riverdriver.JobInsertFastParams{
					CreatedAt:    new(now.Add(time.Duration(i) * 5 * time.Second)),
					EncodedArgs:  []byte(`{"encoded": "args"}`),
					Kind:         "test_kind",
					MaxAttempts:  rivercommon.MaxAttemptsDefault,
					Metadata:     []byte(`{"meta": "data"}`),
					Priority:     rivercommon.PriorityDefault,
					Queue:        rivercommon.QueueDefault,
					ScheduledAt:  &now,
					State:        rivertype.JobStateAvailable,
					Tags:         []string{"tag"},
					UniqueKey:    []byte("unique-key-no-returning-" + strconv.Itoa(i)),
					UniqueStates: 0xff,
				}
			}

			count, err := exec.JobInsertFastManyNoReturning(ctx, &riverdriver.JobInsertFastManyParams{
				Jobs:   insertParams,
				Schema: "",
			})
			require.NoError(t, err)
			require.Len(t, insertParams, count)

			jobsAfter, err := exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
				Kind:   []string{"test_kind"},
				Schema: "",
			})
			require.NoError(t, err)
			require.Len(t, jobsAfter, len(insertParams))
			for i, job := range jobsAfter {
				require.Equal(t, 0, job.Attempt)
				require.Nil(t, job.AttemptedAt)
				require.WithinDuration(t, now.Add(time.Duration(i)*5*time.Second), job.CreatedAt, time.Millisecond)
				require.JSONEq(t, `{"encoded": "args"}`, string(job.EncodedArgs))
				require.Empty(t, job.Errors)
				require.Nil(t, job.FinalizedAt)
				require.Equal(t, "test_kind", job.Kind)
				require.Equal(t, rivercommon.MaxAttemptsDefault, job.MaxAttempts)
				require.JSONEq(t, `{"meta": "data"}`, string(job.Metadata))
				require.Equal(t, rivercommon.PriorityDefault, job.Priority)
				require.Equal(t, rivercommon.QueueDefault, job.Queue)
				require.WithinDuration(t, now, job.ScheduledAt, bundle.driver.TimePrecision())
				require.Equal(t, rivertype.JobStateAvailable, job.State)
				require.Equal(t, []string{"tag"}, job.Tags)
				require.Equal(t, []byte("unique-key-no-returning-"+strconv.Itoa(i)), job.UniqueKey)
			}
		})

		t.Run("ArgsAnyJSONValue", func(t *testing.T) {
			t.Parallel()

			exec, _ := setup(ctx, t)

			jobs := sliceutil.Map(jsonValueArgs(), func(encodedArgs string) *riverdriver.JobInsertFastParams {
				return &riverdriver.JobInsertFastParams{
					EncodedArgs: []byte(encodedArgs),
					Kind:        "test_kind",
					MaxAttempts: rivercommon.MaxAttemptsDefault,
					Priority:    rivercommon.PriorityDefault,
					Queue:       rivercommon.QueueDefault,
					State:       rivertype.JobStateAvailable,
					Tags:        []string{},
				}
			})

			count, err := exec.JobInsertFastManyNoReturning(ctx, &riverdriver.JobInsertFastManyParams{Jobs: jobs})
			require.NoError(t, err)
			require.Equal(t, len(jobs), count)

			insertedJobs, err := exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{Kind: []string{"test_kind"}})
			require.NoError(t, err)
			require.Len(t, insertedJobs, len(jobs))
			for i, encodedArgs := range jsonValueArgs() {
				requireSameJSON(t, encodedArgs, insertedJobs[i].EncodedArgs)
			}
		})

		t.Run("MetadataLargeInteger", func(t *testing.T) {
			t.Parallel()

			exec, bundle := setup(ctx, t)

			count, err := exec.JobInsertFastManyNoReturning(ctx, &riverdriver.JobInsertFastManyParams{
				Jobs: []*riverdriver.JobInsertFastParams{
					{
						EncodedArgs: []byte(`{}`),
						Kind:        "test_kind",
						MaxAttempts: rivercommon.MaxAttemptsDefault,
						Metadata:    []byte(jsonLargeInteger),
						Priority:    rivercommon.PriorityDefault,
						Queue:       rivercommon.QueueDefault,
						State:       rivertype.JobStateAvailable,
						Tags:        []string{},
					},
				},
			})
			require.NoError(t, err)
			require.Equal(t, 1, count)

			jobs, err := exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{Kind: []string{"test_kind"}})
			require.NoError(t, err)
			require.Len(t, jobs, 1)
			requireStoredJobJSON(ctx, t, exec, bundle.driver.DatabaseName(), jobs[0].ID, "metadata", jsonLargeInteger)
		})

		t.Run("MissingTimesUseDatabaseTime", func(t *testing.T) {
			t.Parallel()

			exec, bundle := setup(ctx, t)
			exerciseInsertMissingTimes(ctx, t, exec, bundle.driver.DatabaseName(), func(params *riverdriver.JobInsertFastManyParams) error {
				_, err := exec.JobInsertFastManyNoReturning(ctx, params)
				return err
			})
		})

		t.Run("MissingValuesDefaultAsExpected", func(t *testing.T) {
			t.Parallel()

			before := time.Now()
			exec, _ := setup(ctx, t)

			insertParams := make([]*riverdriver.JobInsertFastParams, 10)
			for i := range insertParams {
				insertParams[i] = &riverdriver.JobInsertFastParams{
					EncodedArgs:  []byte(`{"encoded": "args"}`),
					Kind:         "test_kind",
					MaxAttempts:  rivercommon.MaxAttemptsDefault,
					Metadata:     []byte(`{"meta": "data"}`),
					Priority:     rivercommon.PriorityDefault,
					Queue:        rivercommon.QueueDefault,
					ScheduledAt:  nil, // explicit nil
					State:        rivertype.JobStateAvailable,
					Tags:         []string{"tag"},
					UniqueKey:    nil,  // explicit nil
					UniqueStates: 0x00, // explicit 0
				}
			}

			rowsAffected, err := exec.JobInsertFastManyNoReturning(ctx, &riverdriver.JobInsertFastManyParams{
				Jobs: insertParams,
			})
			require.NoError(t, err)
			require.Equal(t, len(insertParams), rowsAffected)

			// Especially in SQLite where both the database and the drivers
			// suck, it's really easy to accidentally insert an empty value
			// instead of a real null so double check that we got real nulls.
			var (
				attemptedAtIsNull  bool
				attemptedByIsNull  bool
				uniqueKeyIsNull    bool
				uniqueStatesIsNull bool
			)
			require.NoError(t, exec.QueryRow(ctx, "SELECT attempted_at IS NULL, attempted_by IS NULL, unique_key IS NULL, unique_states IS NULL FROM river_job").Scan(
				&attemptedAtIsNull,
				&attemptedByIsNull,
				&uniqueKeyIsNull,
				&uniqueStatesIsNull,
			))
			require.True(t, attemptedAtIsNull)
			require.True(t, attemptedByIsNull)
			require.True(t, uniqueKeyIsNull)
			require.True(t, uniqueStatesIsNull)

			jobsAfter, err := exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
				Kind: []string{"test_kind"},
			})
			require.NoError(t, err)
			require.Len(t, jobsAfter, len(insertParams))
			for _, job := range jobsAfter {
				requireDatabaseTime(t, before, job.CreatedAt)
				requireDatabaseTime(t, before, job.ScheduledAt)

				// UniqueKey and UniqueStates are not set in the insert params, so they should
				// be nil and an empty slice respectively.
				require.Nil(t, job.UniqueKey)
				var emptyJobStates []rivertype.JobState
				require.Equal(t, emptyJobStates, job.UniqueStates)
			}
		})

		t.Run("UniqueConflict", func(t *testing.T) {
			t.Parallel()

			exec, bundle := setup(ctx, t)

			uniqueKey := "unique-key-fast-conflict"

			rowsAffected1, err := exec.JobInsertFastManyNoReturning(ctx, &riverdriver.JobInsertFastManyParams{
				Jobs: []*riverdriver.JobInsertFastParams{
					{
						EncodedArgs:  []byte(`{"encoded": "args"}`),
						Kind:         "test_kind",
						MaxAttempts:  rivercommon.MaxAttemptsDefault,
						Metadata:     []byte(`{"meta": "data"}`),
						Priority:     rivercommon.PriorityDefault,
						Queue:        rivercommon.QueueDefault,
						State:        rivertype.JobStateAvailable,
						Tags:         []string{"tag"},
						UniqueKey:    []byte(uniqueKey),
						UniqueStates: 0xff,
					},
				},
			})
			require.NoError(t, err)
			require.Equal(t, 1, rowsAffected1)

			rowsAffected2, err := exec.JobInsertFastManyNoReturning(ctx, &riverdriver.JobInsertFastManyParams{
				Jobs: []*riverdriver.JobInsertFastParams{
					{
						EncodedArgs:  []byte(`{"encoded": "args"}`),
						Kind:         "test_kind",
						MaxAttempts:  rivercommon.MaxAttemptsDefault,
						Metadata:     []byte(`{"meta": "data"}`),
						Priority:     rivercommon.PriorityDefault,
						Queue:        rivercommon.QueueDefault,
						State:        rivertype.JobStateAvailable,
						Tags:         []string{"tag"},
						UniqueKey:    []byte(uniqueKey),
						UniqueStates: 0xff,
					},
				},
			})
			if err != nil {
				// PgxV5 uses copy/from which means that it can't support `ON
				// CONFLICT` and therefore returns an error here. Callers that
				// want to bulk insert unique jobs should use the returning
				// variant instead.
				if reflect.TypeOf(bundle.driver).Elem().PkgPath() == "github.com/riverqueue/river/riverdriver/riverpgxv5" {
					var pgErr *pgconn.PgError
					require.ErrorAs(t, err, &pgErr)
					require.Equal(t, pgerrcode.UniqueViolation, pgErr.Code)
					require.Equal(t, "river_job_unique_idx", pgErr.ConstraintName)
					return
				}
			}
			require.NoError(t, err)
			require.Zero(t, rowsAffected2)

			jobsAfter, err := exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
				Kind: []string{"test_kind"},
			})
			require.NoError(t, err)
			require.Len(t, jobsAfter, 1)
		})

		t.Run("MissingCreatedAtDefaultsToNow", func(t *testing.T) {
			t.Parallel()

			before := time.Now()
			exec, _ := setup(ctx, t)

			insertParams := make([]*riverdriver.JobInsertFastParams, 10)
			for i := range insertParams {
				insertParams[i] = &riverdriver.JobInsertFastParams{
					CreatedAt:   nil, // explicit nil
					EncodedArgs: []byte(`{"encoded": "args"}`),
					Kind:        "test_kind",
					MaxAttempts: rivercommon.MaxAttemptsDefault,
					Metadata:    []byte(`{"meta": "data"}`),
					Priority:    rivercommon.PriorityDefault,
					Queue:       rivercommon.QueueDefault,
					ScheduledAt: new(time.Now().UTC()),
					State:       rivertype.JobStateAvailable,
					Tags:        []string{"tag"},
				}
			}

			count, err := exec.JobInsertFastManyNoReturning(ctx, &riverdriver.JobInsertFastManyParams{
				Jobs:   insertParams,
				Schema: "",
			})
			require.NoError(t, err)
			require.Len(t, insertParams, count)

			jobsAfter, err := exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
				Kind:   []string{"test_kind"},
				Schema: "",
			})
			require.NoError(t, err)
			require.Len(t, jobsAfter, len(insertParams))
			for _, job := range jobsAfter {
				requireDatabaseTime(t, before, job.CreatedAt)
			}
		})

		t.Run("MissingScheduledAtDefaultsToNow", func(t *testing.T) {
			t.Parallel()

			before := time.Now()
			exec, _ := setup(ctx, t)

			insertParams := make([]*riverdriver.JobInsertFastParams, 10)
			for i := range insertParams {
				insertParams[i] = &riverdriver.JobInsertFastParams{
					EncodedArgs: []byte(`{"encoded": "args"}`),
					Kind:        "test_kind",
					MaxAttempts: rivercommon.MaxAttemptsDefault,
					Metadata:    []byte(`{"meta": "data"}`),
					Priority:    rivercommon.PriorityDefault,
					Queue:       rivercommon.QueueDefault,
					ScheduledAt: nil, // explicit nil
					State:       rivertype.JobStateAvailable,
					Tags:        []string{"tag"},
				}
			}

			count, err := exec.JobInsertFastManyNoReturning(ctx, &riverdriver.JobInsertFastManyParams{
				Jobs:   insertParams,
				Schema: "",
			})
			require.NoError(t, err)
			require.Len(t, insertParams, count)

			jobsAfter, err := exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
				Kind:   []string{"test_kind"},
				Schema: "",
			})
			require.NoError(t, err)
			require.Len(t, jobsAfter, len(insertParams))
			for _, job := range jobsAfter {
				requireDatabaseTime(t, before, job.ScheduledAt)
			}
		})

		t.Run("AlternateSchema", func(t *testing.T) {
			t.Parallel()

			var (
				driver, schema = driverWithSchema(ctx, t, nil)
				exec           = driver.GetExecutor()
			)

			// This test needs to use a time from before the transaction begins, otherwise
			// the newly-scheduled jobs won't yet show as available because their
			// scheduled_at (which gets a default value from time.Now() in code) will be
			// after the start of the transaction.
			now := time.Now().UTC().Add(-1 * time.Minute)

			insertParams := make([]*riverdriver.JobInsertFastParams, 10)
			for i := range insertParams {
				insertParams[i] = &riverdriver.JobInsertFastParams{
					CreatedAt:    new(now.Add(time.Duration(i) * 5 * time.Second)),
					EncodedArgs:  []byte(`{"encoded": "args"}`),
					Kind:         "test_kind",
					MaxAttempts:  rivercommon.MaxAttemptsDefault,
					Metadata:     []byte(`{"meta": "data"}`),
					Priority:     rivercommon.PriorityDefault,
					Queue:        rivercommon.QueueDefault,
					ScheduledAt:  &now,
					State:        rivertype.JobStateAvailable,
					Tags:         []string{"tag"},
					UniqueKey:    []byte("unique-key-no-returning-" + strconv.Itoa(i)),
					UniqueStates: 0xff,
				}
			}

			count, err := exec.JobInsertFastManyNoReturning(ctx, &riverdriver.JobInsertFastManyParams{
				Jobs:   insertParams,
				Schema: schema,
			})
			require.NoError(t, err)
			require.Len(t, insertParams, count)

			jobsAfter, err := exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
				Kind:   []string{"test_kind"},
				Schema: schema,
			})
			require.NoError(t, err)
			require.Len(t, jobsAfter, len(insertParams))
		})
	})

	t.Run("JobInsertFull", func(t *testing.T) {
		t.Parallel()

		t.Run("DoesNotReuseAutomaticallyGeneratedID", func(t *testing.T) {
			t.Parallel()

			exec, _ := setup(ctx, t)

			job := testfactory.Job(ctx, t, exec, &testfactory.JobOpts{})

			_, err := exec.JobDelete(ctx, &riverdriver.JobDeleteParams{ID: job.ID})
			require.NoError(t, err)

			jobAfter := testfactory.Job(ctx, t, exec, &testfactory.JobOpts{})
			require.Greater(t, jobAfter.ID, job.ID)
		})

		t.Run("MinimalArgsWithDefaults", func(t *testing.T) {
			t.Parallel()

			before := time.Now()
			exec, _ := setup(ctx, t)

			job, err := exec.JobInsertFull(ctx, &riverdriver.JobInsertFullParams{
				EncodedArgs: []byte(`{"encoded": "args"}`),
				Kind:        "test_kind",
				MaxAttempts: rivercommon.MaxAttemptsDefault,
				Priority:    rivercommon.PriorityDefault,
				Queue:       rivercommon.QueueDefault,
				State:       rivertype.JobStateAvailable,
			})
			require.NoError(t, err)
			require.Equal(t, 0, job.Attempt)
			require.Nil(t, job.AttemptedAt)
			requireDatabaseTime(t, before, job.CreatedAt)
			require.JSONEq(t, `{"encoded": "args"}`, string(job.EncodedArgs))
			require.NotNil(t, job.Errors)
			require.Empty(t, job.Errors)
			require.Nil(t, job.FinalizedAt)
			require.Equal(t, "test_kind", job.Kind)
			require.Equal(t, rivercommon.MaxAttemptsDefault, job.MaxAttempts)
			require.Equal(t, rivercommon.QueueDefault, job.Queue)
			require.Equal(t, rivertype.JobStateAvailable, job.State)

			// Especially in SQLite where both the database and the drivers
			// suck, it's really easy to accidentally insert an empty value
			// instead of a real null so double check that we got real nulls.
			var (
				attemptedAtIsNull  bool
				attemptedByIsNull  bool
				errorsIsNull       bool
				finalizedAtIsNull  bool
				uniqueKeyIsNull    bool
				uniqueStatesIsNull bool
			)
			require.NoError(t, exec.QueryRow(ctx, "SELECT attempted_at IS NULL, attempted_by IS NULL, errors IS NULL, finalized_at IS NULL, unique_key IS NULL, unique_states IS NULL FROM river_job").Scan(&attemptedAtIsNull, &attemptedByIsNull, &errorsIsNull, &finalizedAtIsNull, &uniqueKeyIsNull, &uniqueStatesIsNull))
			require.True(t, attemptedAtIsNull)
			require.True(t, attemptedByIsNull)
			require.True(t, errorsIsNull)
			require.True(t, finalizedAtIsNull)
			require.True(t, uniqueKeyIsNull)
			require.True(t, uniqueStatesIsNull)
		})

		t.Run("AllArgs", func(t *testing.T) {
			t.Parallel()

			exec, bundle := setup(ctx, t)

			now := time.Now().UTC()

			job, err := exec.JobInsertFull(ctx, &riverdriver.JobInsertFullParams{
				Attempt:     3,
				AttemptedAt: &now,
				AttemptedBy: []string{"worker1", "worker2"},
				CreatedAt:   &now,
				EncodedArgs: []byte(`{"encoded": "args"}`),
				Errors:      [][]byte{[]byte(`{"error": "message"}`)},
				FinalizedAt: &now,
				Kind:        "test_kind",
				MaxAttempts: 6,
				Metadata:    []byte(`{"meta": "data"}`),
				Priority:    2,
				Queue:       "queue_name",
				ScheduledAt: &now,
				State:       rivertype.JobStateCompleted,
				Tags:        []string{"tag"},
				UniqueKey:   []byte("unique-key"),
			})
			require.NoError(t, err)
			require.Equal(t, 3, job.Attempt)
			require.WithinDuration(t, now, *job.AttemptedAt, bundle.driver.TimePrecision())
			require.Equal(t, []string{"worker1", "worker2"}, job.AttemptedBy)
			require.WithinDuration(t, now, job.CreatedAt, bundle.driver.TimePrecision())
			require.JSONEq(t, `{"encoded": "args"}`, string(job.EncodedArgs))
			require.Equal(t, "message", job.Errors[0].Error)
			require.WithinDuration(t, now, *job.FinalizedAt, bundle.driver.TimePrecision())
			require.Equal(t, "test_kind", job.Kind)
			require.Equal(t, 6, job.MaxAttempts)
			require.JSONEq(t, `{"meta": "data"}`, string(job.Metadata))
			require.Equal(t, 2, job.Priority)
			require.Equal(t, "queue_name", job.Queue)
			require.WithinDuration(t, now, job.ScheduledAt, bundle.driver.TimePrecision())
			require.Equal(t, rivertype.JobStateCompleted, job.State)
			require.Equal(t, []string{"tag"}, job.Tags)
			require.Equal(t, []byte("unique-key"), job.UniqueKey)
		})

		t.Run("ArgsAnyJSONValue", func(t *testing.T) {
			t.Parallel()

			exec, _ := setup(ctx, t)

			for _, encodedArgs := range jsonValueArgs() {
				job, err := exec.JobInsertFull(ctx, testfactory.Job_Build(t, &testfactory.JobOpts{
					EncodedArgs: []byte(encodedArgs),
				}))
				require.NoError(t, err)
				requireSameJSON(t, encodedArgs, job.EncodedArgs)
			}
		})

		t.Run("JobFinalizedAtConstraint", func(t *testing.T) {
			t.Parallel()

			capitalizeJobState := func(state rivertype.JobState) string {
				return cases.Title(language.English, cases.NoLower).String(string(state))
			}

			for _, state := range []rivertype.JobState{
				rivertype.JobStateCancelled,
				rivertype.JobStateCompleted,
				rivertype.JobStateDiscarded,
			} {
				t.Run(fmt.Sprintf("CannotSetState%sWithoutFinalizedAt", capitalizeJobState(state)), func(t *testing.T) {
					t.Parallel()

					exec, _ := setup(ctx, t)

					// Create a job with the target state but without a finalized_at,
					// expect an error:
					params := testfactory.Job_Build(t, &testfactory.JobOpts{
						State: &state,
					})
					params.FinalizedAt = nil
					_, err := exec.JobInsertFull(ctx, params)
					require.Error(t, err)
					// two separate error messages here for Postgres and SQLite
					require.Regexp(t, `(CHECK constraint failed: finalized_or_finalized_at_null|violates check constraint "finalized_or_finalized_at_null")`, err.Error())
				})

				t.Run(fmt.Sprintf("CanSetState%sWithFinalizedAt", capitalizeJobState(state)), func(t *testing.T) {
					t.Parallel()

					exec, _ := setup(ctx, t)

					// Create a job with the target state but with a finalized_at, expect
					// no error:
					_, err := exec.JobInsertFull(ctx, testfactory.Job_Build(t, &testfactory.JobOpts{
						FinalizedAt: new(time.Now()),
						State:       &state,
					}))
					require.NoError(t, err)
				})
			}

			for _, state := range []rivertype.JobState{
				rivertype.JobStateAvailable,
				rivertype.JobStateRetryable,
				rivertype.JobStateRunning,
				rivertype.JobStateScheduled,
			} {
				t.Run(fmt.Sprintf("CanSetState%sWithoutFinalizedAt", capitalizeJobState(state)), func(t *testing.T) {
					t.Parallel()

					exec, _ := setup(ctx, t)

					// Create a job with the target state but without a finalized_at,
					// expect no error:
					_, err := exec.JobInsertFull(ctx, testfactory.Job_Build(t, &testfactory.JobOpts{
						State: &state,
					}))
					require.NoError(t, err)
				})

				t.Run(fmt.Sprintf("CannotSetState%sWithFinalizedAt", capitalizeJobState(state)), func(t *testing.T) {
					t.Parallel()

					exec, _ := setup(ctx, t)

					// Create a job with the target state but with a finalized_at, expect
					// an error:
					_, err := exec.JobInsertFull(ctx, testfactory.Job_Build(t, &testfactory.JobOpts{
						FinalizedAt: new(time.Now()),
						State:       &state,
					}))
					require.Error(t, err)
					// two separate error messages here for Postgres and SQLite
					require.Regexp(t, `(CHECK constraint failed: finalized_or_finalized_at_null|violates check constraint "finalized_or_finalized_at_null")`, err.Error())
				})
			}
		})

		t.Run("LargeInteger", func(t *testing.T) {
			t.Parallel()

			exec, bundle := setup(ctx, t)

			job, err := exec.JobInsertFull(ctx, testfactory.Job_Build(t, &testfactory.JobOpts{
				Errors:   [][]byte{[]byte(jsonLargeInteger)},
				Metadata: []byte(jsonLargeInteger),
			}))
			require.NoError(t, err)
			requireStoredJobJSON(ctx, t, exec, bundle.driver.DatabaseName(), job.ID, "errors", "["+jsonLargeInteger+"]")
			requireStoredJobJSON(ctx, t, exec, bundle.driver.DatabaseName(), job.ID, "metadata", jsonLargeInteger)
		})
	})

	t.Run("JobInsertFullMany", func(t *testing.T) {
		t.Parallel()

		exec, bundle := setup(ctx, t)

		jobParams1 := testfactory.Job_Build(t, &testfactory.JobOpts{
			State: new(rivertype.JobStateCompleted),
		})
		jobParams2 := testfactory.Job_Build(t, &testfactory.JobOpts{
			State: new(rivertype.JobStateRunning),
		})

		results, err := exec.JobInsertFullMany(ctx, &riverdriver.JobInsertFullManyParams{
			Jobs: []*riverdriver.JobInsertFullParams{jobParams1, jobParams2},
		})
		require.NoError(t, err)

		require.Len(t, results, 2)
		now := time.Now().UTC()

		assertJobEqualsInput := func(t *testing.T, job *rivertype.JobRow, input *riverdriver.JobInsertFullParams) {
			t.Helper()

			require.Equal(t, input.Attempt, job.Attempt)
			if input.AttemptedAt == nil {
				require.Nil(t, job.AttemptedAt)
			} else {
				t.Logf("job: %+v", job)
				t.Logf("input: %+v", input)
				require.WithinDuration(t, *input.AttemptedAt, *job.AttemptedAt, bundle.driver.TimePrecision())
			}
			require.Equal(t, input.AttemptedBy, job.AttemptedBy)
			require.WithinDuration(t, now, job.CreatedAt, 5*time.Second)
			require.Equal(t, input.EncodedArgs, job.EncodedArgs)
			require.Empty(t, job.Errors)
			if input.FinalizedAt == nil || input.FinalizedAt.IsZero() {
				require.Nil(t, job.FinalizedAt)
			} else {
				require.WithinDuration(t, input.FinalizedAt.UTC(), job.FinalizedAt.UTC(), bundle.driver.TimePrecision())
			}
			require.Equal(t, input.Kind, job.Kind)
			require.Equal(t, input.MaxAttempts, job.MaxAttempts)
			require.Equal(t, input.Metadata, job.Metadata)
			require.Equal(t, input.Priority, job.Priority)
			require.Equal(t, input.Queue, job.Queue)
			if input.ScheduledAt == nil {
				require.WithinDuration(t, now, job.ScheduledAt, 5*time.Second)
			} else {
				require.WithinDuration(t, input.ScheduledAt.UTC(), job.ScheduledAt, bundle.driver.TimePrecision())
			}
			require.Equal(t, input.State, job.State)
			require.Equal(t, input.Tags, job.Tags)
			require.Equal(t, input.UniqueKey, job.UniqueKey)
			require.Empty(t, job.UniqueStates)
		}

		assertJobEqualsInput(t, results[0], jobParams1)
		assertJobEqualsInput(t, results[1], jobParams2)
	})

	t.Run("JobInsertFullManyArgsAnyJSONValue", func(t *testing.T) {
		t.Parallel()

		exec, _ := setup(ctx, t)

		jobs, err := exec.JobInsertFullMany(ctx, &riverdriver.JobInsertFullManyParams{
			Jobs: sliceutil.Map(jsonValueArgs(), func(encodedArgs string) *riverdriver.JobInsertFullParams {
				return testfactory.Job_Build(t, &testfactory.JobOpts{EncodedArgs: []byte(encodedArgs)})
			}),
		})
		require.NoError(t, err)
		require.Len(t, jobs, len(jsonValueArgs()))
		for i, encodedArgs := range jsonValueArgs() {
			requireSameJSON(t, encodedArgs, jobs[i].EncodedArgs)
		}
	})

	t.Run("JobInsertFullManyMetadata", func(t *testing.T) {
		t.Parallel()

		t.Run("LargeInteger", func(t *testing.T) {
			t.Parallel()

			exec, bundle := setup(ctx, t)

			jobs, err := exec.JobInsertFullMany(ctx, &riverdriver.JobInsertFullManyParams{
				Jobs: []*riverdriver.JobInsertFullParams{
					testfactory.Job_Build(t, &testfactory.JobOpts{Metadata: []byte(jsonLargeInteger)}),
				},
			})
			require.NoError(t, err)
			require.Len(t, jobs, 1)
			requireStoredJobJSON(ctx, t, exec, bundle.driver.DatabaseName(), jobs[0].ID, "metadata", jsonLargeInteger)
		})

		t.Run("MissingDefaultsToEmptyObject", func(t *testing.T) {
			t.Parallel()

			exec, bundle := setup(ctx, t)

			jobParams := testfactory.Job_Build(t, &testfactory.JobOpts{})
			jobParams.Metadata = nil

			jobs, err := exec.JobInsertFullMany(ctx, &riverdriver.JobInsertFullManyParams{
				Jobs: []*riverdriver.JobInsertFullParams{jobParams},
			})
			require.NoError(t, err)
			require.Len(t, jobs, 1)
			requireStoredJobJSON(ctx, t, exec, bundle.driver.DatabaseName(), jobs[0].ID, "metadata", `{}`)
		})
	})

	t.Run("SQLiteStoresJobJSONAsJSONB", func(t *testing.T) {
		t.Parallel()

		exec, bundle := setup(ctx, t)
		if bundle.driver.DatabaseName() != riverdriver.DatabaseNameSQLite {
			t.Skip("SQLite-specific JSONB storage assertion")
		}

		requireJSONBValues := func(t *testing.T, id int64, expectedByColumn map[string]string) {
			t.Helper()

			for column, expectedJSON := range expectedByColumn {
				var matchesJSONB bool
				require.NoError(t, exec.QueryRow(ctx,
					fmt.Sprintf("SELECT %s = jsonb(?) FROM river_job WHERE id = ?", column),
					expectedJSON,
					id,
				).Scan(&matchesJSONB))
				require.True(t, matchesJSONB, "column %s should be stored as JSONB", column)
			}
		}

		var (
			attemptError1 = `{"at":"2026-01-02T03:04:05Z","attempt":1,"error":"error 1","trace":""}`
			attemptError2 = `{"at":"2026-01-02T03:04:06Z","attempt":2,"error":"error 2","trace":""}`
			attemptError3 = `{"at":"2026-01-02T03:04:07Z","attempt":3,"error":"error 3","trace":""}`
			idStart       = rand.Int64()
		)

		fastManyResults, err := exec.JobInsertFastMany(ctx, &riverdriver.JobInsertFastManyParams{
			Jobs: []*riverdriver.JobInsertFastParams{
				{
					EncodedArgs: []byte(`{"encoded": "fast-many"}`),
					ID:          new(idStart),
					Kind:        "test_kind",
					MaxAttempts: rivercommon.MaxAttemptsDefault,
					Metadata:    []byte(`{"meta": "fast-many"}`),
					Priority:    rivercommon.PriorityDefault,
					Queue:       rivercommon.QueueDefault,
					State:       rivertype.JobStateAvailable,
					Tags:        []string{"fast-many"},
				},
			},
		})
		require.NoError(t, err)
		require.Len(t, fastManyResults, 1)
		requireJSONBValues(t, fastManyResults[0].Job.ID, map[string]string{
			"args": `{"encoded":"fast-many"}`,
			"tags": `["fast-many"]`,
		})

		fastManyNoReturningID := idStart + 1
		rowsAffected, err := exec.JobInsertFastManyNoReturning(ctx, &riverdriver.JobInsertFastManyParams{
			Jobs: []*riverdriver.JobInsertFastParams{
				{
					EncodedArgs: []byte(`{"encoded": "fast-many-no-returning"}`),
					ID:          &fastManyNoReturningID,
					Kind:        "test_kind",
					MaxAttempts: rivercommon.MaxAttemptsDefault,
					Metadata:    []byte(`{"meta": "fast-many-no-returning"}`),
					Priority:    rivercommon.PriorityDefault,
					Queue:       rivercommon.QueueDefault,
					State:       rivertype.JobStateAvailable,
					Tags:        []string{"fast-many-no-returning"},
				},
			},
		})
		require.NoError(t, err)
		require.Equal(t, 1, rowsAffected)
		requireJSONBValues(t, fastManyNoReturningID, map[string]string{
			"args":     `{"encoded":"fast-many-no-returning"}`,
			"metadata": `{"meta":"fast-many-no-returning"}`,
			"tags":     `["fast-many-no-returning"]`,
		})

		fullResult, err := exec.JobInsertFull(ctx, testfactory.Job_Build(t, &testfactory.JobOpts{
			AttemptedBy: []string{"full"},
			EncodedArgs: []byte(`{"encoded": "full"}`),
			Errors:      [][]byte{[]byte(attemptError1)},
			Metadata:    []byte(`{"meta": "full"}`),
			Tags:        []string{"full"},
		}))
		require.NoError(t, err)
		requireJSONBValues(t, fullResult.ID, map[string]string{
			"args":         `{"encoded":"full"}`,
			"attempted_by": `["full"]`,
			"errors":       `[` + attemptError1 + `]`,
			"metadata":     `{"meta":"full"}`,
			"tags":         `["full"]`,
		})

		fullManyResults, err := exec.JobInsertFullMany(ctx, &riverdriver.JobInsertFullManyParams{
			Jobs: []*riverdriver.JobInsertFullParams{
				testfactory.Job_Build(t, &testfactory.JobOpts{
					AttemptedBy: []string{"full-many"},
					EncodedArgs: []byte(`{"encoded": "full-many"}`),
					Errors:      [][]byte{[]byte(attemptError2)},
					Metadata:    []byte(`{"meta": "full-many"}`),
					Tags:        []string{"full-many"},
				}),
			},
		})
		require.NoError(t, err)
		require.Len(t, fullManyResults, 1)
		requireJSONBValues(t, fullManyResults[0].ID, map[string]string{
			"args":         `{"encoded":"full-many"}`,
			"attempted_by": `["full-many"]`,
			"errors":       `[` + attemptError2 + `]`,
			"metadata":     `{"meta":"full-many"}`,
			"tags":         `["full-many"]`,
		})

		updatedJob, err := exec.JobUpdateFull(ctx, &riverdriver.JobUpdateFullParams{
			ID:                  fullManyResults[0].ID,
			AttemptedBy:         []string{"updated"},
			AttemptedByDoUpdate: true,
			Errors:              [][]byte{[]byte(attemptError3)},
			ErrorsDoUpdate:      true,
			Metadata:            []byte(`{"meta": "updated"}`),
			MetadataDoUpdate:    true,
		})
		require.NoError(t, err)
		requireJSONBValues(t, updatedJob.ID, map[string]string{
			"attempted_by": `["updated"]`,
			"errors":       `[` + attemptError3 + `]`,
			"metadata":     `{"meta":"updated"}`,
		})
	})
}
