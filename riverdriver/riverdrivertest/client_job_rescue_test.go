package riverdrivertest

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/internal/maintenance"
	"github.com/riverqueue/river/internal/workunit"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivershared/testfactory"
	"github.com/riverqueue/river/rivertype"
)

// Exercises that stuck jobs with values that River doesn't store itself don't
// prevent other stuck jobs from being rescued.
func exerciseJobRescuerInvalidJobs[TTx any](ctx context.Context, t *testing.T, driver riverdriver.Driver[TTx], schema string) {
	t.Helper()

	exec := driver.GetExecutor()

	attemptedAt := time.Now().Add(-2 * time.Hour)
	stuckJob := func(metadata string) *rivertype.JobRow {
		return testfactory.Job(ctx, t, exec, &testfactory.JobOpts{
			AttemptedAt: &attemptedAt,
			Metadata:    []byte(metadata),
			Schema:      schema,
			State:       new(rivertype.JobStateRunning),
		})
	}

	expectedStates := make(map[int64]rivertype.JobState)
	for _, metadata := range []string{
		`[]`,
		`"text"`,
		`null`,
		`{"cancel_attempted_at": "yes"}`,
		`{"cancel_attempted_at": 123}`,
		`{"CANCEL_ATTEMPTED_AT": "2026-01-02T03:04:05Z", "cancel_attempted_at": 123}`, // the first is decoded before the second fails
		`{"river:rescue_count": 1.5}`,
		`{"river:rescue_count": -1}`,
		`{"river:rescue_count": "1"}`,
		`{"river:rescue_count": 12345678901234567890}`,
	} {
		expectedStates[stuckJob(metadata).ID] = rivertype.JobStateDiscarded
	}
	expectedStates[stuckJob(`{"cancel_attempted_at": "2026-01-02T03:04:05Z"}`).ID] = rivertype.JobStateCancelled

	// Only SQLite allows values that aren't valid JSON or timestamps.
	var invalidTimestampJobIDs []int64
	if driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
		job := stuckJob(`{}`)
		sqliteSetJobColumnMalformed(ctx, t, exec, job.ID, "errors")
		expectedStates[job.ID] = rivertype.JobStateDiscarded

		for _, column := range []string{"created_at", "scheduled_at"} {
			job := stuckJob(`{}`)
			sqliteSetJobColumnMalformed(ctx, t, exec, job.ID, column)
			invalidTimestampJobIDs = append(invalidTimestampJobIDs, job.ID)
		}

		// Considered stuck because it sorts before any timestamp.
		job = stuckJob(`{}`)
		require.NoError(t, exec.Exec(ctx, "UPDATE river_job SET attempted_at = '' WHERE id = ?", job.ID))
		invalidTimestampJobIDs = append(invalidTimestampJobIDs, job.ID)
	}

	expectedStates[stuckJob(`{}`).ID] = rivertype.JobStateDiscarded

	rescuer := maintenance.NewRescuer(riversharedtest.BaseServiceArchetype(t), &maintenance.JobRescuerConfig{
		ClientRetryPolicy:   &river.DefaultClientRetryPolicy{},
		Schema:              schema,
		WorkUnitFactoryFunc: func(kind string) workunit.WorkUnitFactory { return nil }, // discards every job
	}, exec)
	rescuer.StaggerStartupDisable(true)
	rescuer.TestSignals.Init(t)
	require.NoError(t, rescuer.Start(ctx))
	t.Cleanup(rescuer.Stop)
	rescuer.TestSignals.UpdatedBatch.WaitOrTimeout()

	for jobID, expectedState := range expectedStates {
		job, err := exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: jobID, Schema: schema})
		require.NoError(t, err)
		require.Equal(t, expectedState, job.State, "metadata: %s", job.Metadata)
	}

	// These can't be read, so they're left alone.
	for _, jobID := range invalidTimestampJobIDs {
		require.Equal(t, string(rivertype.JobStateRunning), sqliteJobColumnText(ctx, t, exec, jobID, "state"))
	}
}
