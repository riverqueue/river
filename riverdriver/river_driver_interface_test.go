package riverdriver

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/rivertype"
)

func TestJobSetStateCancelled(t *testing.T) {
	t.Parallel()

	t.Run("EmptyMetadata", func(t *testing.T) {
		t.Parallel()
		id := int64(1)
		finalizedAt := time.Now().Truncate(time.Second)
		errData := []byte("error occurred")
		result := JobSetStateCancelled(id, finalizedAt, errData, nil)
		require.Equal(t, id, result.ID)
		require.Equal(t, errData, result.ErrData)
		require.NotNil(t, result.FinalizedAt)
		require.True(t, result.FinalizedAt.Equal(finalizedAt), "expected FinalizedAt to equal %v, got %v", finalizedAt, result.FinalizedAt)
		require.Nil(t, result.MetadataUpdates)
		require.False(t, result.MetadataDoMerge)
		require.Empty(t, result.Schema)
		require.Equal(t, JobSetStateReasonCancelled, result.Reason)
		require.Equal(t, rivertype.JobStateCancelled, result.State)
	})

	t.Run("NonEmptyMetadata", func(t *testing.T) {
		t.Parallel()

		id := int64(1)
		finalizedAt := time.Now().Truncate(time.Second)
		errData := []byte("error occurred")
		metadata := []byte(`{"key": "value"}`)
		result := JobSetStateCancelled(id, finalizedAt, errData, metadata)
		require.Equal(t, id, result.ID)
		require.Equal(t, errData, result.ErrData)
		require.NotNil(t, result.FinalizedAt)
		require.True(t, result.FinalizedAt.Equal(finalizedAt), "expected FinalizedAt to equal %v, got %v", finalizedAt, result.FinalizedAt)
		require.Equal(t, metadata, result.MetadataUpdates)
		require.True(t, result.MetadataDoMerge)
		require.Empty(t, result.Schema)
		require.Equal(t, JobSetStateReasonCancelled, result.Reason)
		require.Equal(t, rivertype.JobStateCancelled, result.State)
	})
}

func TestJobSetStateCompleted(t *testing.T) {
	t.Parallel()

	t.Run("EmptyMetadata", func(t *testing.T) {
		t.Parallel()

		id := int64(2)
		finalizedAt := time.Now().Truncate(time.Second)
		result := JobSetStateCompleted(id, finalizedAt, nil)
		require.Equal(t, id, result.ID)
		require.NotNil(t, result.FinalizedAt)
		require.True(t, result.FinalizedAt.Equal(finalizedAt))
		require.True(t, result.FinalizedAt.Equal(finalizedAt), "expected FinalizedAt to equal %v, got %v", finalizedAt, result.FinalizedAt)
		require.False(t, result.MetadataDoMerge)
		require.Nil(t, result.MetadataUpdates)
		require.Empty(t, result.Schema)
		require.Equal(t, JobSetStateReasonCompleted, result.Reason)
		require.Equal(t, rivertype.JobStateCompleted, result.State)
	})

	t.Run("NonEmptyMetadata", func(t *testing.T) {
		t.Parallel()

		id := int64(2)
		finalizedAt := time.Now().Truncate(time.Second)
		metadata := []byte(`{"key": "value"}`)
		result := JobSetStateCompleted(id, finalizedAt, metadata)
		require.Equal(t, id, result.ID)
		require.NotNil(t, result.FinalizedAt)
		require.True(t, result.FinalizedAt.Equal(finalizedAt))
		require.True(t, result.MetadataDoMerge)
		require.Equal(t, metadata, result.MetadataUpdates)
		require.Empty(t, result.Schema)
		require.Equal(t, JobSetStateReasonCompleted, result.Reason)
		require.Equal(t, rivertype.JobStateCompleted, result.State)
	})
}

func TestJobSetStateDiscarded(t *testing.T) {
	t.Parallel()

	t.Run("EmptyMetadata", func(t *testing.T) {
		t.Parallel()

		id := int64(3)
		finalizedAt := time.Now().Truncate(time.Second)
		errData := []byte("discard error")
		result := JobSetStateDiscarded(id, finalizedAt, errData, nil)
		require.Equal(t, id, result.ID)
		require.Equal(t, errData, result.ErrData)
		require.NotNil(t, result.FinalizedAt)
		require.True(t, result.FinalizedAt.Equal(finalizedAt))
		require.False(t, result.MetadataDoMerge)
		require.Nil(t, result.MetadataUpdates)
		require.Empty(t, result.Schema)
		require.Equal(t, JobSetStateReasonFailed, result.Reason)
		require.Equal(t, rivertype.JobStateDiscarded, result.State)
	})

	t.Run("NonEmptyMetadata", func(t *testing.T) {
		t.Parallel()

		id := int64(3)
		finalizedAt := time.Now().Truncate(time.Second)
		errData := []byte("discard error")
		metadata := []byte(`{"key": "value"}`)
		result := JobSetStateDiscarded(id, finalizedAt, errData, metadata)
		require.Equal(t, id, result.ID)
		require.Equal(t, errData, result.ErrData)
		require.NotNil(t, result.FinalizedAt)
		require.True(t, result.FinalizedAt.Equal(finalizedAt))
		require.Equal(t, metadata, result.MetadataUpdates)
		require.True(t, result.MetadataDoMerge)
		require.Empty(t, result.Schema)
		require.Equal(t, JobSetStateReasonFailed, result.Reason)
		require.Equal(t, rivertype.JobStateDiscarded, result.State)
	})
}

func TestJobSetStateErrorAvailable(t *testing.T) {
	t.Parallel()

	t.Run("EmptyMetadata", func(t *testing.T) {
		t.Parallel()

		id := int64(4)
		scheduledAt := time.Now().Truncate(time.Second)
		errData := []byte("error available")
		result := JobSetStateErrorAvailable(id, scheduledAt, errData, nil)
		require.Equal(t, id, result.ID)
		require.Nil(t, result.Attempt)
		require.Equal(t, errData, result.ErrData)
		require.False(t, result.MetadataDoMerge)
		require.Nil(t, result.MetadataUpdates)
		require.NotNil(t, result.ScheduledAt)
		require.True(t, result.ScheduledAt.Equal(scheduledAt))
		require.Empty(t, result.Schema)
		require.Equal(t, JobSetStateReasonFailed, result.Reason)
		require.Equal(t, rivertype.JobStateAvailable, result.State)
	})

	t.Run("NonEmptyMetadata", func(t *testing.T) {
		t.Parallel()

		id := int64(4)
		scheduledAt := time.Now().Truncate(time.Second)
		errData := []byte("error available")
		metadata := []byte(`{"key": "value"}`)
		result := JobSetStateErrorAvailable(id, scheduledAt, errData, metadata)
		require.Equal(t, id, result.ID)
		require.Nil(t, result.Attempt)
		require.True(t, result.MetadataDoMerge)
		require.Equal(t, metadata, result.MetadataUpdates)
		require.NotNil(t, result.ScheduledAt)
		require.True(t, result.ScheduledAt.Equal(scheduledAt))
		require.Empty(t, result.Schema)
		require.Equal(t, JobSetStateReasonFailed, result.Reason)
		require.Equal(t, errData, result.ErrData)
	})
}

func TestJobSetStateErrorRetryable(t *testing.T) {
	t.Parallel()

	t.Run("EmptyMetadata", func(t *testing.T) {
		t.Parallel()

		id := int64(5)
		scheduledAt := time.Now().Truncate(time.Second)
		errData := []byte("retryable error")
		result := JobSetStateErrorRetryable(id, scheduledAt, errData, nil)
		require.Equal(t, id, result.ID)
		require.False(t, result.MetadataDoMerge)
		require.Nil(t, result.MetadataUpdates)
		require.NotNil(t, result.ScheduledAt)
		require.True(t, result.ScheduledAt.Equal(scheduledAt))
		require.Equal(t, errData, result.ErrData)
		require.Empty(t, result.Schema)
		require.Equal(t, JobSetStateReasonFailed, result.Reason)
		require.Equal(t, rivertype.JobStateRetryable, result.State)
	})

	t.Run("NonEmptyMetadata", func(t *testing.T) {
		t.Parallel()

		id := int64(5)
		scheduledAt := time.Now().Truncate(time.Second)
		errData := []byte("retryable error")
		metadata := []byte(`{"key": "value"}`)
		result := JobSetStateErrorRetryable(id, scheduledAt, errData, metadata)
		require.Equal(t, id, result.ID)
		require.True(t, result.MetadataDoMerge)
		require.Equal(t, metadata, result.MetadataUpdates)
		require.NotNil(t, result.ScheduledAt)
		require.True(t, result.ScheduledAt.Equal(scheduledAt))
		require.Empty(t, result.Schema)
		require.Equal(t, JobSetStateReasonFailed, result.Reason)
		require.Equal(t, errData, result.ErrData)
	})
}

func TestJobSetStateIfRunningParams_ForAttemptOf(t *testing.T) {
	t.Parallel()

	now := time.Now()

	t.Run("SetsAttemptAndTime", func(t *testing.T) {
		t.Parallel()

		params := JobSetStateCompleted(1, now, nil).ForAttemptOf(&rivertype.JobRow{Attempt: 2, AttemptedAt: &now})
		require.Equal(t, new(2), params.ExpectedAttempt)
		require.Equal(t, &now, params.ExpectedAttemptedAt)
	})

	t.Run("UnsetPropertiesNotCompared", func(t *testing.T) {
		t.Parallel()

		params := JobSetStateCompleted(1, now, nil).
			ForAttemptOf(&rivertype.JobRow{Attempt: 2, AttemptedAt: &now}).
			ForAttemptOf(&rivertype.JobRow{})
		require.Nil(t, params.ExpectedAttempt)
		require.Nil(t, params.ExpectedAttemptedAt)
		require.False(t, params.IsSuperseded(&rivertype.JobRow{Attempt: 2, AttemptedAt: &now}))
	})
}

func TestJobSetStateIfRunningParams_IsForSameAttemptAs(t *testing.T) {
	t.Parallel()

	var (
		now     = time.Now()
		later   = now.Add(time.Second)
		forFunc = func(attempt int, attemptedAt *time.Time) *JobSetStateIfRunningParams {
			return JobSetStateCompleted(1, now, nil).ForAttemptOf(&rivertype.JobRow{Attempt: attempt, AttemptedAt: attemptedAt})
		}
	)

	require.True(t, forFunc(1, &now).IsForSameAttemptAs(forFunc(1, new(now.UTC()))))
	require.False(t, forFunc(1, &now).IsForSameAttemptAs(forFunc(1, &later)))
	require.False(t, forFunc(1, &now).IsForSameAttemptAs(forFunc(2, &now)))

	require.True(t, forFunc(0, nil).IsForSameAttemptAs(forFunc(0, nil)))
	require.False(t, forFunc(0, nil).IsForSameAttemptAs(forFunc(1, &now)))
	require.False(t, forFunc(1, &now).IsForSameAttemptAs(forFunc(0, nil)))
	require.False(t, forFunc(1, nil).IsForSameAttemptAs(forFunc(1, &now)))
}

func TestJobSetStateIfRunningParams_IsSuperseded(t *testing.T) {
	t.Parallel()

	var (
		now = time.Date(2025, 1, 2, 3, 4, 5, 123_456_789, time.UTC)
		job = &rivertype.JobRow{Attempt: 2, AttemptedAt: &now}
	)

	completed := JobSetStateCompleted(1, now, nil).ForAttemptOf(job)
	require.False(t, completed.IsSuperseded(job))
	require.True(t, completed.IsSuperseded(&rivertype.JobRow{Attempt: 2, AttemptedAt: new(now.Add(10 * time.Microsecond))}))
	require.True(t, completed.IsSuperseded(&rivertype.JobRow{Attempt: 2}))
	require.True(t, completed.IsSuperseded(&rivertype.JobRow{Attempt: 2, AttemptedAt: new(now.Add(time.Second))}))
	require.True(t, completed.IsSuperseded(&rivertype.JobRow{Attempt: 3, AttemptedAt: &now}))

	// Databases store times less precisely than Go does.
	require.False(t, completed.IsSuperseded(&rivertype.JobRow{Attempt: 2, AttemptedAt: new(now.Truncate(time.Microsecond))}))
	require.False(t, completed.IsSuperseded(&rivertype.JobRow{Attempt: 2, AttemptedAt: new(now.Round(time.Microsecond))}))
	require.False(t, completed.IsSuperseded(&rivertype.JobRow{Attempt: 2, AttemptedAt: new(now.Round(time.Millisecond))}))

	// Times from a database are compared exactly. In Postgres, two attempts can
	// be less than a millisecond apart.
	{
		stored := now.Truncate(time.Microsecond)
		completed := JobSetStateCompleted(1, now, nil).ForAttemptOf(&rivertype.JobRow{Attempt: 2, AttemptedAt: &stored})
		require.False(t, completed.IsSuperseded(&rivertype.JobRow{Attempt: 2, AttemptedAt: &stored}))
		require.True(t, completed.IsSuperseded(&rivertype.JobRow{Attempt: 2, AttemptedAt: new(stored.Add(time.Microsecond))}))
		require.True(t, completed.IsSuperseded(&rivertype.JobRow{Attempt: 2, AttemptedAt: new(stored.Round(time.Millisecond))}))
	}

	// A snooze gives its attempt back, which doesn't mean it was superseded.
	snoozed := JobSetStateSnoozed(1, now, 1, nil).ForAttemptOf(job)
	require.False(t, snoozed.IsSuperseded(&rivertype.JobRow{Attempt: 1, AttemptedAt: &now}))
	require.True(t, snoozed.IsSuperseded(&rivertype.JobRow{Attempt: 1, AttemptedAt: new(now.Add(time.Second))}))
}

func TestJobSetStateInterrupted(t *testing.T) {
	t.Parallel()

	t.Run("EmptyMetadata", func(t *testing.T) {
		t.Parallel()

		id := int64(6)
		scheduledAt := time.Now().Truncate(time.Second)
		attempt := 2
		result := JobSetStateInterrupted(id, scheduledAt, attempt, nil)
		require.Equal(t, id, result.ID)
		require.NotNil(t, result.Attempt)
		require.Equal(t, attempt, *result.Attempt)
		require.Nil(t, result.ErrData)
		require.False(t, result.MetadataDoMerge)
		require.Nil(t, result.MetadataUpdates)
		require.Equal(t, JobSetStateReasonInterrupted, result.Reason)
		require.NotNil(t, result.ScheduledAt)
		require.True(t, result.ScheduledAt.Equal(scheduledAt))
		require.Empty(t, result.Schema)
		require.Equal(t, rivertype.JobStateAvailable, result.State)
	})

	t.Run("NonEmptyMetadata", func(t *testing.T) {
		t.Parallel()

		id := int64(6)
		scheduledAt := time.Now().Truncate(time.Second)
		attempt := 2
		metadata := []byte("interrupted metadata")
		result := JobSetStateInterrupted(id, scheduledAt, attempt, metadata)
		require.Equal(t, id, result.ID)
		require.NotNil(t, result.Attempt)
		require.Equal(t, attempt, *result.Attempt)
		require.Nil(t, result.ErrData)
		require.True(t, result.MetadataDoMerge)
		require.Equal(t, metadata, result.MetadataUpdates)
		require.Equal(t, JobSetStateReasonInterrupted, result.Reason)
		require.NotNil(t, result.ScheduledAt)
		require.True(t, result.ScheduledAt.Equal(scheduledAt))
		require.Empty(t, result.Schema)
		require.Equal(t, rivertype.JobStateAvailable, result.State)
	})
}

func TestJobSetStateSnoozed(t *testing.T) { //nolint:dupl
	t.Parallel()

	t.Run("EmptyMetadata", func(t *testing.T) {
		t.Parallel()

		id := int64(6)
		scheduledAt := time.Now().Truncate(time.Second)
		attempt := 2
		result := JobSetStateSnoozed(id, scheduledAt, attempt, nil)
		require.Equal(t, id, result.ID)
		require.NotNil(t, result.Attempt)
		require.Equal(t, attempt, *result.Attempt)
		require.False(t, result.MetadataDoMerge)
		require.Nil(t, result.MetadataUpdates)
		require.NotNil(t, result.ScheduledAt)
		require.True(t, result.ScheduledAt.Equal(scheduledAt))
		require.Empty(t, result.Schema)
		require.Equal(t, JobSetStateReasonSnoozed, result.Reason)
		require.Equal(t, rivertype.JobStateScheduled, result.State)
	})

	t.Run("NonEmptyMetadata", func(t *testing.T) {
		t.Parallel()
		id := int64(6)
		scheduledAt := time.Now().Truncate(time.Second)
		attempt := 2
		metadata := []byte("snoozed metadata")
		result := JobSetStateSnoozed(id, scheduledAt, attempt, metadata)
		require.Equal(t, id, result.ID)
		require.NotNil(t, result.Attempt)
		require.Equal(t, attempt, *result.Attempt)
		require.True(t, result.MetadataDoMerge)
		require.Equal(t, metadata, result.MetadataUpdates)
		require.NotNil(t, result.ScheduledAt)
		require.True(t, result.ScheduledAt.Equal(scheduledAt))
		require.Empty(t, result.Schema)
		require.Equal(t, JobSetStateReasonSnoozed, result.Reason)
		require.Equal(t, rivertype.JobStateScheduled, result.State)
	})
}

func TestMigrationLineMainTruncateTables(t *testing.T) {
	t.Parallel()

	t.Run("ZeroValueDoesNotPanic", func(t *testing.T) {
		t.Parallel()

		require.NotPanics(t, func() {
			tables := MigrationLineMainTruncateTables(0)
			require.NotEmpty(t, tables)
		})
	})
}

func TestJobSetStateSnoozedAvailable(t *testing.T) { //nolint:dupl
	t.Parallel()

	t.Run("EmptyMetadata", func(t *testing.T) {
		t.Parallel()

		id := int64(7)
		scheduledAt := time.Now().Truncate(time.Second)
		attempt := 3
		result := JobSetStateSnoozedAvailable(id, scheduledAt, attempt, nil)
		require.Equal(t, id, result.ID)
		require.NotNil(t, result.Attempt)
		require.Equal(t, attempt, *result.Attempt)
		require.False(t, result.MetadataDoMerge)
		require.Nil(t, result.MetadataUpdates)
		require.NotNil(t, result.ScheduledAt)
		require.True(t, result.ScheduledAt.Equal(scheduledAt))
		require.Empty(t, result.Schema)
		require.Equal(t, JobSetStateReasonSnoozed, result.Reason)
		require.Equal(t, rivertype.JobStateAvailable, result.State)
	})

	t.Run("NonEmptyMetadata", func(t *testing.T) {
		t.Parallel()

		id := int64(7)
		scheduledAt := time.Now().Truncate(time.Second)
		attempt := 3
		metadata := []byte("snoozed available metadata")
		result := JobSetStateSnoozedAvailable(id, scheduledAt, attempt, metadata)
		require.Equal(t, id, result.ID)
		require.NotNil(t, result.Attempt)
		require.Equal(t, attempt, *result.Attempt)
		require.True(t, result.MetadataDoMerge)
		require.Equal(t, metadata, result.MetadataUpdates)
		require.NotNil(t, result.ScheduledAt)
		require.True(t, result.ScheduledAt.Equal(scheduledAt))
		require.Empty(t, result.Schema)
		require.Equal(t, JobSetStateReasonSnoozed, result.Reason)
		require.Equal(t, rivertype.JobStateAvailable, result.State)
	})
}

func TestJobUpdateParams_ForAttemptOf(t *testing.T) {
	t.Parallel()

	now := time.Now()

	params := (&JobUpdateParams{ID: 1}).ForAttemptOf(&rivertype.JobRow{Attempt: 2, AttemptedAt: &now})
	require.Equal(t, int64(1), params.ID)
	require.Equal(t, new(2), params.ExpectedAttempt)
	require.Equal(t, &now, params.ExpectedAttemptedAt)

	params.ForAttemptOf(&rivertype.JobRow{})
	require.Nil(t, params.ExpectedAttempt)
	require.Nil(t, params.ExpectedAttemptedAt)
}
