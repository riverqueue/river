package pqinfinity_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivershared/testfactory"
	"github.com/riverqueue/river/rivertype"
)

func TestJobRescueMany(t *testing.T) {
	t.Parallel()

	var (
		ctx          = context.Background()
		exec, schema = testTx(ctx, t)
		now          = time.Now().UTC().Truncate(time.Microsecond)
		attemptedAt  = now.Add(-time.Hour)
		jobOpts      = &testfactory.JobOpts{AttemptedAt: &attemptedAt, Schema: schema, State: new(rivertype.JobStateRunning)}
		discardedJob = testfactory.Job(ctx, t, exec, jobOpts)
		retryableJob = testfactory.Job(ctx, t, exec, jobOpts)
	)

	_, err := exec.JobRescueMany(ctx, &riverdriver.JobRescueManyParams{
		ID:           []int64{discardedJob.ID, retryableJob.ID},
		Error:        [][]byte{[]byte(`{}`), []byte(`{}`)},
		FinalizedAt:  []*time.Time{&now, nil},
		ScheduledAt:  []time.Time{now, now},
		Schema:       schema,
		State:        []string{string(rivertype.JobStateDiscarded), string(rivertype.JobStateRetryable)},
		StuckHorizon: now,
	})
	require.NoError(t, err)

	discardedJob, err = exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: discardedJob.ID, Schema: schema})
	require.NoError(t, err)
	require.Equal(t, rivertype.JobStateDiscarded, discardedJob.State)
	require.NotNil(t, discardedJob.FinalizedAt)
	require.WithinDuration(t, now, *discardedJob.FinalizedAt, 0)

	retryableJob, err = exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: retryableJob.ID, Schema: schema})
	require.NoError(t, err)
	require.Equal(t, rivertype.JobStateRetryable, retryableJob.State)
	require.Nil(t, retryableJob.FinalizedAt)
}
