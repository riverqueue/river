package pqinfinity_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivertype"
)

func TestInsertMissingTimes(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	for _, test := range []struct {
		name   string
		insert func(exec riverdriver.Executor, params *riverdriver.JobInsertFastManyParams) error
	}{
		{name: "JobInsertFastMany", insert: func(exec riverdriver.Executor, params *riverdriver.JobInsertFastManyParams) error {
			_, err := exec.JobInsertFastMany(ctx, params)
			return err
		}},
		{name: "JobInsertFastManyNoReturning", insert: func(exec riverdriver.Executor, params *riverdriver.JobInsertFastManyParams) error {
			_, err := exec.JobInsertFastManyNoReturning(ctx, params)
			return err
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			exec, schema := testTx(ctx, t)

			require.NoError(t, test.insert(exec, &riverdriver.JobInsertFastManyParams{
				Jobs: []*riverdriver.JobInsertFastParams{{
					EncodedArgs: []byte(`{}`),
					Kind:        "missing_times",
					MaxAttempts: 1,
					Priority:    1,
					Queue:       "default",
					State:       rivertype.JobStateAvailable,
				}},
				Schema: schema,
			}))

			// Doesn't change during a transaction.
			var databaseNow time.Time
			require.NoError(t, exec.QueryRow(ctx, "SELECT now()").Scan(&databaseNow))

			jobs, err := exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{Kind: []string{"missing_times"}, Schema: schema})
			require.NoError(t, err)
			require.Len(t, jobs, 1)
			require.WithinDuration(t, databaseNow, jobs[0].CreatedAt, 0)
			require.WithinDuration(t, databaseNow, jobs[0].ScheduledAt, 0)
		})
	}
}
