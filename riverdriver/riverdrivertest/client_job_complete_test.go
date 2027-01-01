package riverdrivertest

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/internal/jobcompleter"
	"github.com/riverqueue/river/internal/jobstats"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivershared/riverpilot"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivershared/testfactory"
	"github.com/riverqueue/river/rivertype"
)

// Exercises that results are stored even if the database rejects another one
// that's stored along with them.
func exerciseBatchCompleterRejectedResult[TTx any](ctx context.Context, t *testing.T, driver riverdriver.Driver[TTx], schema string) {
	t.Helper()

	var (
		exec        = driver.GetExecutor()
		subscribeCh = make(chan []jobcompleter.CompleterJobUpdated, 10)
		completer   = jobcompleter.NewBatchCompleter(riversharedtest.BaseServiceArchetype(t), schema, exec, &riverpilot.StandardPilot{}, subscribeCh)

		rejectedMetadata = []byte(`{"output": "\u0000"}`)
	)
	if driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
		const depth = 2_000 // SQLite allows 1,000
		rejectedMetadata = []byte(`{"output": ` + strings.Repeat("[", depth) + strings.Repeat("]", depth) + `}`)

		// Without a code, the completer can't tell a rejected result from other
		// errors, and tries the whole batch again.
		err := exec.Exec(ctx, "SELECT jsonb(?)", string(rejectedMetadata))
		require.Error(t, err)
		if _, ok := errors.AsType[interface {
			error
			Code() int
		}](err); !ok {
			t.Skipf("driver's errors have no SQLite error code: %s", err)
		}
	}

	// Added before the completer starts so that they're in the same batch.
	jobs := make([]*rivertype.JobRow, 7)
	for i := range jobs {
		jobs[i] = testfactory.Job(ctx, t, exec, &testfactory.JobOpts{Schema: schema, State: new(rivertype.JobStateRunning)})

		metadata := []byte(`{"output": "healthy"}`)
		if i == 3 {
			metadata = rejectedMetadata
		}
		require.NoError(t, completer.JobSetStateIfRunning(ctx, &jobstats.JobStatistics{}, riverdriver.JobSetStateCompleted(jobs[i].ID, time.Now(), metadata)))
	}

	require.NoError(t, completer.Start(ctx))
	t.Cleanup(completer.Stop)
	completer.Stop() // stores the batch and closes the channel

	var updates []jobcompleter.CompleterJobUpdated
	for batch := range subscribeCh {
		updates = append(updates, batch...)
	}
	require.Len(t, updates, len(jobs)-1)

	for i, job := range jobs {
		expectedState := rivertype.JobStateCompleted
		if i == 3 {
			expectedState = rivertype.JobStateRunning
		}

		updatedJob, err := exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: job.ID, Schema: schema})
		require.NoError(t, err)
		require.Equal(t, expectedState, updatedJob.State)
	}
}
