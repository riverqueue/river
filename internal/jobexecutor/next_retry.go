package jobexecutor

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/riverqueue/river/internal/workunit"
	"github.com/riverqueue/river/rivershared/baseservice"
	"github.com/riverqueue/river/rivertype"
)

// NextRetry returns when a job should be retried according to its worker, or
// according to the client's retry policy if the worker doesn't say. If either one
// panics, or returns a time that can't be stored or that may be stored as zero, it
// logs an error and returns the default policy's time.
//
// workUnit may be nil, like for a job whose kind is unknown or whose args couldn't
// be unmarshaled.
func NextRetry(ctx context.Context, baseService *baseservice.BaseService, workUnit workunit.WorkUnit, clientPolicy, defaultPolicy ClientRetryPolicy, jobRow *rivertype.JobRow) time.Time {
	nextRetry, err := nextRetryOrError(workUnit, clientPolicy, jobRow)
	if err != nil {
		baseService.Logger.ErrorContext(ctx, baseService.Name+": Retry policy failed; using default retry policy instead",
			slog.String("error", err.Error()),
			slog.Int64("job_id", jobRow.ID),
			slog.String("job_kind", jobRow.Kind),
		)
		return defaultPolicy.NextRetry(jobRow)
	}
	return nextRetry
}

//nolint:nonamedreturns
func nextRetryOrError(workUnit workunit.WorkUnit, clientPolicy ClientRetryPolicy, jobRow *rivertype.JobRow) (nextRetry time.Time, err error) {
	defer func() {
		if panicVal := recover(); panicVal != nil {
			err = fmt.Errorf("retry policy panicked: %v", panicVal)
		}
	}()

	if workUnit != nil {
		nextRetry = workUnit.NextRetry()
	}
	if nextRetry.IsZero() {
		nextRetry = clientPolicy.NextRetry(jobRow)
	}

	// Postgres rejects times that are much later, and SQLite compares times as
	// text, which only works for years with four digits. SQLite's are rounded to
	// milliseconds, which can lead to the next year. Go's zero time is in year 1, and
	// stands for a missing time, including for others that are rounded to it.
	if year := nextRetry.UTC().Round(time.Millisecond).Year(); year <= 1 || year > 9999 {
		return time.Time{}, fmt.Errorf("retry policy returned a time out of range: %s", nextRetry)
	}
	return nextRetry, nil
}
