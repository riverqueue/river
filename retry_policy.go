package river

import (
	"time"

	"github.com/riverqueue/river/internal/retrypolicy"
	"github.com/riverqueue/river/rivertype"
)

// ClientRetryPolicy is an interface that can be implemented to provide a retry
// policy for how River deals with failed jobs at the client level (when a
// worker does not define an override for `NextRetry`). Jobs are scheduled to be
// retried in the future up until they've reached the job's max attempts, at
// which pointed they're set as discarded.
//
// The ClientRetryPolicy does not have access to generics and operates on the
// raw JobRow struct with encoded args.
type ClientRetryPolicy interface {
	// NextRetry calculates when the next retry for a failed job should take place
	// given when it was last attempted and its number of attempts, or any other
	// of the job's properties a user-configured retry policy might want to
	// consider.
	NextRetry(job *rivertype.JobRow) time.Time
}

// DefaultClientRetryPolicy is River's default retry policy.
type DefaultClientRetryPolicy struct {
	timeNowFunc func() time.Time
}

// NextRetry gets the next retry for the given job. The base delay is
// failureCount^4 seconds, where failureCount is one more than the number of
// recorded errors (len(job.Errors)+1), so snoozes do not affect the schedule.
// The actual delay includes up to 10% jitter in either direction. For example,
// after the second failure (failureCount 2, base 16 seconds) the delay is
// approximately 14.4 to 17.6 seconds.
//
// The delay is capped at the maximum Go time.Duration (about 292 years). Once
// the base delay reaches the cap, the scheduled delay stays at the cap.
func (p *DefaultClientRetryPolicy) NextRetry(job *rivertype.JobRow) time.Time {
	return retrypolicy.NextRetryAt(p.timeNowUTC(), job)
}

func (p *DefaultClientRetryPolicy) timeNowUTC() time.Time {
	if p.timeNowFunc != nil {
		return p.timeNowFunc()
	}

	return time.Now().UTC()
}
