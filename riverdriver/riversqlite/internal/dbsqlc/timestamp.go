package dbsqlc

import (
	"fmt"
	"time"
)

// Timestamp is a job's timestamp. SQLite doesn't enforce column types, so a
// timestamp may have been changed out of band to a value that isn't one.
// SQLite drivers return such a value as is instead of as a time.Time. Scanning it
// succeeds with Err set, so that it doesn't fail a query that reads other jobs.
type Timestamp struct {
	Err  error // set if the value isn't a timestamp, in which case Time is zero
	Time time.Time
}

func (t *Timestamp) Scan(src any) error {
	*t = Timestamp{}

	var ok bool
	if t.Time, ok = src.(time.Time); !ok {
		t.Err = fmt.Errorf("not a timestamp: %v", src)
	}
	return nil
}
