# Migrating from Jiff 0.2

River now uses Jiff 1 for job timestamps, scheduling, and retry policies.
Import `riverqueue::jiff` to use the same types as River, or update your
direct dependency to `jiff = "1.1.1"`. River's database timestamp formats
are unchanged.

If your application still needs Jiff 0.2, convert at the boundary. Given
a Jiff 0.2 `Timestamp` named `at`, use
`riverqueue::jiff::Timestamp::from_nanosecond(at.as_nanosecond())?`.
This preserves the instant at nanosecond precision. Pass the time zone
separately when evaluating a local schedule.

For [`CronSchedule::next_after`](crate::CronSchedule::next_after), replace
`Zoned` with `ZonedDateTime` and `to_zoned` with `to_zoned_datetime`.
Subtracting timestamps now returns a `SignedDuration` instead of a `Span`.
Conversion to `SystemTime` can fail for instants outside the platform's range.

```rust
use std::time::SystemTime;

use riverqueue::jiff::{SignedDuration, Timestamp};

let start = Timestamp::UNIX_EPOCH;
let end = start + SignedDuration::from_secs(30);
let elapsed: SignedDuration = end - start;
assert_eq!(elapsed.as_secs(), 30);
let system_time = SystemTime::try_from(end)?;
assert_eq!(Timestamp::try_from(system_time)?, end);
# Ok::<(), Box<dyn std::error::Error>>(())
```
