/**
 * Encode an instant as a Postgres `timestamptz` parameter the way Go's pgx
 * does: truncated to whole microseconds, Postgres's precision, rather than
 * leaving Postgres to round the sub-microsecond digits of its text input.
 * Truncation is toward the past, like pgx, so every engine stores the same
 * instant for the same value.
 *
 * Postgres doesn't accept ISO 8601's six-digit years (`+010000`), so a year
 * past 9999 is written without the sign and leading zero.
 */
export function postgresTimestamp(value: Temporal.Instant): string {
  return value
    .round({ roundingMode: "floor", smallestUnit: "microsecond" })
    .toString()
    .replace(/^\+0?/, "");
}
