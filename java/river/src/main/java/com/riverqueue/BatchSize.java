package com.riverqueue;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayDeque;

/**
 * Sizes the batches of one maintenance query. Like Go's maintenance services, it starts with large
 * batches and switches to small ones for the rest of the run after repeated timeouts, because a
 * database that is struggling is likely to keep struggling.
 */
final class BatchSize {
  static final int DEFAULT = 10_000;
  static final int REDUCED = 1_000;
  static final Duration QUERY_TIMEOUT = Duration.ofSeconds(30);

  private static final int TIMEOUT_LIMIT = 3;
  private static final long TIMEOUT_WINDOW = Duration.ofMinutes(10).toNanos();

  private boolean reduced;
  private final ArrayDeque<Long> timeouts = new ArrayDeque<>();

  /** Records a failed query, which only counts if it was cancelled for taking too long. */
  synchronized void failed(Throwable error, long now) {
    if (reduced || !timedOut(error)) return;
    timeouts.removeIf(at -> now - at > TIMEOUT_WINDOW);
    timeouts.add(now);
    reduced = timeouts.size() >= TIMEOUT_LIMIT;
  }

  synchronized int size() {
    return reduced ? REDUCED : DEFAULT;
  }

  synchronized void succeeded() {
    timeouts.clear();
  }

  private static boolean timedOut(Throwable error) {
    for (; error != null; error = error.getCause())
      if (error instanceof SQLException sql && "57014".equals(sql.getSQLState())) return true;
    return false;
  }
}
