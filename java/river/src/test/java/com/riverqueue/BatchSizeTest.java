package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.sql.SQLException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class BatchSizeTest {
  private static final RuntimeException TIMEOUT =
      new RuntimeException(new SQLException("canceling statement due to user request", "57014"));

  @Test
  void staysReducedAfterRepeatedTimeouts() {
    var batch = new BatchSize();
    batch.failed(TIMEOUT, 0);
    batch.failed(new RuntimeException(new SQLException("connection lost", "08006")), 1);
    batch.failed(TIMEOUT, 2);
    assertEquals(BatchSize.DEFAULT, batch.size());
    batch.failed(TIMEOUT, 3);
    assertEquals(BatchSize.REDUCED, batch.size());
    batch.succeeded();
    assertEquals(BatchSize.REDUCED, batch.size());
  }

  @Test
  void ignoresIsolatedTimeouts() {
    var batch = new BatchSize();
    batch.failed(TIMEOUT, 0);
    batch.failed(TIMEOUT, 1);
    batch.succeeded();
    batch.failed(TIMEOUT, 2);
    batch.failed(TIMEOUT, 3);
    assertEquals(BatchSize.DEFAULT, batch.size());
    batch.failed(TIMEOUT, TimeUnit.MINUTES.toNanos(10) + 3);
    assertEquals(BatchSize.DEFAULT, batch.size());
  }

  @Test
  void countsTimeoutsExactlyTenMinutesApart() {
    var batch = new BatchSize();
    batch.failed(TIMEOUT, 0);
    batch.failed(TIMEOUT, TimeUnit.MINUTES.toNanos(5));
    batch.failed(TIMEOUT, TimeUnit.MINUTES.toNanos(10));
    assertEquals(BatchSize.REDUCED, batch.size());
  }
}
