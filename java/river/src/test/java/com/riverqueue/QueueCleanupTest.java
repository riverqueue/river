package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

class QueueCleanupTest {
  @TempDir Path directory;
  @RegisterExtension final TestDatabase databases = new TestDatabase();

  @Test
  @SuppressWarnings("try") // The workers only run maintenance in the background.
  void deletesOnlyQueuesPastRetentionByDatabaseClock() throws Exception {
    var database = databases.open(directory.resolve("river.db"));
    // The leader's clock runs fast enough to consider the recent queue expired.
    if (database.dialect() == Database.Dialect.POSTGRES)
      database = TestDatabase.shiftClock(database, Duration.ofHours(-2));
    var client = new Client(database);
    insertQueue(client, "expired", 25);
    insertQueue(client, "recent", 23);
    try (var workers =
        client.toBuilder()
            .queue("other", 1)
            .worker(JobType.of("unused", String.class), context -> {})
            .pollOnly(true)
            .build()
            .start()) {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (names(client).contains("expired")) {
        assertTrue(System.nanoTime() < deadline, "Expired queue was not deleted in time");
        Thread.sleep(Duration.ofMillis(10));
      }
    }
    assertTrue(names(client).contains("recent"));
  }

  private static void insertQueue(Client client, String name, int hoursAgo) {
    String updatedAt =
        client.database().dialect() == Database.Dialect.POSTGRES
            ? "now() - make_interval(hours => ?)"
            : "datetime('now', 'subsec', '-' || ? || ' hours')";
    client.transaction(
        connection -> {
          try (var statement =
              Sql.prepare(
                  connection,
                  "INSERT INTO "
                      + client.database().prefix()
                      + "river_queue (name, updated_at) VALUES (?, "
                      + updatedAt
                      + ")",
                  name,
                  hoursAgo)) {
            return statement.executeUpdate();
          }
        });
  }

  private static List<String> names(Client client) {
    return client.queues().list().stream().map(Queues.Queue::name).toList();
  }
}
