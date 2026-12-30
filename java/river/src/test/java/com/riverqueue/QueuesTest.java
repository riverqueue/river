package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

class QueuesTest {
  @TempDir Path directory;
  @RegisterExtension final TestDatabase databases = new TestDatabase();

  private static void create(Client client) {
    client.transaction(
        connection -> {
          try (var statement =
              Sql.prepareNamed(
                  connection,
                  Sql.query(client.database(), "QueueCreateOrSetUpdatedAt"),
                  Sql.param("metadata", "{}"),
                  Sql.param("name", "default"),
                  Sql.param("now", null),
                  Sql.param("paused_at", null),
                  Sql.param(
                      "updated_at",
                      client.database().timestamp(Instant.parse("2020-01-01T00:00:00Z"))))) {
            return statement.execute();
          }
        });
  }

  @Test
  void controlsUseTheConfiguredClock() {
    var now = Instant.parse("2026-01-02T03:04:05Z");
    var client =
        new Client(databases.open(directory.resolve("river.db")), Clock.fixed(now, ZoneOffset.UTC));
    create(client);
    client.queues().pause("default");
    var paused = client.queues().get("default");
    assertEquals(now, paused.pausedAt());
    assertEquals(now, paused.updatedAt());
  }

  @Test
  void controlsWriteOneTimestampAndIgnoreRepeats() {
    var client =
        new Client(
            databases.open(directory.resolve("river.db")),
            Clock.system(ZoneId.of("America/Chicago")));
    create(client);

    client.queues().pause("default");
    var paused = client.queues().get("default");
    assertNotNull(paused.pausedAt());
    assertEquals(paused.pausedAt(), paused.updatedAt());
    client.queues().pause("default");
    assertEquals(paused, client.queues().get("default"));

    client.queues().resume("*");
    var resumed = client.queues().get("default");
    assertNull(resumed.pausedAt());
    assertFalse(resumed.updatedAt().isBefore(paused.updatedAt()));
    client.queues().resume("*");
    assertEquals(resumed, client.queues().get("default"));
  }

  @Test
  @Tag("postgres")
  void timestampsFollowTheDatabaseClock() throws Exception {
    // The client's clock is an hour ahead of the database's.
    var client =
        new Client(
            TestDatabase.shiftClock(
                databases.open(directory.resolve("river.db")), Duration.ofHours(-1)));
    create(client);
    var expected = Instant.now().minus(Duration.ofHours(1));
    for (var operation :
        List.<Runnable>of(
            () -> client.queues().pause("default"),
            () -> client.queues().resume("default"),
            () -> client.queues().update("default", Map.of("key", "value")),
            () -> client.queues().update("default", null))) {
      create(client); // Resets the time that the queue was updated.
      operation.run();
      var updated = client.queues().get("default").updatedAt();
      assertTrue(Duration.between(expected, updated).abs().compareTo(Duration.ofMinutes(1)) < 0);
    }
  }

  @Test
  void updatingWithoutMetadataKeepsIt() {
    var client = new Client(databases.open(directory.resolve("river.db")));
    create(client);
    var changed = client.queues().update("default", Map.of("key", "value"));
    assertEquals("value", changed.metadata().path("key").asString());
    create(client);
    var kept = client.queues().update("default", null);
    assertEquals(changed.metadata(), kept.metadata());
    assertTrue(kept.updatedAt().isAfter(Instant.parse("2020-01-01T00:00:00Z")));
  }
}
