package com.riverqueue;

import static org.junit.jupiter.api.Assertions.*;

import com.riverqueue.Completer.Outcome;
import com.riverqueue.Completer.StoreException;
import com.riverqueue.Database.Failure;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

class CompleterTest {
  private static final Instant TIME = Instant.parse("2026-01-02T03:04:05.678Z");
  private final List<Throwable> errors = new ArrayList<>();
  private final Map<Long, Failure> failures = new HashMap<>();
  private boolean running = true;
  // The IDs of the jobs in each batch, including those that failed.
  private final List<List<Long>> tries = new ArrayList<>();
  private final Completer completer = new Completer(this::storeBatch, () -> running, errors::add);

  private List<Job<JsonNode>> storeBatch(List<Outcome> outcomes) {
    var ids = outcomes.stream().map(outcome -> outcome.original().id()).toList();
    tries.add(ids);
    for (long id : ids)
      if (failures.containsKey(id))
        throw new StoreException(failures.get(id), new IllegalStateException("job " + id));
    return outcomes.stream().map(Outcome::original).toList();
  }

  private static Outcome outcome(long id, ObjectNode metadata) {
    var job = JobSetStateTest.job(id, 1, TIME);
    return new Outcome(
        job, JobSetState.completed(job, TIME, metadata), Client.EventKind.JOB_COMPLETED);
  }

  private static Outcome outcome(long id) {
    return outcome(id, Json.object());
  }

  /** Stores the outcomes of jobs 1 to 4 as one batch. */
  private List<CompletableFuture<Job<JsonNode>>> storeFour() {
    var results =
        LongStream.rangeClosed(1, 4).mapToObj(id -> completer.submit(outcome(id))).toList();
    completer.run(() -> false);
    return results;
  }

  /** Stores the outcome of job 1 like a worker does. */
  private CompletableFuture<Job<JsonNode>> storeOne() {
    var result = CompletableFuture.supplyAsync(() -> completer.store(outcome(1)));
    completer.run(() -> !result.isDone());
    return result;
  }

  private static void assertFailed(Failure expected, CompletableFuture<?> result) {
    var error = assertThrows(Exception.class, result::join).getCause();
    assertEquals(expected, assertInstanceOf(StoreException.class, error).failure());
  }

  @Test
  void waitingOutcomesAreStoredTogether() {
    assertEquals(List.of(1L, 2L, 3L, 4L), storeFour().stream().map(r -> r.join().id()).toList());
    assertEquals(List.of(List.of(1L, 2L, 3L, 4L)), tries);
  }

  @ParameterizedTest
  @EnumSource(names = {"REJECTED", "TIMED_OUT"})
  void anOutcomeThatCannotBeStoredFailsAlone(Failure failure) {
    failures.put(3L, failure);
    var results = storeFour();
    assertFailed(failure, results.get(2));
    for (int i : List.of(0, 1, 3)) assertEquals(i + 1, results.get(i).join().id());
    assertEquals(
        List.of(
            List.of(1L, 2L, 3L, 4L), List.of(1L, 2L), List.of(3L, 4L), List.of(3L), List.of(4L)),
        tries);
  }

  @Test
  void otherFailuresKeepTheBatchTogether() {
    failures.put(3L, Failure.OTHER);
    for (var result : storeFour()) assertFailed(Failure.OTHER, result);
    assertEquals(1, tries.size());
  }

  @Test
  void aRejectedOutcomeIsDropped() {
    failures.put(1L, Failure.REJECTED);
    assertNull(storeOne().join());
    assertEquals(1, tries.size());
    assertEquals(1, errors.size());
    assertEquals(
        "The database rejected the outcome of job 1, which stays running until it's rescued",
        errors.getFirst().getMessage());
  }

  @ParameterizedTest
  @EnumSource(names = {"TIMED_OUT", "OTHER"})
  void aTemporaryFailureIsLeftToTheWorker(Failure failure) {
    failures.put(1L, failure);
    assertFailed(failure, storeOne());
    assertEquals(1, tries.size());
    assertEquals(List.of(), errors);
  }

  @Test
  void stoppingDropsAnOutcomeThatKeepsTimingOut() {
    running = false;
    failures.put(1L, Failure.TIMED_OUT);
    assertNull(storeOne().join());
    assertEquals(3, tries.size());
    assertEquals(1, errors.size());
    assertEquals(
        "Timed out storing the outcome of job 1, which stays running until it's rescued",
        errors.getFirst().getMessage());
  }

  @Test
  void anOutcomeThatCannotBeEncodedIsNeverSent() {
    Object nested = "value";
    for (int i = 0; i < 1000; i++) nested = List.of(nested);
    var metadata = Json.object();
    metadata.set("nested", Json.tree(nested));
    var outcome = outcome(1, metadata);
    assertFailed(Failure.REJECTED, completer.submit(outcome));
    completer.run(() -> false);
    assertEquals(List.of(), tries);
  }
}
