package com.riverqueue;

import com.riverqueue.Client.EventKind;
import com.riverqueue.Database.Failure;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import tools.jackson.databind.JsonNode;

/**
 * Stores the outcomes of finished attempts in batches. Workers wait for their own outcome, which
 * must not fail because of another one in its batch.
 */
final class Completer {
  private static final int BATCH_SIZE = 5000;
  private static final int STOPPING_TRIES = 3;

  private final BlockingQueue<Completion> completions = new LinkedBlockingQueue<>();
  private final Consumer<Throwable> errorHandler;
  private final BooleanSupplier running;
  private final Function<List<Outcome>, List<Job<JsonNode>>> storage;

  /**
   * @param storage stores all of the given outcomes or none of them. It returns what {@link #store}
   *     does for each, in order, and only throws a {@link StoreException}.
   * @param running whether the client isn't stopping
   * @param errorHandler receives the error of each outcome that's dropped
   */
  Completer(
      Function<List<Outcome>, List<Job<JsonNode>>> storage,
      BooleanSupplier running,
      Consumer<Throwable> errorHandler) {
    this.errorHandler = errorHandler;
    this.running = running;
    this.storage = storage;
  }

  /** Stores submitted outcomes for as long as there may be more. */
  void run(BooleanSupplier expectsMore) {
    while (expectsMore.getAsBoolean() || !completions.isEmpty()) {
      try {
        var first = completions.poll(20, TimeUnit.MILLISECONDS);
        if (first == null) continue;
        var batch = new ArrayList<Completion>();
        batch.add(first);
        completions.drainTo(batch, BATCH_SIZE - 1);
        storeBatch(batch);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }

  /**
   * Stores an outcome and returns its job, or null if there's nothing to report: the job was
   * deleted, a later attempt reports it, or the outcome was dropped.
   *
   * <p>An outcome that the database rejects is dropped, like in Go, because trying it forever would
   * occupy the worker's slot. Its job is left to the rescuer. One that keeps timing out, such as
   * because its job's row is locked, is dropped only while the client stops.
   *
   * @throws StoreException if the outcome should be tried again later
   */
  Job<JsonNode> store(Outcome outcome) {
    for (int tries = 1; ; tries++)
      try {
        return submit(outcome).join();
      } catch (CompletionException wrapper) {
        var error = (StoreException) wrapper.getCause();
        switch (error.failure()) {
          case REJECTED -> {
            drop(outcome, "The database rejected", error);
            return null;
          }
          case TIMED_OUT -> {
            if (running.getAsBoolean()) throw error;
            if (tries == STOPPING_TRIES) {
              drop(outcome, "Timed out storing", error);
              return null;
            }
          }
          case OTHER -> throw error;
        }
      }
  }

  private void drop(Outcome outcome, String reason, StoreException error) {
    errorHandler.accept(
        new IllegalStateException(
            reason
                + " the outcome of job "
                + outcome.original().id()
                + ", which stays running until it's rescued",
            error));
  }

  /** Queues an outcome for the next batch. The result fails only with a {@link StoreException}. */
  CompletableFuture<Job<JsonNode>> submit(Outcome outcome) {
    try {
      Json.encode(outcome.state().metadataUpdates());
    } catch (RuntimeException error) {
      // Metadata that's nested too deeply would fail the whole batch.
      return CompletableFuture.failedFuture(new StoreException(Failure.REJECTED, error));
    }
    var completion = new Completion(outcome, new CompletableFuture<>());
    completions.add(completion);
    return completion.done();
  }

  private void storeBatch(List<Completion> batch) {
    List<Job<JsonNode>> jobs;
    try {
      jobs = storage.apply(batch.stream().map(Completion::outcome).toList());
    } catch (StoreException error) {
      if (batch.size() > 1 && error.failure() != Failure.OTHER) {
        // One outcome that can't be stored would otherwise fail every batch that it's in, and the
        // other jobs could never finish. Halving finds it without a transaction for each job.
        int middle = batch.size() / 2;
        storeBatch(batch.subList(0, middle));
        storeBatch(batch.subList(middle, batch.size()));
      } else {
        for (var completion : batch) completion.done().completeExceptionally(error);
      }
      return;
    }
    for (int i = 0; i < batch.size(); i++) batch.get(i).done().complete(jobs.get(i));
  }

  /** An outcome that a worker waits for. */
  private record Completion(Outcome outcome, CompletableFuture<Job<JsonNode>> done) {}

  /**
   * What to store for a finished attempt.
   *
   * @param event the event to publish if the outcome is stored as is
   */
  record Outcome(Job<JsonNode> original, JobSetState state, EventKind event) {}

  /** Outcomes couldn't be stored. */
  static final class StoreException extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final Failure failure;

    StoreException(Failure failure, Throwable cause) {
      super(cause);
      this.failure = failure;
    }

    Failure failure() {
      return failure;
    }
  }
}
