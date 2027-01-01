import { describe, expect, it } from "vitest";

import { defineJob } from "./job-definition.js";
import {
  advancePeriodicJobs,
  periodicJob,
  periodicJobKeepAliveIds,
  PeriodicJobs,
  resetPeriodicJobs,
} from "./periodic.js";

const report = defineJob<{ scope: string }>()({ kind: "periodic_report" });
const start = Temporal.Instant.from("2026-08-30T12:00:00Z");

function hourly(id: string) {
  return periodicJob({
    args: { scope: id },
    every: { hours: 1 },
    id,
    job: report,
  });
}

function advance(jobs: PeriodicJobs, now = start) {
  return advancePeriodicJobs(jobs, now, new Map(), (_job, error) => {
    throw error;
  });
}

describe("periodic registration persistence", () => {
  it("keeps only saved registrations eligible before a batch commits", () => {
    const jobs = new PeriodicJobs([hourly("fresh"), hourly("pending")]);
    const saved = new Map([["fresh", start.add({ hours: 2 })]]);
    resetPeriodicJobs(jobs, saved);
    advancePeriodicJobs(jobs, start, saved, (_job, error) => {
      throw error;
    });

    expect(periodicJobKeepAliveIds(jobs)).toEqual(["fresh"]);
  });

  it("doesn't run a schedule again that ended before a leadership change", () => {
    const ended = Temporal.Instant.from("0001-01-01T00:00:00Z");
    const last = start.add({ hours: 1 });
    const jobs = new PeriodicJobs([
      periodicJob({
        args: { scope: "once" },
        id: "once",
        job: report,
        schedule: {
          next: (after) =>
            Temporal.Instant.compare(after, last) < 0 ? last : null,
        },
      }),
    ]);
    advance(jobs);
    const lastBatch = advance(jobs, last);
    expect(lastBatch.occurrences).toHaveLength(1);
    expect(lastBatch.durableUpdates).toEqual([
      { id: "once", nextRunAt: ended },
    ]);

    // The next leader's schedule would go on, but the saved run time counts.
    const successor = new PeriodicJobs([hourly("once")]);
    const saved = new Map([["once", ended]]);
    resetPeriodicJobs(successor, saved);
    advancePeriodicJobs(successor, last, saved, () => undefined);
    expect(advance(successor, last.add({ hours: 5 })).occurrences).toEqual([]);
  });

  it("doesn't save a schedule that throws as ended", () => {
    const jobs = new PeriodicJobs([
      periodicJob({
        args: { scope: "broken" },
        id: "broken",
        job: report,
        schedule: {
          next: () => {
            throw new Error("schedule failed");
          },
        },
      }),
    ]);
    const batch = advancePeriodicJobs(jobs, start, new Map(), () => undefined);
    expect(batch.durableUpdates).toEqual([]);
  });

  it("ignores a commit for a removed registration", () => {
    const jobs = new PeriodicJobs();
    const handle = jobs.add(hourly("hourly"));
    const oldBatch = advance(jobs);
    jobs.remove(handle);
    jobs.add(hourly("hourly"));
    oldBatch.markPersisted();

    expect(periodicJobKeepAliveIds(jobs)).toEqual([]);
    advance(jobs).markPersisted();
    expect(periodicJobKeepAliveIds(jobs)).toEqual(["hourly"]);
  });

  it("ignores a commit from an earlier leadership term", () => {
    const jobs = new PeriodicJobs([hourly("hourly")]);
    const oldBatch = advance(jobs);
    resetPeriodicJobs(jobs);
    oldBatch.markPersisted();

    expect(periodicJobKeepAliveIds(jobs)).toEqual([]);
    const newBatch = advance(jobs);
    newBatch.markPersisted();
    expect(periodicJobKeepAliveIds(jobs)).toEqual(["hourly"]);
  });

  it("refreshes a schedule that never runs once it's saved as ended", () => {
    const jobs = new PeriodicJobs([
      periodicJob({
        args: { scope: "stopped" },
        id: "stopped",
        job: report,
        schedule: { next: () => null },
      }),
    ]);
    const batch = advance(jobs);
    expect(batch.durableUpdates).toEqual([
      { id: "stopped", nextRunAt: Temporal.Instant.from("0001-01-01T00:00Z") },
    ]);
    expect(periodicJobKeepAliveIds(jobs)).toEqual([]);
    batch.markPersisted();

    expect(periodicJobKeepAliveIds(jobs)).toEqual(["stopped"]);
  });

  it("promotes only registrations included in a committed batch", () => {
    const jobs = new PeriodicJobs([hourly("first")]);
    const firstBatch = advance(jobs);
    jobs.add(hourly("second"));
    const secondBatch = advance(jobs);
    firstBatch.markPersisted();

    expect(periodicJobKeepAliveIds(jobs)).toEqual(["first"]);
    secondBatch.markPersisted();
    expect(periodicJobKeepAliveIds(jobs)).toEqual(["first", "second"]);
  });

  it("marks a registration after a later occurrence commits", () => {
    const jobs = new PeriodicJobs([hourly("hourly")]);
    advance(jobs);
    advance(jobs, start.add({ hours: 1 })).markPersisted();

    expect(periodicJobKeepAliveIds(jobs)).toEqual(["hourly"]);
  });

  it("clears eligibility when a new leadership term starts", () => {
    const jobs = new PeriodicJobs([hourly("hourly")]);
    advance(jobs).markPersisted();
    resetPeriodicJobs(jobs);

    expect(periodicJobKeepAliveIds(jobs)).toEqual([]);
    resetPeriodicJobs(jobs, new Map([["hourly", start.add({ hours: 1 })]]));
    expect(periodicJobKeepAliveIds(jobs)).toEqual(["hourly"]);
  });

  it("preserves eligibility after a later failed occurrence", () => {
    const jobs = new PeriodicJobs([hourly("hourly")]);
    advance(jobs).markPersisted();
    advance(jobs, start.add({ hours: 1 }));

    expect(periodicJobKeepAliveIds(jobs)).toEqual(["hourly"]);
  });
});
