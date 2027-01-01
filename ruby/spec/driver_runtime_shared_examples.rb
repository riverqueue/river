# frozen_string_literal: true

require "delegate"
require_relative "support/maintenance_helpers"
require_relative "support/transaction_helpers"

class DriverRuntimeArgs
  def initialize(value)
    @value = value
  end

  def kind = "driver_runtime"

  def to_json = JSON.dump(value: @value)
end

RSpec.shared_examples "driver timestamp precision" do
  let(:client) { River::Client.new(driver) }

  describe "timestamp precision" do
    it "exposes timestamp operations through a delegating driver" do
      delegated = SimpleDelegator.new(driver)
      time = Time.utc(2026, 10, 25) + Rational(123_500_001, 1_000_000_000)

      expect(delegated.normalize_time(time)).to eq(driver.normalize_time(time))
      expect(delegated.time_precision).to eq(driver.time_precision)
    end

    [
      ["a timestamp just below the millisecond rounding boundary", 123_499_999, Rational(123_499, 1_000_000), Rational(123, 1_000)],
      ["a timestamp just above the millisecond rounding boundary", 123_500_001, Rational(123_500, 1_000_000), Rational(124, 1_000)],
      ["a timestamp just before a second rollover", 999_999_999, Rational(999_999, 1_000_000), 1]
    ].each do |name, nanoseconds, postgres_fraction, sqlite_fraction|
      it "normalizes #{name} to its persisted UTC value" do
        midnight = Time.utc(2026, 10, 25)
        expected_fraction = (driver.migration_backend == :sqlite) ? sqlite_fraction : postgres_fraction
        time = (midnight + Rational(nanoseconds, 1_000_000_000)).getlocal("+05:30")
        expected = midnight + expected_fraction
        normalized = driver.normalize_time(time)
        driver.queue_upsert("precision", now: time)

        expect(normalized).to eq(expected)
        expect(normalized).to be_utc
        expect(driver.normalize_time(normalized)).to eq(normalized)
        expect(driver.queue_get("precision").created_at).to eq(expected)
        inserted = client.insert(DriverRuntimeArgs.new(1), scheduled_at: time).job
        expect(client.job_get(inserted.id).scheduled_at).to eq(expected)
      end
    end

    it "preserves one timestamp increment when written and read back" do
      expected = (driver.migration_backend == :sqlite) ? Rational(1, 1_000) : Rational(1, 1_000_000)
      expect(driver.time_precision).to be_a(Rational)
      expect(driver.time_precision).to eq(expected)
      time = driver.normalize_time(Time.utc(2026, 10, 25) + Rational(123_500_001, 1_000_000_000))
      driver.queue_upsert("precision", now: time)
      driver.queue_update("precision", metadata: {}, now: time + driver.time_precision)

      queue = driver.queue_get("precision")
      expect(queue.updated_at.to_r - queue.created_at.to_r).to eq(driver.time_precision)
      expect(queue.updated_at).to be > queue.created_at
    end
  end

  [["ahead of", 3_600], ["behind", -3_600]].each do |name, skew|
    context "when this client's clock is #{name} the database's" do
      let(:database_time) { Time.now.utc - skew }

      around do |example|
        original = Time.method(:now)
        Time.define_singleton_method(:now) { |**options| original.call(**options) + skew }
        example.run
      ensure
        Time.define_singleton_method(:now, original) if original
      end

      it "elects leaders by the database's clock" do
        elected_at = driver.leader_acquire("current", now: database_time)
        expect(elected_at).to be_within(0.001).of(database_time)
        expect(driver.leader_acquire("other")).to be_nil
        expect(driver.leader_renew("current", elected_at: elected_at)).to be true
        expect(driver.leader_acquire("other", now: database_time + 10)).to be_nil

        driver.leader_release("current", elected_at: elected_at)
        elected_at = driver.leader_acquire("expired", now: database_time - 60)
        expect(elected_at).to be_within(0.001).of(database_time - 60)
        expect(driver.leader_renew("expired", elected_at: elected_at)).to be false
        expect(driver.leader_acquire("other")).to be_within(60).of(database_time)
      end

      it "inserts, claims, cancels, and retries jobs by the database's clock" do
        single = client.insert(DriverRuntimeArgs.new(1)).job
        bulk = client.insert_many([DriverRuntimeArgs.new(2)]).first.job
        expect([single, bulk].map(&:scheduled_at)).to all(be_within(60).of(database_time))

        later = client.insert(DriverRuntimeArgs.new(3), scheduled_at: database_time + 1_800).job
        driver.job_update(later.id, River::JobUpdateParams.new(state: :available))
        claimed = driver.job_get_available(attempted_by: "worker", max: 10, queue: "default")
        expect(claimed.map(&:id)).to contain_exactly(single.id, bulk.id)
        expect(claimed.map(&:attempted_at)).to all(be_within(60).of(database_time))
        expect(driver.job_claim(id: later.id, attempted_by: "worker")).to be_nil

        expect(client.job_cancel(later.id).finalized_at).to be_within(60).of(database_time)
        expect(client.job_retry(later.id).scheduled_at).to be_within(60).of(database_time)

        next_due = client.insert(DriverRuntimeArgs.new(4)).job
        client.insert(DriverRuntimeArgs.new(5), scheduled_at: database_time + 1_800)
        expect(driver.job_get_next_due_id("default")).to eq(later.id)
        driver.job_cancel(later.id)
        expect(driver.job_get_next_due_id("default")).to eq(next_due.id)

        client.job_cancel(single.id)
        cancelled = driver.job_set_state_if_running(id: single.id, scheduled_at: database_time, state: "retryable")
        expect(cancelled).to have_attributes(finalized_at: be_within(60).of(database_time), state: "cancelled")

        client.job_cancel(bulk.id)
        client_time = Time.now.utc
        exhausted = driver.job_set_state_if_running(id: bulk.id, finalized_at: client_time, state: "discarded")
        expect(exhausted).to have_attributes(finalized_at: driver.normalize_time(client_time), state: "discarded")
      end

      it "records queue changes by the database's clock" do
        near_database_time = be_within(60).of(database_time)

        expect(driver.queue_upsert("clock")).to have_attributes(created_at: near_database_time, updated_at: near_database_time)
        driver.queue_upsert("clock", now: database_time - 600)
        expect(driver.queue_pause("clock").first).to have_attributes(paused_at: near_database_time, updated_at: near_database_time)
        driver.queue_upsert("clock", now: database_time - 600)
        expect(driver.queue_resume("clock").first).to have_attributes(paused_at: nil, updated_at: near_database_time)
        driver.queue_upsert("clock", now: database_time - 600)
        expect(driver.queue_update("clock", metadata: {}).updated_at).to near_database_time
      end
    end
  end
end

RSpec.shared_examples "overflowing metadata counters" do
  let(:client) { River::Client.new(driver) }
  let(:now) { Time.utc(2026, 1, 2, 3, 4, 5) }

  it "rescues a job whose JSON rescue counter overflows a Ruby float" do
    inserted = client.insert(DriverRuntimeArgs.new(1), scheduled_at: now - 120).job
    encoded = driver.send(:runtime_json, '{"river:rescue_count":1e999}')
    driver.send(:runtime_execute, "UPDATE river_job SET metadata = #{encoded} WHERE id = #{inserted.id}")
    driver.job_claim(id: inserted.id, attempted_by: "worker", now: now - 120)

    expect(rescue_stuck(driver, horizon: now - 60, now: now)).to eq(1)
    expect(client.job_get(inserted.id)).to have_attributes(state: "retryable", metadata: include("river:rescue_count" => 1))
  end

  it "snoozes a job whose JSON snooze counter overflows a Ruby float" do
    worker = Object.new
    worker.define_singleton_method(:work) { |_job| raise River.job_snooze(60) }
    client = River::Client.new(driver, config: River::Config.new(workers: River::Workers.new.add("driver_runtime", worker)))
    inserted = client.insert(DriverRuntimeArgs.new(1)).job
    encoded = driver.send(:runtime_json, '{"snoozes":1e999}')
    driver.send(:runtime_execute, "UPDATE river_job SET metadata = #{encoded} WHERE id = #{inserted.id}")

    row, _error, outcome = client.__perform_job(inserted.id)

    expect(outcome).to eq(:snoozed)
    expect(row).to have_attributes(state: "scheduled", metadata: include("snoozes" => 1))
  end
end

RSpec.shared_examples "scheduler unique conflicts" do
  let(:client) { River::Client.new(driver) }
  let(:now) { Time.utc(2026, 1, 2, 3, 4, 5) }

  def insert_scheduler_job(value, **options)
    client.insert(DriverRuntimeArgs.new(value), insert_opts: River::InsertOpts.new(state: River::JOB_STATE_AVAILABLE, **options)).job
  end

  # When several due jobs share a unique key, exactly one is made available
  # unless a job outside the batch holds the key's unique slot. If one of the due
  # jobs holds it, that's the one that's kept. Each job is its state, the unique
  # states it was inserted with, its expected state after scheduling, and the
  # argument its unique key comes from if it isn't the default.
  without_retryable = %w[available pending running scheduled]
  with_retryable = %w[available pending retryable running scheduled]
  # Also includes discarded, so discarding a job without releasing its key would
  # conflict with the job that holds the key's unique slot.
  with_discarded = %w[available discarded pending running scheduled]
  {
    "discarded is a unique state and nothing holds the key" => {
      jobs: [
        ["retryable", with_discarded, "available"],
        ["retryable", with_discarded, "discarded"],
        ["retryable", with_discarded, "discarded"]
      ]
    },
    "discarded is a unique state and the key's holder is last" => {
      jobs: [
        ["retryable", with_discarded, "discarded"],
        ["scheduled", with_discarded, "available"]
      ]
    },
    "discarded is a unique state and the key's holder is running" => {
      jobs: [
        ["retryable", with_discarded, "discarded"],
        ["retryable", with_discarded, "discarded"],
        ["running", with_discarded, "running"]
      ]
    },
    "discarded is a unique state and unique states differ" => {
      jobs: [
        ["retryable", with_discarded, "discarded"],
        ["retryable", without_retryable, "discarded"],
        ["retryable", with_retryable, "available"]
      ]
    },
    "nothing holds the key" => {
      jobs: [
        ["retryable", without_retryable, "available"],
        ["retryable", without_retryable, "discarded"],
        ["retryable", without_retryable, "discarded"]
      ]
    },
    "the key's holder is between others" => {
      jobs: [
        ["retryable", without_retryable, "discarded"],
        ["scheduled", without_retryable, "available"],
        ["retryable", without_retryable, "discarded"]
      ]
    },
    "the key's holder is first" => {
      jobs: [
        ["scheduled", without_retryable, "available"],
        ["retryable", without_retryable, "discarded"]
      ]
    },
    "the key's holder is last" => {
      jobs: [
        ["retryable", without_retryable, "discarded"],
        ["scheduled", without_retryable, "available"]
      ]
    },
    "the key's holder is past the limit" => {
      jobs: [
        ["retryable", without_retryable, "discarded"],
        ["retryable", without_retryable, "discarded"],
        ["scheduled", without_retryable, "scheduled"]
      ],
      max: 2
    },
    "the key's holder is running" => {
      jobs: [
        ["retryable", without_retryable, "discarded"],
        ["retryable", without_retryable, "discarded"],
        ["running", without_retryable, "running"]
      ]
    },
    "two keys have duplicates" => {
      jobs: [
        ["retryable", without_retryable, "discarded"],
        ["scheduled", without_retryable, "available", 2],
        ["scheduled", without_retryable, "available"],
        ["retryable", without_retryable, "discarded", 2]
      ]
    },
    "unique states differ" => {
      jobs: [
        ["retryable", without_retryable, "discarded"],
        ["retryable", with_retryable, "available"]
      ]
    }
  }.each do |name, test_case|
    it "schedules one job per unique key when #{name}" do
      jobs = test_case.fetch(:jobs)
      # Insert jobs that don't hold the key first, since inserting one after its
      # holder would be skipped as a duplicate.
      ids = jobs.each_with_index.sort_by { |(state, unique_states, _), _| unique_states.include?(state) ? 1 : 0 }.to_h do |(state, unique_states, _, key), index|
        job = insert_scheduler_job(key || 1, scheduled_at: now - 60 * (jobs.length - index),
          unique_opts: River::UniqueOpts.new(by_args: true, by_state: unique_states))
        client.job_update(job.id, state: state)
        [index, job.id]
      end
      unique_keys = jobs.each_index.map { |index| driver.job_get_by_id(ids.fetch(index)).unique_key }

      driver.job_schedule(max: test_case.fetch(:max, 100), now: now)

      scheduled = jobs.each_index.map { |index| driver.job_get_by_id(ids.fetch(index)) }
      expect(scheduled.map(&:state)).to eq(jobs.map { |job| job.fetch(2) })
      expect(scheduled.map { |job| job.metadata["unique_key_conflict"] }).to eq(
        scheduled.map { |job| "scheduler_discarded" if job.state == "discarded" }
      )
      # A discarded job gives up its claim on the key while it's discarded, but
      # keeps its key and other unique states.
      expect(scheduled.map(&:unique_key)).to eq(unique_keys)
      expect(scheduled.map { |job| job.unique_states.map(&:to_s).sort }).to eq(
        jobs.map { |_, unique_states, expected| (expected == "discarded") ? unique_states - ["discarded"] : unique_states }
      )
    end
  end

  # Covers both kinds of scheduler conflict in one pass: a job that conflicts
  # with an existing row, and two due jobs that share a unique key. Each
  # example already runs in a caller's transaction, so the pass must reuse it.
  it "schedules unique conflicts in the caller's transaction without savepoints" do
    unique = River::UniqueOpts.new(by_args: true, by_state: %w[available pending running scheduled])
    conflicting = insert_scheduler_job(1, queue: "conflict_only", scheduled_at: now - 4, unique_opts: unique)
    client.job_update(conflicting.id, state: River::JOB_STATE_RETRYABLE)
    blocker = insert_scheduler_job(1, unique_opts: unique)
    first, second = [now - 3, now - 2].map do |scheduled_at|
      insert_scheduler_job(2, scheduled_at: scheduled_at, unique_opts: unique).tap do |job|
        client.job_update(job.id, state: River::JOB_STATE_RETRYABLE)
      end
    end
    plain = insert_scheduler_job(3, scheduled_at: now - 1, state: River::JOB_STATE_SCHEDULED)

    notified = [] #: Array[String]
    driver.define_singleton_method(:runtime_notify) do |topic, payload|
      notified << payload[:queue] if topic == "river_insert"
      super(topic, payload)
    end

    scheduled = nil
    savepoints = savepoint_statements(driver) { scheduled = driver.job_schedule(now: now) }

    expect(scheduled).to eq(4)
    expect(savepoints).to eq([])
    # Like Go, notify a queue even when its only changed job was discarded.
    expect(notified).to contain_exactly("conflict_only", River::QUEUE_DEFAULT)
    rows = [conflicting, blocker, first, second, plain].map { |job| driver.job_get_by_id(job.id) }
    expect(rows.map(&:state)).to eq(%w[discarded available available discarded available])
    expect(rows.map { |row| row.metadata["unique_key_conflict"] }).to eq(["scheduler_discarded", nil, nil, "scheduler_discarded", nil])
    expect(rows.values_at(0, 3).map(&:finalized_at)).to all(be_within(0.001).of(now))
    expect(rows.values_at(1, 2, 4).map(&:finalized_at)).to all(be_nil)

    if driver.migration_backend == :postgresql
      # A savepoint that writes gets its own transaction ID, so rows written in
      # one would carry an xmin other than the caller's.
      xmins = driver.send(:runtime_query_rows, <<~SQL).map { |row| driver.send(:runtime_value, row, :xid_matches) }
        SELECT xmin = pg_current_xact_id()::xid AS xid_matches
        FROM river_job WHERE id IN (#{[conflicting, first, second, plain].map(&:id).join(",")})
      SQL
      expect(xmins).to eq([true] * 4)
    end
  end
end

RSpec.shared_examples "rejected values" do
  # The error that the block raises, without aborting the example's transaction.
  def error_from(&block)
    savepoint(driver, &block)
    nil
  rescue => error
    error
  end

  def execute(sql) = driver.send(:runtime_execute, sql)

  def insert_rejected_job = River::Client.new(driver).insert(DriverRuntimeArgs.new(1)).job

  it "rejects a value that violates a constraint" do
    insert_rejected_job
    expect(driver.rejected?(error_from { execute("UPDATE river_job SET kind = NULL") })).to be true
  end

  it "rejects a value that can't be encoded" do
    error = error_from { driver.job_complete(id: 1, finalized_at: Time.now.utc, metadata: {"output" => Float::NAN}) }
    expect(driver.rejected?(error)).to be true
  end

  it "doesn't reject a value because a table or column is missing" do
    errors = ["SELECT * FROM missing", "SELECT missing FROM river_job"].map { |sql| error_from { execute(sql) } }
    expect(errors).to all(be_a(StandardError))
    expect(errors.map { |error| driver.rejected?(error) }).to all(be false)
  end

  it "doesn't reject a value because of an unrelated error" do
    expect(driver.rejected?(ThreadError.new)).to be false
  end
end

RSpec.shared_examples "Postgres rejected values" do
  include_examples "rejected values"

  it "rejects a null character" do
    job = insert_rejected_job
    driver.job_claim(id: job.id, attempted_by: "test")
    error = error_from { driver.job_complete(id: job.id, finalized_at: Time.now.utc, metadata: {"output" => "\u0000"}) }
    expect(driver.rejected?(error)).to be true
  end

  it "doesn't reject a value because the connection is lost" do
    # Another thread has a connection of its own.
    error = Thread.new do
      driver.transaction { execute("SELECT pg_terminate_backend(pg_backend_pid())") }
    rescue => lost
      lost
    end.value
    expect(error).to be_a(StandardError)
    expect(driver.rejected?(error)).to be false
  end

  it "goes by the class of the error's code" do
    rejected = %w[22P05 23514 44000 54001 P0001 08006 25006 40001 53300 55P03 57014 XX000].select do |code|
      driver.rejected?(error_from { execute("DO $$ BEGIN RAISE EXCEPTION 'failed' USING ERRCODE = '#{code}'; END $$") })
    end
    expect(rejected).to eq(%w[22P05 23514 44000 54001 P0001])
  end
end

RSpec.shared_examples "SQLite rejected values" do
  include_examples "rejected values"

  it "rejects malformed JSON" do
    expect(driver.rejected?(error_from { execute("SELECT json('{')") })).to be true
  end

  it "rejects what a trigger does, even if its message is about a missing table" do
    insert_rejected_job
    error = error_from do
      execute("CREATE TRIGGER reject BEFORE UPDATE ON river_job BEGIN SELECT raise(ABORT, 'no such table: customers'); END")
      execute("UPDATE river_job SET priority = 2")
    end
    expect(driver.rejected?(error)).to be true
  end

  it "goes by the error's primary code" do
    # 261 is SQLITE_BUSY_RECOVERY, and 1811 is SQLITE_CONSTRAINT_TRIGGER.
    rejected = [5, 6, 10, 11, 13, 18, 19, 20, 261, 1811].select do |code|
      driver.rejected?(SQLite3::Exception.new("failed").tap { |error| error.instance_variable_set(:@code, code) })
    end
    expect(rejected).to eq([18, 19, 20, 1811])
  end
end

RSpec.shared_examples "driver job state machine" do
  it_behaves_like "driver timestamp precision"
  it_behaves_like "overflowing metadata counters"
  it_behaves_like "scheduler unique conflicts"

  let(:client) { River::Client.new(driver) }
  let(:now) { Time.utc(2026, 1, 2, 3, 4, 5) }

  describe "insertion states" do
    %i[insert_begin insert_many].each do |hook|
      %i[insert insert_many].each do |operation|
        it "accepts pending states set by #{hook} during #{operation}" do
          plugin = Object.new
          if hook == :insert_begin
            plugin.define_singleton_method(hook) { |params| params.state = :pending }
          else
            plugin.define_singleton_method(hook) do |params, insert_operation|
              params.each { |param| param.state = :pending }
              insert_operation.call
            end
          end
          hooked_client = River::Client.new(driver, config: River::Config.new(plugins: [plugin]))

          results = if operation == :insert
            [hooked_client.insert(DriverRuntimeArgs.new(1))]
          else
            hooked_client.insert_many([DriverRuntimeArgs.new(1), DriverRuntimeArgs.new(2)])
          end

          expect(results.map(&:job)).to all(have_attributes(attempt: 0, attempted_at: nil, state: "pending"))
        end

        it "rejects states changed by #{hook} during #{operation} and rolls back hook writes" do
          plain_client = client
          plugin = Object.new
          if hook == :insert_begin
            seen = []
            plugin.define_singleton_method(hook) do |params|
              plain_client.insert(DriverRuntimeArgs.new(99))
              seen << params
              seen.first.state = "running" if seen.length == ((operation == :insert) ? 1 : 2)
            end
          else
            plugin.define_singleton_method(hook) do |params, insert_operation|
              plain_client.insert(DriverRuntimeArgs.new(99))
              params.first.state = "running"
              insert_operation.call
            end
          end
          hooked_client = River::Client.new(driver, config: River::Config.new(plugins: [plugin]))

          expect do
            savepoint(driver) do
              if operation == :insert
                hooked_client.insert(DriverRuntimeArgs.new(1))
              else
                hooked_client.insert_many([DriverRuntimeArgs.new(1), DriverRuntimeArgs.new(2)])
              end
            end
          end.to raise_error(ArgumentError, 'invalid insertion state: "running"; must be available, pending, or scheduled')
          expect(plain_client.job_list.jobs).to be_empty
          expect(plain_client.insert(DriverRuntimeArgs.new(3)).job.state).to eq("available")
        end
      end
    end

    %w[available pending scheduled].each do |state|
      [state, state.to_sym].each do |value|
        it "accepts #{value.inspect} as an initial state with no attempt history" do
          args = DriverRuntimeArgs.new(1)
          args.define_singleton_method(:insert_opts) { River::InsertOpts.new(state: :running) }
          inserted = client.insert(args, state: value).job
          batch = client.insert_many([River::InsertManyParams.new(args, state: value)]).first.job

          expect([inserted, batch]).to all(have_attributes(attempt: 0, attempted_at: nil, finalized_at: nil, state: state))
        end
      end
    end

    %w[cancelled completed discarded retryable running unknown].push("").each do |state|
      [state, state.to_sym].each do |value|
        it "rejects #{value.inspect} before inserting any jobs" do
          args = DriverRuntimeArgs.new(1)
          args.define_singleton_method(:insert_opts) { River::InsertOpts.new(state: value) }
          message = "invalid insertion state: #{state.inspect}; must be available, pending, or scheduled"

          expect { client.insert(args) }.to raise_error(ArgumentError, message)
          expect { client.insert(DriverRuntimeArgs.new(1), state: value) }.to raise_error(ArgumentError, message)
          expect { client.insert(DriverRuntimeArgs.new(1), insert_opts: args.insert_opts) }.to raise_error(ArgumentError, message)
          expect { client.insert_many([DriverRuntimeArgs.new(2), args]) }.to raise_error(ArgumentError, message)
          expect do
            client.insert_many([DriverRuntimeArgs.new(2), River::InsertManyParams.new(DriverRuntimeArgs.new(1), state: value)])
          end.to raise_error(ArgumentError, message)
          expect(client.job_list.jobs).to be_empty
        end
      end
    end
  end

  it "preserves application argument errors and rolls back their transaction writes" do
    failure = ArgumentError.new("invalid application argument")

    expect do
      savepoint(driver) do
        driver.transaction do
          client.insert(DriverRuntimeArgs.new(1))
          raise failure
        end
      end
    end.to raise_error { |error| expect(error).to equal(failure) }
    expect(client.job_list.jobs).to be_empty
    expect(client.insert(DriverRuntimeArgs.new(2)).job.state).to eq("available")
  end

  it "preserves application argument errors from a legacy savepoint and rolls back its writes" do
    failure = ArgumentError.new("invalid application argument")
    previous = ENV["RIVER_USE_LEGACY_SUBTRANSACTIONS"]
    ENV["RIVER_USE_LEGACY_SUBTRANSACTIONS"] = "1"

    expect do
      driver.transaction do
        client.insert(DriverRuntimeArgs.new(1))
        raise failure
      end
    end.to raise_error { |error| expect(error).to equal(failure) }
    expect(client.job_list.jobs).to be_empty
    expect(client.insert(DriverRuntimeArgs.new(2)).job.state).to eq("available")
  ensure
    ENV["RIVER_USE_LEGACY_SUBTRANSACTIONS"] = previous
  end

  it "completes running jobs, merges metadata, and ignores missing or finished jobs" do
    row = insert_job(1, metadata: {"original" => true}, scheduled_at: now - 1)
    driver.job_claim(id: row.id, attempted_by: "test", now: now)
    expect(driver.job_complete(id: row.id.to_s, finalized_at: now, metadata: {"result" => 42}, now: now)).to have_attributes(
      id: row.id, metadata: include("original" => true, "result" => 42), state: "completed"
    )
    expect(driver.job_complete(id: row.id, finalized_at: now)).to be_nil
    expect(driver.job_complete(id: -1, finalized_at: now)).to be_nil
  end

  it "completes a job even if its cancellation was requested" do
    row = insert_job(1, scheduled_at: now - 1)
    driver.job_claim(id: row.id, attempted_by: "test", now: now)
    driver.job_cancel(row.id)
    expect(driver.job_complete(id: row.id, finalized_at: now)).to have_attributes(
      finalized_at: now.round(3), metadata: include("cancel_attempted_at"), state: "completed"
    )
  end

  %w[cancelled completed discarded].each do |state|
    it "keeps the #{state} outcome of a job whose cancellation was requested" do
      row = insert_job(1, scheduled_at: now - 1)
      driver.job_claim(id: row.id, attempted_by: "test", now: now)
      driver.job_cancel(row.id, now: now)
      expect(driver.job_set_state_if_running(id: row.id, finalized_at: now + 10, now: now, state: state)).to have_attributes(
        finalized_at: be_within(0.001).of(now + 10), state: state
      )
    end
  end

  it "raises decoding errors from returned rows for administrative updates" do
    job = insert_job(1)
    driver.send(:runtime_execute, "UPDATE river_job SET metadata = #{driver.send(:runtime_json, "[]")} WHERE id = #{job.id}")

    expect { driver.job_update(job.id, River::JobUpdateParams.new(max_attempts: 30)) }
      .to raise_error(River::JobRowDecodeError, /metadata/)
  end

  it "preserves completion when cancellation arrives afterward" do
    row = insert_job(1, scheduled_at: now - 1)
    driver.job_claim(id: row.id, attempted_by: "test", now: now)
    completed = driver.job_complete(id: row.id, finalized_at: now, now: now)

    expect(driver.job_cancel(row.id, now: now + 1)).to have_attributes(
      finalized_at: completed.finalized_at, metadata: completed.metadata, state: "completed"
    )
  end

  [false, true].each do |finalize_hooks|
    it "completes a job whose cancellation races with its worker's completion with finalize hooks #{finalize_hooks}" do
      plugin = Object.new
      plugin.define_singleton_method(:job_finalize) { |_job, _state| } if finalize_hooks
      worker = Class.new {
        def work(_job)
        end
      }
      client = River::Client.new(driver, config: River::Config.new(
        plugins: [plugin], workers: River::Workers.new.add("driver_runtime", worker)
      ))
      row = insert_job(1)
      driver.define_singleton_method(:job_complete) do |**params|
        job_cancel(params.fetch(:id))
        super(**params)
      end
      subscription = client.subscribe(:job_cancelled, :job_completed)

      completed, error, outcome = client.__perform_job(row.id)

      expect(completed).to have_attributes(state: "completed", finalized_at: be_a(Time))
      expect(error).to be_nil
      expect(outcome).to eq(:completed)
      expect(subscription.pop(true)).to have_attributes(kind: :job_completed, job: have_attributes(state: "completed"))
      expect { subscription.pop(true) }.to raise_error(ThreadError)
    end
  end

  it "completes an externally claimed job even if its cancellation was requested" do
    row = insert_job(1, scheduled_at: now - 1)
    claimed = driver.job_claim(id: row.id, attempted_by: "test", now: now)
    driver.job_cancel(row.id, now: now)
    subscription = client.subscribe(:job_cancelled, :job_completed)

    client.__finish_claimed_job(claimed)

    expect(client.job_get(row.id)).to have_attributes(state: "completed", finalized_at: be_a(Time))
    expect(subscription.pop(true).kind).to eq(:job_completed)
    expect { subscription.pop(true) }.to raise_error(ThreadError)
  end

  it "preserves a cancellation committed immediately before a finalization delete" do
    row = insert_job(1, scheduled_at: now - 1)
    driver.job_claim(id: row.id, attempted_by: "test", now: now)
    cancel_before_write = true
    driver.define_singleton_method(:runtime_returning_ids) do |sql|
      if cancel_before_write
        cancel_before_write = false
        job_cancel(row.id)
      end
      super(sql)
    end

    expect(driver.job_delete_if_running(row.id)).to eq(:cancelled)
    expect(driver.job_get_by_id(row.id)).to have_attributes(state: "running", metadata: include("cancel_attempted_at"))
  end

  it "keeps and completes a job whose cancellation races with a finalization hook that deletes it" do
    plugin = Object.new
    plugin.define_singleton_method(:job_finalize) do |job, _state|
      job.client.job_cancel(job.row.id)
      :delete
    end
    worker = Class.new {
      def work(_job)
      end
    }
    client = River::Client.new(driver, config: River::Config.new(
      plugins: [plugin], workers: River::Workers.new.add("driver_runtime", worker)
    ))
    row = insert_job(1)
    subscription = client.subscribe(:job_cancelled, :job_completed)

    completed, error, outcome = client.__perform_job(row.id)

    expect(completed).to have_attributes(state: "completed", finalized_at: be_a(Time))
    expect(error).to be_nil
    expect(outcome).to eq(:completed)
    expect(subscription.pop(true).kind).to eq(:job_completed)
    expect { subscription.pop(true) }.to raise_error(ThreadError)
  end

  it "rolls back transactional completion" do
    row = insert_job(1, scheduled_at: now - 1)
    driver.job_claim(id: row.id, attempted_by: "test", now: now)
    savepoint(driver) do
      expect(driver.job_complete(id: row.id, finalized_at: now).state).to eq("completed")
      raise driver.rollback_exception
    end
    expect(driver.job_get_by_id(row.id).state).to eq("running")
  end

  it "looks up cancellation markers for a batch, excluding missing and uncancelled jobs" do
    cancelled = insert_job(1)
    unmarked = insert_job(2)
    null_marker = insert_job(3)
    driver.job_cancel(cancelled.id)
    driver.job_metadata_merge(null_marker.id, "cancel_attempted_at" => nil)
    expect(driver.job_get_cancelled_ids([])).to eq([])
    expect(driver.job_get_cancelled_ids([cancelled.id, unmarked.id, null_marker.id, -1, cancelled.id])).to contain_exactly(cancelled.id, null_marker.id)
    savepoint(driver) do
      driver.job_metadata_merge(unmarked.id, "cancel_attempted_at" => "now")
      expect(driver.job_get_cancelled_ids([unmarked.id])).to eq([unmarked.id])
      raise driver.rollback_exception
    end
    expect(driver.job_get_cancelled_ids([unmarked.id])).to eq([])
  end

  [:id, :scheduled_at, :finalized_at].product([:asc, :desc]).each do |sort_by, sort_order|
    it "paginates #{sort_by} #{sort_order} through ties, nulls, and deleted cursor jobs" do
      jobs = [20, 10, 20, 0, 30, 10].map.with_index do |offset, i|
        row = insert_job(i, scheduled_at: now + offset)
        driver.job_update(row.id, River::JobUpdateParams.new(state: "completed", finalized_at: now + offset)) if i < 4
        driver.job_get_by_id(row.id)
      end
      present, missing = jobs.partition { |job| !job.public_send(sort_by).nil? }
      expected = present.sort_by { |job| [job.public_send(sort_by), job.id] }
      expected.reverse! if sort_order == :desc
      missing.sort_by!(&:id)
      missing.reverse! if sort_order == :desc
      expected.concat(missing)

      cursor = nil
      actual = []
      jobs.length.times do
        page = client.job_list(River::JobListParams.new(after: cursor, ids: jobs.map(&:id), limit: 1, sort_by: sort_by, sort_order: sort_order))
        expect(page.jobs.length).to eq(1)
        actual << page.jobs.first.id
        cursor = page.last_cursor
        driver.job_delete(page.jobs.first.id) if actual.length.odd?
      end
      expect(actual).to eq(expected.map(&:id))
      expect(client.job_list(River::JobListParams.new(after: cursor, ids: jobs.map(&:id), sort_by: sort_by, sort_order: sort_order)).jobs).to be_empty
    end
  end

  it "lists complete rows without per-job lookups" do
    row = insert_job(1)
    driver.define_singleton_method(:job_get_by_id) { |_id| raise "listing must use one snapshot" }

    expect(client.job_list(River::JobListParams.new(ids: [row.id])).jobs).to contain_exactly(have_attributes(id: row.id, args: row.args))
  end

  [nil, "cancelled", "completed", "discarded"].product([:asc, :desc]).each do |state, sort_order|
    it "paginates #{state || "scheduled"} timestamps #{sort_order} with millisecond ties and reusable timezone cursors" do
      sort_by = state ? :finalized_at : :scheduled_at
      jobs = [123, 124, 123, 122].map do |milliseconds|
        timestamp = now + Rational(milliseconds, 1_000)
        row = insert_job(1, scheduled_at: timestamp, metadata: {"tenant" => 42})
        driver.job_update(row.id, River::JobUpdateParams.new(state: state, finalized_at: timestamp)) if state
        row
      end
      expected = jobs.sort_by { |job| [job.scheduled_at, job.id] }.map(&:id)
      expected.reverse! if sort_order == :desc
      cursor = nil
      actual = []
      jobs.length.times do
        params = River::JobListParams.new(after: cursor, limit: 1, metadata: {tenant: 42},
          sort_by: sort_by, sort_order: sort_order, states: state ? [state] : nil).freeze
        page = client.job_list(params)
        expect(page.jobs.length).to eq(1)
        expect(client.job_list(params).jobs.map(&:id)).to eq(page.jobs.map(&:id))
        actual << page.jobs.first.id
        cursor = page.last_cursor.with(value: page.last_cursor.value.getlocal("+05:30").freeze)
      end
      expect(actual).to eq(expected)
      expect(cursor.value.utc_offset).to eq(19_800)
    end
  end

  it "matches metadata as JSON values, including nulls, nested objects, and literal keys" do
    values = [nil, false, true, 1, 1.5, "1", "true", "null", [], {}, [1, {"a" => 2}], {"a" => 1, "b" => [false, nil]}]
    rows = values.map { |value| insert_job(1, metadata: {"value" => value}) }
    insert_job(1, metadata: {})
    values.zip(rows).each do |value, row|
      expect(driver.job_list(River::JobListParams.new(metadata: {value: value})).map(&:id)).to eq([row.id])
    end
    expect(driver.job_list(River::JobListParams.new(metadata: {value: 1.0})).map(&:id)).to eq([rows[3].id])
    expect(driver.job_list(River::JobListParams.new(metadata: {value: {"b" => [false, nil], "a" => 1}})).map(&:id)).to eq([rows.last.id])

    key = "literal.key[0]\"\\"
    row = insert_job(1, metadata: {key => "quoted\"\\value"})
    expect(driver.job_list(River::JobListParams.new(metadata: {key => "quoted\"\\value"})).map(&:id)).to eq([row.id])
  end

  it "claims only the requested eligible job and requires explicit early execution" do
    other = insert_job(1, scheduled_at: now - 1)
    future = insert_job(2, scheduled_at: now + 60, state: River::JOB_STATE_SCHEDULED)

    expect(driver.job_claim(id: future.id, attempted_by: "test", now: now)).to be_nil
    claimed = driver.job_claim(id: future.id, allow_scheduled: true, attempted_by: "test", now: now)

    expect(claimed).to have_attributes(
      id: future.id, attempt: 1, attempted_at: be_within(0.001).of(now), attempted_by: ["test"], scheduled_at: be_within(0.001).of(now + 60), state: "running"
    )
    expect(driver.job_get_by_id(other.id).state).to eq("available")
    expect(driver.job_claim(id: future.id, allow_scheduled: true, attempted_by: "test", now: now)).to be_nil
    expect(driver.job_claim(id: -1, attempted_by: "test", now: now)).to be_nil
    expect(driver.job_claim(id: other.id, attempted_by: "test", now: now).id).to eq(other.id)
  end

  it "claims due scheduled and retryable jobs, but never pending or terminal jobs" do
    %w[scheduled retryable pending cancelled completed discarded].each do |state|
      row = insert_job(1, scheduled_at: now - 1, state: "pending")
      driver.job_update(row.id, River::JobUpdateParams.new(
        finalized_at: %w[cancelled completed discarded].include?(state) ? now : nil,
        state: state
      ))
      claimed = driver.job_claim(id: row.id, attempted_by: "test", now: now)
      if %w[scheduled retryable].include?(state)
        expect(claimed).to have_attributes(id: row.id, attempt: 1, state: "running")
      else
        expect(claimed).to be_nil
      end
    end
  end

  def insert_job(value, **options)
    if options.key?(:scheduled_at) && !options.key?(:state)
      options[:state] = River::JOB_STATE_AVAILABLE
    end

    client.insert(DriverRuntimeArgs.new(value), insert_opts: River::InsertOpts.new(**options)).job
  end

  it "cancels waiting jobs and leaves already finalized jobs unchanged" do
    job = insert_job(1)

    expect(driver.job_cancel(job.id, now: now)).to have_attributes(
      id: job.id, finalized_at: be_within(0.001).of(now), state: River::JOB_STATE_CANCELLED
    )
    expect(driver.job_cancel(job.id, now: now + 10)).to have_attributes(finalized_at: be_within(0.001).of(now))
    expect(driver.job_cancel(-1)).to be_nil
  end

  it "deletes waiting jobs but protects running jobs" do
    waiting = insert_job(1, scheduled_at: now + 60)
    running = insert_job(2, scheduled_at: now - 1)
    driver.job_get_available(attempted_by: "worker", max: 1, now: now, queue: "default")

    expect(driver.job_delete(waiting.id)).to have_attributes(id: waiting.id)
    expect(driver.job_get_by_id(waiting.id)).to be_nil
    expect(driver.job_delete(running.id)).to have_attributes(id: running.id, state: River::JOB_STATE_RUNNING)
    expect(driver.job_delete(-1)).to be_nil
    expect(driver.job_delete_if_running(running.id)).to be true
    expect(driver.job_delete_if_running(running.id)).to be false
  end

  it "applies the bulk deletion limit after excluding running jobs" do
    running = insert_job(1, scheduled_at: now - 1)
    driver.job_claim(id: running.id, attempted_by: "worker", now: now)
    waiting = insert_job(2)

    expect(client.job_delete_many(queues: ["default"], limit: 1).jobs).to contain_exactly(have_attributes(id: waiting.id))
    expect(client.job_get(running.id).state).to eq("running")
  end

  it "bulk deletes only matching non-running jobs and returns their rows" do
    waiting = insert_job(1, queue: "one", scheduled_at: now + 60)
    running = insert_job(2, queue: "one", scheduled_at: now - 1)
    untouched = insert_job(3, queue: "two")
    driver.job_get_available(attempted_by: "worker", max: 1, now: now, queue: "one")

    expect(driver.job_delete_many(River::JobListParams.new(queues: ["one"]))).to contain_exactly(have_attributes(id: waiting.id))
    expect(driver.job_list.map(&:id)).to match_array([running.id, untouched.id])
    expect(driver.job_delete_if_running(untouched.id)).to be false
  end

  # Returns the deleted jobs' values, in order.
  def delete_many_in_order(**order) = driver.job_delete_many(River::JobListParams.new(kinds: ["driver_runtime"], **order)).map { |job| job.args["value"] }

  def insert_finalized(value, time) = client.job_update(insert_job(value).id, finalized_at: time, state: "completed")

  it "returns the jobs that it deletes from the earliest finalized to the latest, and then the rest" do
    insert_finalized("late", now)
    insert_job("unfinished")
    insert_finalized("early", now - 10)
    expect(delete_many_in_order(sort_by: :finalized_at, sort_order: :asc)).to eq(%w[early late unfinished])
  end

  it "returns the jobs that it deletes from the latest finalized to the earliest, and then the rest" do
    insert_finalized("late", now)
    insert_job("unfinished")
    insert_finalized("early", now - 10)
    expect(delete_many_in_order(sort_by: :finalized_at, sort_order: :desc)).to eq(%w[late early unfinished])
  end

  it "orders the jobs that it deletes by ID if they were finalized at the same time or not at all" do
    insert_finalized("first", now)
    insert_finalized("second", now)
    insert_job("third")
    insert_job("fourth")
    expect(delete_many_in_order(sort_by: :finalized_at, sort_order: :desc)).to eq(%w[second first fourth third])
  end

  it "retries exhausted finalized jobs but does not reset active attempts" do
    job = insert_job(1, max_attempts: 1, scheduled_at: now - 1)
    driver.job_get_available(attempted_by: "worker", max: 1, now: now, queue: "default")

    expect(driver.job_retry(job.id, now: now)).to have_attributes(attempt: 1, state: River::JOB_STATE_RUNNING)
    driver.job_set_state_if_running(id: job.id, finalized_at: now, state: River::JOB_STATE_DISCARDED)

    expect(driver.job_retry(job.id, now: now + 10)).to have_attributes(
      attempt: 1, finalized_at: nil, max_attempts: 2,
      scheduled_at: be_within(0.001).of(now + 10), state: River::JOB_STATE_AVAILABLE
    )
    expect(driver.job_retry(-1)).to be_nil
  end

  it "rejects manual retries after the last representable attempt without changing the job" do
    job = insert_job(1, max_attempts: 32_767)
    original = client.job_update(job.id, attempt: 32_767, finalized_at: now, state: :discarded)

    expect { client.job_retry(job.id) }.to raise_error(ArgumentError, "cannot retry a job with 32767 or more attempts")
    expect(client.job_get(job.id)).to have_attributes(
      attempt: original.attempt, finalized_at: original.finalized_at, max_attempts: original.max_attempts,
      scheduled_at: original.scheduled_at, state: original.state
    )
    expect(insert_job(2).id).to be > job.id
  end

  it "allows the last representable retry and leaves running jobs alone at the limit" do
    job = insert_job(1, max_attempts: 32_766)
    client.job_update(job.id, attempt: 32_766, finalized_at: now, state: :discarded)

    expect(driver.job_retry(job.id, now: now)).to have_attributes(attempt: 32_766, max_attempts: 32_767)
    expect(driver.job_claim(id: job.id, attempted_by: "worker", now: now)).to have_attributes(attempt: 32_767, state: "running")
    expect(client.job_retry(job.id)).to have_attributes(attempt: 32_767, state: "running")
  end

  it "claims other available jobs even when one attempt counter is already at the limit" do
    exhausted = insert_job(1, max_attempts: 32_767, scheduled_at: now - 1)
    healthy = insert_job(2, scheduled_at: now - 1)
    client.job_update(exhausted.id, attempt: 32_767)

    expect(driver.job_get_available(queue: "default", max: 2, attempted_by: "worker", now: now)).to contain_exactly(
      have_attributes(id: exhausted.id, attempt: 32_767, state: "running"),
      have_attributes(id: healthy.id, attempt: 1, state: "running")
    )
  end

  it "leaves due available jobs unchanged and makes future available jobs immediately runnable" do
    due = insert_job(1, scheduled_at: now - 10)
    future = insert_job(2, scheduled_at: now + 10)

    expect(driver.job_retry(due.id, now: now)).to have_attributes(scheduled_at: due.scheduled_at, state: "available")
    expect(driver.job_retry(future.id, now: now)).to have_attributes(scheduled_at: be_within(0.001).of(now), state: "available")
  end

  [false, true].each do |running|
    it "allows a manually retried cancellation to complete after cancellation while running=#{running}" do
      worker = Object.new
      worker.define_singleton_method(:work) { |_job| }
      client = River::Client.new(driver, config: River::Config.new(workers: River::Workers.new.add("driver_runtime", worker)))
      job = client.insert(DriverRuntimeArgs.new(1), metadata: {"nested" => {"keep" => true}}).job
      driver.job_claim(id: job.id, attempted_by: "worker") if running
      client.job_cancel(job.id)
      if running
        expect(client.job_retry(job.id)).to have_attributes(state: "running", metadata: include("cancel_attempted_at"))
        driver.job_set_state_if_running(id: job.id, finalized_at: Time.now.utc, state: "cancelled")
      end

      expect(client.job_retry(job.id)).to have_attributes(metadata: job.metadata, state: "available")
      completed, error, outcome = client.__perform_job(job.id)

      expect(completed.state).to eq("completed")
      expect(error).to be_nil
      expect(outcome).to eq(:completed)
    end
  end

  describe "job metadata merges" do
    [nil, [], [1], "null", "{}", 1, false].each do |metadata|
      it "rejects #{metadata.inspect} without changing the persisted job" do
        job = insert_job(1, metadata: {"original" => true})

        expect { driver.job_metadata_merge(job.id, metadata) }
          .to raise_error(ArgumentError, "metadata must be a Hash")
        expect(client.job_get(job.id)).to have_attributes(metadata: job.metadata)
      end
    end
  end

  describe "job update attempt history" do
    it "accepts string histories and clears histories with nil" do
      job = insert_job(1)

      expect(client.job_update(job.id, attempted_by: "worker").attempted_by).to eq(["worker"])
      expect(client.job_update(job.id, attempted_by: nil).attempted_by).to eq([])
    end

    [[1], [nil], [false], [["worker"]], [{"id" => "worker"}]].each do |attempted_by|
      it "rejects #{attempted_by.inspect} without changing the persisted job" do
        job = insert_job(1)

        expect { client.job_update(job.id, attempt: 2, attempted_by: attempted_by) }
          .to raise_error(ArgumentError, "attempted_by must contain only Strings")
        expect(client.job_get(job.id)).to have_attributes(attempt: job.attempt, attempted_by: job.attempted_by)
      end
    end
  end

  describe "job update attempt limits" do
    it "accepts the largest portable limit for inserts and updates" do
      job = insert_job(1, max_attempts: 32_767)

      expect(job.max_attempts).to eq(32_767)
      expect(client.job_update(job.id, max_attempts: "32767").max_attempts).to eq(32_767)
    end

    it "accepts positive limits and preserves zero attempts" do
      job = insert_job(1)

      expect(client.job_update(job.id, attempt: 0, max_attempts: "1"))
        .to have_attributes(attempt: 0, max_attempts: 1)
      expect(client.job_update(job.id, max_attempts: 10).max_attempts).to eq(10)
    end

    [32_768, 2**64].each do |max_attempts|
      it "rejects #{max_attempts} attempts in inserts before writing any jobs" do
        args = DriverRuntimeArgs.new(1)
        args.define_singleton_method(:insert_opts) { River::InsertOpts.new(max_attempts: max_attempts) }
        message = "max_attempts must not exceed 32767"

        expect { client.insert(args) }.to raise_error(ArgumentError, message)
        expect { client.insert(DriverRuntimeArgs.new(1), max_attempts: max_attempts) }.to raise_error(ArgumentError, message)
        expect { client.insert(DriverRuntimeArgs.new(1), insert_opts: args.insert_opts) }.to raise_error(ArgumentError, message)
        expect { client.insert_many([DriverRuntimeArgs.new(2), args]) }.to raise_error(ArgumentError, message)
        expect do
          client.insert_many([DriverRuntimeArgs.new(2), River::InsertManyParams.new(DriverRuntimeArgs.new(1), max_attempts: max_attempts)])
        end.to raise_error(ArgumentError, message)
        expect(client.job_list.jobs).to be_empty
      end

      [max_attempts, max_attempts.to_s].each do |value|
        it "rejects updating max_attempts to #{value.inspect} without changing the job" do
          job = insert_job(1)

          expect { client.job_update(job.id, attempt: 2, max_attempts: value) }
            .to raise_error(ArgumentError, "max_attempts must not exceed 32767")
          expect(client.job_get(job.id)).to have_attributes(attempt: 0, max_attempts: job.max_attempts)
        end
      end
    end

    [-1, 32_768, 2**64].each do |attempt|
      it "rejects out-of-range attempt #{attempt} without changing the job" do
        job = insert_job(1)

        expect { client.job_update(job.id, attempt: attempt, max_attempts: 10) }
          .to raise_error(ArgumentError, "attempt must be between 0 and 32767")
        expect(client.job_get(job.id)).to have_attributes(attempt: 0, max_attempts: job.max_attempts)
      end
    end

    [0, -1, "0", "-1"].each do |max_attempts|
      it "rejects #{max_attempts.inspect} without changing the persisted job" do
        job = insert_job(1)

        expect { driver.job_update(job.id, River::JobUpdateParams.new(attempt: 2, max_attempts: max_attempts)) }
          .to raise_error(ArgumentError, "max_attempts must be greater than zero")
        expect(client.job_get(job.id)).to have_attributes(attempt: 0, max_attempts: job.max_attempts)

        expect { client.job_update(job.id, attempt: 2, max_attempts: max_attempts) }
          .to raise_error(ArgumentError, "max_attempts must be greater than zero")
        expect(client.job_get(job.id)).to have_attributes(attempt: 0, max_attempts: job.max_attempts)
      end
    end
  end

  describe "job update metadata" do
    it "accepts empty objects and null values inside objects" do
      job = insert_job(1, metadata: {"original" => true})

      expect(client.job_update(job.id, metadata: {}).metadata).to eq({})
      expect(client.job_update(job.id, metadata: {"nullable" => nil}).metadata).to eq("nullable" => nil)
      expect(client.job_update(job.id, attempt: 1).metadata).to eq("nullable" => nil)
    end

    [nil, [], "null", '{"valid":true}', 1, false].each do |metadata|
      it "rejects #{metadata.inspect} without changing the persisted job" do
        job = insert_job(1, metadata: {"original" => true})

        expect { driver.job_update(job.id, River::JobUpdateParams.new(attempt: 2, metadata: metadata)) }
          .to raise_error(ArgumentError, "metadata must be a Hash")
        expect(client.job_get(job.id)).to have_attributes(attempt: 0, metadata: job.metadata)

        expect { client.job_update(job.id, attempt: 2, metadata: metadata) }
          .to raise_error(ArgumentError, "metadata must be a Hash")
        expect(client.job_get(job.id)).to have_attributes(attempt: 0, metadata: job.metadata)
      end
    end
  end

  describe "job update output" do
    it "applies output to explicit replacement metadata without mutating the params" do
      job = insert_job(1, metadata: {"old" => true, "output" => "old"})
      metadata = {"kept" => true, "output" => "string key", :output => "symbol key"}.freeze
      params = River::JobUpdateParams.new(metadata: metadata, output: {"new" => true})

      updated = client.job_update(job.id, params)

      expect(updated.metadata).to eq("kept" => true, "output" => {"new" => true})
      expect(client.job_get(job.id).metadata).to eq(updated.metadata)
      expect(params.metadata).to eq("kept" => true, "output" => "string key", :output => "symbol key")
      expect(params.output).to eq("new" => true)
      expect(client.job_update(job.id, metadata: {}, output: nil).metadata).to eq("output" => nil)
    end

    it "preserves current metadata and replaces the entire previous output" do
      metadata = {"large" => 2**80, "river:resumable_step" => "normalize", "output" => {"old" => true}}
      job = insert_job(1, metadata: metadata)
      driver.job_metadata_merge(job.id, "later" => {"keep" => true})

      updated = client.job_update(job.id, output: {"new" => true})

      expect(updated.metadata).to eq(job.metadata.merge("later" => {"keep" => true}, "output" => {"new" => true}))
      expect(client.job_get(job.id).metadata).to eq(updated.metadata)
      expect(client.job_update(job.id, max_attempts: 10).metadata).to eq(updated.metadata)
    end

    it "raises NotFoundError when setting output on a missing job" do
      expect(driver.job_update(-1, River::JobUpdateParams.new(output: "missing"))).to be_nil
      expect { client.job_update(-1, output: "missing") }.to raise_error(River::NotFoundError)
    end

    it "rejects invalid JSON without applying other updates" do
      job = insert_job(1, metadata: {"output" => "original"})

      expect { client.job_update(job.id, max_attempts: 10, output: Float::NAN) }
        .to raise_error(JSON::GeneratorError)
      expect(client.job_get(job.id)).to have_attributes(max_attempts: job.max_attempts, metadata: job.metadata)
    end

    it "rejects invalid replacement metadata without applying output or other updates" do
      job = insert_job(1, metadata: {"output" => "original"})

      expect { client.job_update(job.id, max_attempts: 10, metadata: nil, output: "new") }
        .to raise_error(ArgumentError, "metadata must be a Hash")
      expect(client.job_get(job.id)).to have_attributes(max_attempts: job.max_attempts, metadata: job.metadata)
    end

    it "rolls back output and other updates with the caller's transaction" do
      job = insert_job(1, metadata: {"output" => "original", "keep" => true})
      savepoint(driver) do
        updated = client.job_update(job.id, max_attempts: 10, output: "new")
        expect(updated).to have_attributes(max_attempts: 10, metadata: job.metadata.merge("output" => "new"))
        expect(client.job_get(job.id).metadata).to eq(updated.metadata)
        raise driver.rollback_exception
      end

      expect(client.job_get(job.id)).to have_attributes(max_attempts: job.max_attempts, metadata: job.metadata)
    end

    it "stores JSON values without treating strings as encoded JSON" do
      job = insert_job(1, metadata: {"keep" => true})
      [nil, false, true, 42, 2**80, 1.5, "null", "a 'quoted' string", {"nested" => [false, nil]}, []].each do |output|
        updated = client.job_update(job.id, output: output)

        expect(updated.metadata).to eq(job.metadata.merge("output" => output))
        expect(client.job_get(job.id).metadata).to eq(updated.metadata)
      end
    end

    it "writes output during an attempt and retains it after completion" do
      persisted = nil
      workers = River::Workers.new.add("driver_runtime") do |job|
        job.client.job_update(job.id, output: {"normalized_text" => "saved"})
        persisted = job.client.job_get(job.id)
      end
      working_client = River::Client.new(driver, config: River::Config.new(workers: workers))
      job = working_client.insert(DriverRuntimeArgs.new(1), metadata: {"keep" => true}).job

      completed, error, outcome = working_client.__perform_job(job.id)

      expect(error).to be_nil
      expect(outcome).to eq(:completed)
      expect(persisted).to have_attributes(state: "running", metadata: job.metadata.merge("output" => {"normalized_text" => "saved"}))
      expect(completed).to have_attributes(state: "completed", metadata: persisted.metadata)
    end
  end

  describe "snooze counter recovery" do
    # The shared Go fixtures only specify canonical non-negative integers.
    # Keep Ruby's recovery behavior covered independently of those fixtures.
    [
      ["array", [3], 1],
      ["false", false, 1],
      ["fractional number", 2.9, 3],
      ["fractional string", "4.5", 1],
      ["negative fractional number", -2.5, -1],
      ["negative numeric string", "-7", -6],
      ["null", nil, 1],
      ["numeric string", "4", 5],
      ["object", {"count" => 3}, 1],
      ["padded string", " 5", 1],
      ["scientific number", 1e3, 1001],
      ["true", true, 2],
      ["unparseable string", "abc", 1]
    ].each do |name, counter, expected|
      it "snoozes with #{name} metadata without consuming an attempt" do
        worker = Class.new { def work(_job) = raise(River.job_snooze(60)) }
        client = River::Client.new(driver, config: River::Config.new(workers: River::Workers.new.add("driver_runtime", worker)))
        inserted = client.insert(DriverRuntimeArgs.new(1), metadata: {"kept" => true, "snoozes" => counter}).job

        row, error, outcome = client.__perform_job(inserted.id)

        expect(outcome).to eq(:snoozed)
        expect(error).to be_a(River::JobSnoozeError)
        expect(row).to have_attributes(attempt: 0, state: "scheduled", metadata: inserted.metadata.merge("snoozes" => expected))
        expect(Array(row.errors)).to be_empty
      end
    end
  end

  it "round trips attempt errors, metadata, and nullable update fields" do
    job = insert_job(1)
    error = River::AttemptError.new(at: now, attempt: 1, error: "failure", trace: "worker.rb:42")
    updated = driver.job_update(job.id, River::JobUpdateParams.new(
      attempt: 1, attempted_at: now, attempted_by: ["one", "two"], errors: [error],
      metadata: {"nested" => {"ready" => true}}
    ))

    expect(updated).to have_attributes(
      attempt: 1, attempted_at: be_within(0.001).of(now), attempted_by: ["one", "two"],
      errors: contain_exactly(have_attributes(at: be_within(0.001).of(now), attempt: 1, error: "failure", trace: "worker.rb:42")),
      metadata: {"nested" => {"ready" => true}}
    )
    expect(updated.attempted_by).to be_an_instance_of(Array)
    expect(updated.metadata).to be_an_instance_of(Hash)
    expect(driver.job_update(job.id, River::JobUpdateParams.new(attempted_at: nil, state: "running"))).to have_attributes(attempted_at: updated.attempted_at, state: "running")
    expect(driver.job_update(job.id, River::JobUpdateParams.new(attempted_at: nil))).to have_attributes(attempted_at: updated.attempted_at, state: "running")
    driver.job_update(job.id, River::JobUpdateParams.new(state: "available"))
    expect(driver.job_update(job.id, River::JobUpdateParams.new(attempted_at: nil))).to have_attributes(attempted_at: nil, attempted_by: ["one", "two"])
    expect(driver.job_update(job.id, River::JobUpdateParams.new)).to have_attributes(id: job.id)
    expect(driver.job_update(-1, River::JobUpdateParams.new(attempt: 1))).to be_nil
  end

  it "completes running jobs with merged metadata and ignores repeated completion" do
    job = insert_job(1, metadata: {"keep" => true}, scheduled_at: now - 1)
    driver.job_get_available(attempted_by: "worker", max: 1, now: now, queue: "default")
    completed = driver.job_set_state_if_running(id: job.id, finalized_at: now,
      metadata: {"output" => {"value" => 2}}, state: River::JOB_STATE_COMPLETED)

    expect(completed).to have_attributes(
      finalized_at: be_within(0.001).of(now),
      metadata: include("keep" => true, "output" => {"value" => 2}),
      state: River::JOB_STATE_COMPLETED
    )
    expect(driver.job_set_state_if_running(id: job.id, state: River::JOB_STATE_AVAILABLE)).to be_nil
  end

  it "paginates job IDs in both directions with consistent filters" do
    jobs = (1..3).map { |value| insert_job(value) }

    expect(driver.job_list(River::JobListParams.new(after_id: jobs[0].id, limit: 1))).to contain_exactly(have_attributes(id: jobs[1].id))
    expect(driver.job_list(River::JobListParams.new(after_id: jobs[2].id, limit: 1, sort_order: :desc))).to contain_exactly(have_attributes(id: jobs[1].id))
    expect(driver.job_list(River::JobListParams.new(ids: [jobs[0].id], kinds: ["driver_runtime"], states: [River::JOB_STATE_AVAILABLE])))
      .to contain_exactly(have_attributes(id: jobs[0].id))
  end

  [0, 99, 100, 105].each do |history_size|
    it "keeps the newest 100 worker IDs when claiming a job with #{history_size} prior IDs" do
      job = insert_job(1, scheduled_at: now - 1)
      history = Array.new(history_size) { |index| "worker-#{index}" }
      client.job_update(job.id, attempted_by: history)

      claimed = driver.job_get_available(attempted_by: "new-worker", max: 1, now: now, queue: "default").first

      expect(claimed.attempted_by).to eq((history + ["new-worker"]).last(100))
      expect(client.job_get(job.id).attempted_by).to eq(claimed.attempted_by)
    end
  end

  it "claims only eligible jobs from the requested queue" do
    eligible = insert_job(1, queue: "work", scheduled_at: now - 1, state: River::JOB_STATE_AVAILABLE)
    future = insert_job(2, queue: "work", scheduled_at: now + 60, state: River::JOB_STATE_AVAILABLE)
    other_queue = insert_job(3, queue: "other", scheduled_at: now - 1, state: River::JOB_STATE_AVAILABLE)
    cancelled = insert_job(4, queue: "work", scheduled_at: now - 1, state: River::JOB_STATE_AVAILABLE)
    client.job_update(cancelled.id, River::JobUpdateParams.new(finalized_at: now, state: River::JOB_STATE_CANCELLED))

    claimed = driver.job_get_available(attempted_by: "worker", max: 10, now: now, queue: "work")

    expect(claimed.map(&:id)).to eq([eligible.id])
    expect(claimed.first).to have_attributes(attempt: 1, attempted_by: ["worker"], state: River::JOB_STATE_RUNNING)
    expect(driver.job_get_by_id(future.id)).to have_attributes(state: River::JOB_STATE_AVAILABLE)
    expect(driver.job_get_by_id(other_queue.id)).to have_attributes(state: River::JOB_STATE_AVAILABLE)
    expect(driver.job_get_by_id(cancelled.id)).to have_attributes(state: River::JOB_STATE_CANCELLED)
  end

  it "claims by priority, scheduled time, and ID while respecting max" do
    low = insert_job(1, priority: 4, queue: "work", scheduled_at: now - 30)
    later = insert_job(2, priority: 1, queue: "work", scheduled_at: now - 10)
    earlier = insert_job(3, priority: 1, queue: "work", scheduled_at: now - 20)

    first_claim = driver.job_get_available(attempted_by: "worker", max: 1, now: now, queue: "work")
    second_claim = driver.job_get_available(attempted_by: "worker", max: 1, now: now, queue: "work")

    expect(first_claim.map(&:id)).to eq([earlier.id])
    expect(second_claim.map(&:id)).to eq([later.id])
    expect(driver.job_get_by_id(low.id)).to have_attributes(state: River::JOB_STATE_AVAILABLE)
  end

  it "does not transition a job that is no longer running" do
    inserted = insert_job(1)

    expect(driver.job_set_state_if_running(id: inserted.id, state: River::JOB_STATE_COMPLETED)).to be_nil
    expect(driver.job_get_by_id(inserted.id)).to have_attributes(state: River::JOB_STATE_AVAILABLE)
  end

  %w[available retryable scheduled].each do |state|
    it "honors cancellation in an atomic transition to #{state}" do
      inserted = insert_job(1, scheduled_at: now - 1)
      driver.job_claim(id: inserted.id, attempted_by: "worker", now: now)
      driver.job_cancel(inserted.id, now: now)
      error = River::AttemptError.new(at: now, attempt: 1, error: "worker failed", trace: "")

      updated = driver.job_set_state_if_running(
        id: inserted.id, attempt: 0, error: error, finalized_at: now + 10,
        now: now, scheduled_at: now + 60, state: state
      )

      expect(updated).to have_attributes(
        finalized_at: be_within(0.001).of(now),
        state: "cancelled", scheduled_at: inserted.scheduled_at, attempt: 1,
        errors: contain_exactly(have_attributes(error: "worker failed"))
      )
    end
  end

  [1, 25].each do |max_attempts|
    it "discards a job whose cancellation races with its last failure at max_attempts #{max_attempts}" do
      worker = Object.new
      worker.define_singleton_method(:work) { |_job| raise "worker failed" }
      worker.define_singleton_method(:retry?) { |*_args| false }
      client = River::Client.new(driver, config: River::Config.new(
        workers: River::Workers.new.add("driver_runtime", worker)
      ))
      inserted = insert_job(1, max_attempts: max_attempts)
      driver.define_singleton_method(:job_set_state_if_running) do |**params|
        job_cancel(params.fetch(:id))
        super(**params)
      end
      subscription = client.subscribe(:job_cancelled, :job_failed)

      row, error, outcome = client.__perform_job(inserted.id)

      expect(row).to have_attributes(state: "discarded", finalized_at: be_a(Time))
      expect(error.message).to eq("worker failed")
      expect(outcome).to eq(:discarded)
      expect(subscription.pop(true).kind).to eq(:job_failed)
      expect { subscription.pop(true) }.to raise_error(ThreadError)
    end
  end

  it "lets a remote cancellation win over a retry transition" do
    inserted = insert_job(1, scheduled_at: now - 1)
    running = driver.job_get_available(attempted_by: "worker", max: 1, now: now, queue: inserted.queue).first
    driver.job_cancel(running.id, now: now)

    updated = driver.job_set_state_if_running(
      id: running.id,
      now: now,
      scheduled_at: now + 60,
      state: River::JOB_STATE_RETRYABLE
    )

    expect(updated).to have_attributes(finalized_at: be_within(0.001).of(now), state: River::JOB_STATE_CANCELLED)
  end

  it "promotes due scheduled and retryable jobs up to max" do
    scheduled = insert_job(1, scheduled_at: now - 2, state: River::JOB_STATE_SCHEDULED)
    retryable = insert_job(2, scheduled_at: now - 1)
    client.job_update(retryable.id, state: River::JOB_STATE_RETRYABLE)
    future = insert_job(3, scheduled_at: now + 60, state: River::JOB_STATE_SCHEDULED)

    expect(driver.job_schedule(max: 1, now: now)).to eq(1)
    expect(driver.job_get_by_id(scheduled.id)).to have_attributes(state: River::JOB_STATE_AVAILABLE)
    expect(driver.job_get_by_id(retryable.id)).to have_attributes(state: River::JOB_STATE_RETRYABLE)
    expect(driver.job_get_by_id(future.id)).to have_attributes(state: River::JOB_STATE_SCHEDULED)
  end

  it "discards a scheduled job whose unique key conflicts during promotion" do
    states = [
      River::JOB_STATE_AVAILABLE,
      River::JOB_STATE_PENDING,
      River::JOB_STATE_RUNNING,
      River::JOB_STATE_SCHEDULED
    ]
    unique = River::UniqueOpts.new(by_queue: true, by_state: states)
    retryable = insert_job(2, scheduled_at: now - 1, unique_opts: unique)
    client.job_update(retryable.id, state: River::JOB_STATE_RETRYABLE)
    insert_job(1, unique_opts: unique)

    expect(driver.job_schedule(now: now)).to eq(1)
    discarded = driver.job_get_by_id(retryable.id)

    expect(discarded).to have_attributes(
      finalized_at: be_within(0.001).of(now),
      state: River::JOB_STATE_DISCARDED
    )
    expect(discarded.metadata.to_h).to include("unique_key_conflict" => "scheduler_discarded")
  end

  it "runs transactional operations in the caller's transaction without savepoints" do
    queue = "no_savepoints"
    driver.queue_upsert(queue, now: now)
    retried = insert_job(1, queue: queue, scheduled_at: now - 2)
    driver.job_cancel(retried.id, now: now)
    stuck = insert_job(2, queue: queue, scheduled_at: now - 120)
    driver.job_claim(id: stuck.id, attempted_by: "worker", now: now - 120)

    savepoints = savepoint_statements(driver) do
      driver.transaction do
        client.insert(DriverRuntimeArgs.new(3), queue: queue)
        client.insert_many([4, 5].map { |value| River::InsertManyParams.new(DriverRuntimeArgs.new(value), insert_opts: River::InsertOpts.new(queue: queue)) })
      end
      claimed = driver.job_get_available(attempted_by: "worker", max: 1, queue: queue).first
      driver.job_metadata_merge(claimed.id, {"merged" => true})
      expect(client.job_complete_tx(River::Job.new(client, claimed)).state).to eq("completed")
      driver.job_cancel(insert_job(6, queue: queue).id, now: now)
      driver.job_retry(retried.id, now: now)
      rescue_stuck(driver, horizon: now - 60, now: now)
      driver.job_delete_many(River::JobListParams.new(kinds: ["driver_runtime"], queues: [queue], states: [River::JOB_STATE_CANCELLED]))
      driver.queue_pause(queue, now: now)
      driver.queue_resume(queue, now: now)
      driver.queue_update(queue, metadata: {"updated" => true}, now: now)
      driver.leader_release("no-savepoints", elected_at: driver.leader_acquire("no-savepoints", now: now))
      driver.with_statement_limit(30) { driver.queue_delete_expired(retention: 3_600) }
      driver.request_resign
    end

    expect(savepoints).to eq([])
  end

  it "finds stuck jobs in batches" do
    jobs = 3.times.map do |index|
      inserted = insert_job(index, scheduled_at: now - 120)
      driver.job_claim(id: inserted.id, attempted_by: "worker", now: now - 120)
    end

    ids, rows = driver.job_get_stuck(horizon: now - 60, max: 2)
    expect(ids).to eq(jobs.first(2).map(&:id))
    expect(rows.map(&:id)).to eq(ids)
    ids, rows = driver.job_get_stuck(after_id: ids.last, horizon: now - 60, max: 2)
    expect(ids).to eq([jobs.last.id])
    expect(rows.map(&:id)).to eq(ids)
  end

  it "rescues a stuck job for retry" do
    inserted = insert_job(1, scheduled_at: now - 120)
    running = driver.job_get_available(attempted_by: "worker", max: 1, now: now - 120, queue: "default").first
    retry_policy = Object.new
    retry_policy.define_singleton_method(:next_retry) { |_job, _error, now:| now + 60 }

    expect(rescue_stuck(driver, horizon: now - 60, now: now, retry_policy: retry_policy)).to eq(1)
    rescued = driver.job_get_by_id(running.id)

    expect(rescued).to have_attributes(
      errors: contain_exactly(have_attributes(error: "Stuck job rescued by JobRescuer")),
      metadata: have_attributes(to_h: include("river:rescue_count" => 1)),
      state: River::JOB_STATE_RETRYABLE
    )
    expect(inserted.id).to eq(running.id)
  end

  [:raises, nil, "tomorrow", Time.at(0)].each do |retry_result|
    it "rescues the whole batch when the retry policy returns #{retry_result.inspect}" do
      jobs = 2.times.map do |index|
        inserted = insert_job(index, scheduled_at: now - 120)
        driver.job_claim(id: inserted.id, attempted_by: "worker", now: now - 120)
      end
      policy = Object.new
      policy.define_singleton_method(:next_retry) do |job, _error, now:|
        next now + 60 if job.id == jobs.last.id
        raise "broken policy" if retry_result == :raises

        retry_result
      end

      expect(rescue_stuck(driver, horizon: now - 60, now: now, retry_policy: policy)).to eq(2)
      expect(client.job_get(jobs.first.id)).to have_attributes(
        state: "retryable", scheduled_at: be > now,
        errors: contain_exactly(have_attributes(error: "Stuck job rescued by JobRescuer"))
      )
      expect(client.job_get(jobs.last.id)).to have_attributes(state: "retryable", scheduled_at: be_within(0.001).of(now + 60))
    end
  end

  it "rescues the whole batch when rescue counters contain nonnumeric JSON values" do
    counts = [nil, true, false, "5", [], {}, 5, 2.5]
    jobs = counts.each_with_index.map do |count, index|
      inserted = insert_job(index, metadata: {"river:rescue_count" => count}, scheduled_at: now - 120)
      driver.job_claim(id: inserted.id, attempted_by: "worker", now: now - 120)
    end

    expect(rescue_stuck(driver, horizon: now - 60, now: now)).to eq(jobs.length)
    expect(jobs.map { |job| client.job_get(job.id).metadata.fetch("river:rescue_count") }).to eq([1, 1, 1, 1, 1, 1, 6, 1])
    expect(jobs.map { |job| client.job_get(job.id).state }.uniq).to eq([River::JOB_STATE_RETRYABLE])
  end

  it "applies the rescue limit after filtering out healthy running jobs" do
    healthy = insert_job(1, scheduled_at: now - 1)
    driver.job_get_available(attempted_by: "worker", max: 1, now: now, queue: "default")
    stuck = insert_job(2, scheduled_at: now - 120)
    driver.job_get_available(attempted_by: "worker", max: 1, now: now - 120, queue: "default")

    expect(rescue_stuck(driver, horizon: now - 60, max: 1, now: now)).to eq(1)
    expect(client.job_get(stuck.id).state).to eq(River::JOB_STATE_RETRYABLE)
    expect(client.job_get(healthy.id).state).to eq(River::JOB_STATE_RUNNING)
  end

  it "discards a stuck job that exhausted its attempts" do
    inserted = insert_job(1, max_attempts: 1, scheduled_at: now - 120)
    running = driver.job_get_available(attempted_by: "worker", max: 1, now: now - 120, queue: "default").first

    rescue_stuck(driver, horizon: now - 60, now: now)

    expect(driver.job_get_by_id(inserted.id)).to have_attributes(
      attempt: running.attempt,
      finalized_at: be_within(0.001).of(now),
      state: River::JOB_STATE_DISCARDED
    )
  end

  it "cancels a stuck job with a pending cancellation request" do
    inserted = insert_job(1, scheduled_at: now - 120)
    running = driver.job_get_available(attempted_by: "worker", max: 1, now: now - 120, queue: "default").first
    driver.job_cancel(running.id, now: now - 100)

    rescue_stuck(driver, horizon: now - 60, now: now)

    expect(driver.job_get_by_id(inserted.id)).to have_attributes(
      finalized_at: be_within(0.001).of(now),
      state: River::JOB_STATE_CANCELLED
    )
  end

  it "ignores running jobs newer than the rescue horizon" do
    inserted = insert_job(1, scheduled_at: now - 10)
    driver.job_get_available(attempted_by: "worker", max: 1, now: now - 10, queue: "default")

    expect(rescue_stuck(driver, horizon: now - 60, now: now)).to eq(0)
    expect(driver.job_get_by_id(inserted.id)).to have_attributes(state: River::JOB_STATE_RUNNING)
  end

  it "rescues only attempts strictly before the horizon at millisecond precision" do
    horizon = now - 60 + Rational(123, 1_000)
    jobs = [-1, 0, 1].map do |milliseconds|
      row = insert_job(1, scheduled_at: now - 120)
      driver.job_claim(id: row.id, attempted_by: "worker", now: horizon + Rational(milliseconds, 1_000))
    end

    expect(rescue_stuck(driver, horizon: horizon, now: now)).to eq(1)
    expect(driver.job_get_by_id(jobs.first.id).state).to eq("retryable")
    jobs.drop(1).each do |job|
      expect(driver.job_get_by_id(job.id)).to have_attributes(state: "running", attempted_at: job.attempted_at, errors: job.errors, metadata: job.metadata)
    end
  end

  it "deletes only finalized jobs older than their state retention" do
    old_cancelled = insert_job(1)
    old_completed = insert_job(2)
    recent_cancelled = insert_job(3)
    client.job_update(old_cancelled.id, River::JobUpdateParams.new(finalized_at: now - 120, state: River::JOB_STATE_CANCELLED))
    client.job_update(old_completed.id, River::JobUpdateParams.new(finalized_at: now - 120, state: River::JOB_STATE_COMPLETED))
    client.job_update(recent_cancelled.id, River::JobUpdateParams.new(finalized_at: now - 10, state: River::JOB_STATE_CANCELLED))

    deleted = driver.job_delete_finalized(
      now: now,
      retention: {River::JOB_STATE_CANCELLED => 60, River::JOB_STATE_COMPLETED => nil}
    )

    expect(deleted).to eq(1)
    expect(driver.job_get_by_id(old_cancelled.id)).to be_nil
    expect(driver.job_get_by_id(old_completed.id)).not_to be_nil
    expect(driver.job_get_by_id(recent_cancelled.id)).not_to be_nil
  end

  it "honors the finalized cleanup limit" do
    jobs = 3.times.map do |index|
      insert_job(index).tap do |job|
        client.job_update(job.id, River::JobUpdateParams.new(finalized_at: now - 120, state: River::JOB_STATE_COMPLETED))
      end
    end

    expect(driver.job_delete_finalized(max: 2, now: now, retention: {River::JOB_STATE_COMPLETED => 60})).to eq(2)
    expect(jobs.count { |job| driver.job_get_by_id(job.id) }).to eq(1)
  end

  it "does nothing when all finalized retention policies are disabled" do
    expect(driver.job_delete_finalized(now: now, retention: {River::JOB_STATE_COMPLETED => nil})).to eq(0)
  end

  it "returns no jobs when bulk deletion matches nothing" do
    expect(driver.job_delete_many(River::JobListParams.new(ids: [-1]))).to eq([])
  end

  it "rejects update fields outside JobUpdateParams" do
    params = Object.new
    params.define_singleton_method(:each) { [[:unknown, true]].each }

    expect { driver.job_update(-1, params) }.to raise_error(ArgumentError, /unknown update field: unknown/)
  end

  it "replaces nested metadata values and preserves null values" do
    job = insert_job(1, metadata: {"nested" => {"old" => true}, "nullable" => 2})
    updates = {"nested" => {"new" => true}, "nullable" => nil}

    expected = job.metadata.to_h.merge(updates)

    expect(driver.job_metadata_merge(job.id, updates).metadata.to_h).to eq(expected)
    expect(driver.job_metadata_merge(job.id, {}).metadata.to_h).to eq(expected)
  end

  it "returns nil when merging metadata into a missing job" do
    expect(driver.job_metadata_merge(-1, {"missing" => true})).to be_nil
  end

  it "supports the unfiltered internal job list" do
    inserted = [insert_job(1), insert_job(2)]

    expect(driver.job_list(:all).map(&:id)).to eq(inserted.map(&:id))
  end

  it "filters and sorts jobs independently" do
    first = insert_job(1, metadata: {"tenant" => "a"}, priority: 2, queue: "one", scheduled_at: now - 30, tags: %w[red shared])
    second = insert_job(2, metadata: {"tenant" => "b"}, priority: 3, queue: "two", scheduled_at: now - 20, tags: %w[blue shared])
    third = insert_job(3, metadata: {"tenant" => "a"}, priority: 2, queue: "one", scheduled_at: now - 10, tags: %w[red])

    expect(driver.job_list(River::JobListParams.new(tags_all: %w[red shared])).map(&:id)).to eq([first.id])
    expect(driver.job_list(River::JobListParams.new(tags_any: %w[missing blue])).map(&:id)).to eq([second.id])
    expect(driver.job_list(River::JobListParams.new(metadata: {tenant: "a"}, priorities: [2])).map(&:id)).to eq([first.id, third.id])
    expect(driver.job_list(River::JobListParams.new(queues: ["one"], sort_by: :scheduled_at, sort_order: :desc)).map(&:id))
      .to eq([third.id, first.id])
  end
end

RSpec.shared_examples "driver queue and leadership state" do
  let(:now) { Time.utc(2026, 1, 2, 3, 4, 5) }

  describe "queue events" do
    it "publishes every affected queue beyond the default list limit" do
      client = River::Client.new(driver)
      names = Array.new(105) { |index| "queue_#{index}" }
      names.each { |name| driver.queue_upsert(name, metadata: {"name" => name}, now: now) }
      subscription = client.subscribe(River::EVENT_QUEUE_PAUSED, River::EVENT_QUEUE_RESUMED, buffer_size: names.length)

      [[:queue_pause, River::EVENT_QUEUE_PAUSED, be_a(Time)], [:queue_resume, River::EVENT_QUEUE_RESUMED, be_nil]].each do |operation, kind, paused_at|
        expect(client.public_send(operation, "*")).to be true
        events = names.map { subscription.pop(true) }

        expect(events.map { |event| event.queue.name }).to match_array(names)
        expect(events).to all(have_attributes(kind: kind, queue: have_attributes(paused_at: paused_at)))
        expect(events.map { |event| event.queue.metadata }).to match_array(names.map { |name| {"name" => name} })
        expect { subscription.pop(true) }.to raise_error(ThreadError)
      end
    end

    %i[queue_pause queue_resume].each do |operation|
      ["work", "*"].each do |name|
        it "publishes the #{operation} snapshot for #{name} even if the queue changes before publication" do
          client = River::Client.new(driver)
          driver.queue_upsert("work")
          driver.queue_pause("work") if operation == :queue_resume
          opposite = (operation == :queue_pause) ? :queue_resume : :queue_pause
          kind = (operation == :queue_pause) ? River::EVENT_QUEUE_PAUSED : River::EVENT_QUEUE_RESUMED
          subscription = client.subscribe(kind)
          driver.define_singleton_method(operation) do |*arguments, **options|
            queues = super(*arguments, **options)
            public_send(opposite, "work")
            queue_upsert("late")
            queues
          end

          client.public_send(operation, name)

          paused_at = (operation == :queue_pause) ? be_a(Time) : be_nil
          expect(subscription.pop(true)).to have_attributes(kind: kind, queue: have_attributes(name: "work", paused_at: paused_at))
          expect { subscription.pop(true) }.to raise_error(ThreadError)
        end
      end
    end
  end

  describe "queue update metadata" do
    it "accepts empty objects and nested null values" do
      driver.queue_upsert("work", metadata: {"original" => true})

      expect(driver.queue_update("work", metadata: {}).metadata).to eq({})
      expect(driver.queue_update("work", metadata: {"nested" => {"value" => nil}}).metadata)
        .to eq("nested" => {"value" => nil})
    end

    [nil, [], "null", "{}", 1, false].each do |metadata|
      it "rejects #{metadata.inspect} without changing the persisted queue" do
        original = driver.queue_upsert("work", metadata: {"original" => true}, now: now)

        expect { driver.queue_update("work", metadata: metadata, now: now + 10) }
          .to raise_error(ArgumentError, "metadata must be a Hash")
        expect(driver.queue_get("work")).to eq(original)

        client = River::Client.new(driver)
        expect { client.queue_update("work", metadata: metadata) }
          .to raise_error(ArgumentError, "metadata must be a Hash")
        expect(driver.queue_get("work")).to eq(original)
      end
    end
  end

  describe "queue upsert metadata" do
    [nil, [], "null", "{}", 1, false].each do |metadata|
      it "rejects #{metadata.inspect} without inserting or updating a queue" do
        original = driver.queue_upsert("work", metadata: {"original" => true}, now: now)

        expect { driver.queue_upsert("new", metadata: metadata) }
          .to raise_error(ArgumentError, "metadata must be a Hash")
        expect(driver.queue_get("new")).to be_nil
        expect { driver.queue_upsert("work", metadata: metadata, now: now + 10) }
          .to raise_error(ArgumentError, "metadata must be a Hash")
        expect(driver.queue_get("work")).to eq(original)
      end
    end
  end

  it "rolls back queue and leadership changes when notification delivery fails" do
    driver.queue_upsert("priority")
    driver.queue_upsert("paused")
    driver.queue_pause("paused", now: now)
    elected_at = driver.leader_acquire("leader")
    driver.define_singleton_method(:runtime_notify) { |*| raise "notification failed" }
    expect { savepoint(driver) { driver.queue_pause("priority") } }.to raise_error("notification failed")
    expect(driver.queue_get("priority").paused_at).to be_nil
    expect { savepoint(driver) { driver.queue_resume("paused") } }.to raise_error("notification failed")
    expect(driver.queue_get("paused").paused_at).to be_within(0.001).of(now)
    expect { savepoint(driver) { driver.queue_update("priority", metadata: {"changed" => true}) } }.to raise_error("notification failed")
    expect(driver.queue_get("priority").metadata).to eq({})
    expect { savepoint(driver) { driver.leader_release("leader", elected_at: elected_at) } }.to raise_error("notification failed")
    expect(driver.leader_renew("leader", elected_at: elected_at)).to be true
  end

  it "does not create a missing queue when asked to pause or resume it" do
    driver.queue_pause("missing")
    driver.queue_resume("missing")
    expect(driver.queue_get("missing")).to be_nil
  end

  it "gets, lists, and updates queues without changing unrelated fields" do
    driver.queue_upsert("zeta", now: now)
    driver.queue_upsert("alpha", now: now)

    expect(driver.queue_get("missing")).to be_nil
    expect(driver.queue_list(max: 1)).to contain_exactly(have_attributes(name: "alpha"))
    expect(driver.queue_update("alpha", metadata: {"team" => "ruby"}, now: now + 10)).to have_attributes(
      created_at: be_within(0.001).of(now), metadata: {"team" => "ruby"}, name: "alpha",
      paused_at: nil, updated_at: be_within(0.001).of(now + 10)
    )
    expect(driver.queue_update("missing", metadata: {})).to be_nil
  end

  it "pauses and resumes only the named queue" do
    driver.queue_upsert("one", now: now)
    driver.queue_upsert("two", now: now)
    driver.queue_pause("one", now: now + 10)

    expect(driver.queue_get("two")).to have_attributes(paused_at: nil)
    driver.queue_resume("one", now: now + 20)
    driver.queue_resume("one", now: now + 30)

    expect(driver.queue_get("one")).to have_attributes(paused_at: nil, updated_at: be_within(0.001).of(now + 20))
  end

  it "does not release another client's leadership" do
    elected_at = driver.leader_acquire("one", now: now)
    driver.leader_release("two", elected_at: elected_at)

    expect(driver.leader_acquire("two", now: now)).to be_nil
    expect(driver.leader_renew("one", elected_at: elected_at, now: now)).to be true
  end

  it "upserts a queue without replacing its metadata" do
    original = driver.queue_upsert("work", metadata: {"team" => "ruby"}, now: now)
    refreshed = driver.queue_upsert("work", metadata: {"team" => "other"}, now: now + 10)

    expect(original.metadata).to eq("team" => "ruby")
    expect(refreshed).to have_attributes(
      created_at: be_within(0.001).of(now),
      metadata: {"team" => "ruby"},
      updated_at: be_within(0.001).of(now + 10)
    )
  end

  it "keeps the original pause timestamp across repeated pauses" do
    driver.queue_upsert("work", now: now)
    driver.queue_pause("work", now: now + 10)
    driver.queue_pause("work", now: now + 20)

    expect(driver.queue_get("work")).to have_attributes(
      paused_at: be_within(0.001).of(now + 10),
      updated_at: be_within(0.001).of(now + 10)
    )
  end

  it "pauses and resumes every queue with the wildcard" do
    driver.queue_upsert("one", now: now)
    driver.queue_upsert("two", now: now)

    driver.queue_pause("*", now: now + 10)

    expect(driver.queue_list).to all(have_attributes(paused_at: be_a(Time)))
    driver.queue_resume("*", now: now + 20)

    expect(driver.queue_list).to all(have_attributes(paused_at: nil, updated_at: be_within(0.001).of(now + 20)))
  end

  it "elects only one live leader" do
    expect(driver.leader_acquire("one", now: now, ttl: 30)).to be_within(0.001).of(now)
    expect(driver.leader_acquire("two", now: now, ttl: 30)).to be_nil
  end

  it "allows a new leader after expiration" do
    driver.leader_acquire("one", now: now, ttl: 10)

    expect(driver.leader_acquire("two", now: now + 11, ttl: 30)).to be_within(0.001).of(now + 11)
  end

  it "does not elect a leader again during its term" do
    expect(driver.leader_acquire("one", now: now, ttl: 10)).to be_within(0.001).of(now)
    expect(driver.leader_acquire("one", now: now + 5, ttl: 30)).to be_nil
  end

  it "renews only the current unexpired leader" do
    elected_at = driver.leader_acquire("one", now: now, ttl: 10)

    expect(driver.leader_renew("one", elected_at: elected_at, now: now + 5, ttl: 30)).to be true
    expect(driver.leader_renew("two", elected_at: elected_at, now: now + 5, ttl: 30)).to be false
    expect(driver.leader_renew("one", elected_at: elected_at, now: now + 40, ttl: 30)).to be false
  end

  it "neither renews nor releases a later term of the same client" do
    earlier = driver.leader_acquire("one", now: now, ttl: 10)
    current = driver.leader_acquire("one", now: now + 11, ttl: 10)

    expect(driver.leader_renew("one", elected_at: earlier, now: now + 12)).to be false
    driver.leader_release("one", elected_at: earlier)
    expect(driver.leader_renew("one", elected_at: current, now: now + 12)).to be true
  end

  it "releases leadership" do
    driver.leader_release("one", elected_at: driver.leader_acquire("one", now: now))

    expect(driver.leader_acquire("two", now: now)).to be_within(0.001).of(now)
  end

  it "deletes queues that weren't used during the retention period" do
    %w[a b c].each { |name| driver.queue_upsert(name, now: now - 3_601) }
    driver.queue_upsert("used", now: now - 3_599)

    expect(driver.queue_delete_expired(max: 2, now: now, retention: 3_600)).to eq(2)
    expect(driver.queue_list.map(&:name)).to eq(%w[c used])
    expect(driver.queue_delete_expired(now: now, retention: 3_600)).to eq(1)
    expect(driver.queue_list.map(&:name)).to eq(%w[used])
  end
end
