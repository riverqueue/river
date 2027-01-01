# frozen_string_literal: true

require "spec_helper"
require "riverqueue-activerecord"
require "riverqueue-sequel"
require "stringio"
require "timeout"
require_relative "maintenance_shared_examples"
require_relative "support/client_test_database"

RSpec.describe River::Maintenance do
  # Records the calls of maintenance, which find nothing to do by default.
  # Blocks given to #on replace single methods.
  class FakeMaintenanceDriver # standard:disable Lint/ConstantDefinitionInBlock
    attr_reader :calls, :migration_backend

    def initialize(migration_backend: :postgresql)
      @calls = Queue.new
      @handlers = {
        job_delete_finalized: ->(**) { 0 },
        job_get_stuck: ->(**) { [[], []] },
        job_rescue_many: ->(*, **) {},
        job_schedule: ->(**) { 0 },
        leader_acquire: ->(*, **) { Time.at(1) },
        leader_release: ->(*, **) {},
        leader_renew: ->(*, **) { true },
        notification_delete_before: ->(**) { 0 },
        queue_delete_expired: ->(**) { 0 }
      }
      @migration_backend = migration_backend
    end

    def on(name, &handler)
      @handlers.fetch(name)
      @handlers[name] = handler
      self
    end

    %i[job_delete_finalized job_get_stuck job_rescue_many job_schedule leader_acquire leader_release leader_renew
      notification_delete_before queue_delete_expired].each do |name|
      define_method(name) do |*args, **options|
        @calls << name
        @handlers.fetch(name).call(*args, **options)
      end
    end

    def with_statement_limit(_timeout, _term = nil) = yield
  end

  let(:driver) { FakeMaintenanceDriver.new }
  let(:options) { {} }
  let(:output) { StringIO.new }
  let(:config) { River::Config.new(id: "maintenance", logger: Logger.new(output), **options) }
  let(:periodic_jobs) { River::PeriodicJobBundle.new([], wake: -> {}) }
  let(:stuck_job_outcome) { ->(_job, _error, _now) { ["discarded", nil] } }
  let(:maintenance) do
    described_class.new(client: Object.new, config: config, driver: driver, periodic_jobs: periodic_jobs, stuck_job_outcome: stuck_job_outcome)
  end

  after do
    maintenance.stop
    maintenance.join
  end

  # Waits for a call, ignoring others, and returns those before it.
  def wait_for_call(name, count: 1)
    calls = []
    Timeout.timeout(5) { calls << driver.calls.pop while calls.count(name) < count }
    calls
  rescue Timeout::Error
    raise "no call to #{name}: #{calls.tally}"
  end

  describe "batch sizes" do
    it "is smaller for good after three timeouts in a row within ten minutes" do
      size = described_class::BatchSize.new
      expect(size.current).to eq(10_000)
      [0.0, 1.0].each { |time| size.timed_out(time) }
      expect(size.current).to eq(10_000)
      size.succeeded
      [2.0, 3.0, 700.0].each { |time| size.timed_out(time) }
      expect(size.current).to eq(10_000)
      [701.0, 702.0].each { |time| size.timed_out(time) }
      expect(size.current).to eq(1_000)
      size.succeeded
      expect(size.current).to eq(1_000)
    end
  end

  describe "terms" do
    it "ends at its time limit unless it's extended" do
      term = maintenance_term(duration: 0.03)
      expect(term).to be_active
      expect(term.sleep(0.001)).to be true
      expect(term.extend_until(Process.clock_gettime(Process::CLOCK_MONOTONIC) + 60)).to be true
      expect(term.remaining).to be > 50
      term.stop
      expect(term).not_to be_active
      expect(term.sleep(60)).to be false
    end

    it "can't go on once its time ran out" do
      term = maintenance_term(duration: 0.01)
      expect(term.sleep(60)).to be false
      expect(term.extend_until(Process.clock_gettime(Process::CLOCK_MONOTONIC) + 60)).to be false
      expect(term).not_to be_active
    end

    it "doesn't start statements once it ended" do
      term = maintenance_term
      term.stop
      expect { |block| term.cancellable(-> {}, &block) }.to raise_error(described_class::Term::Ended)
      expect { maintenance.send(:clean_jobs, term) }.to raise_error(described_class::Term::Ended)
      expect(driver.calls).to be_empty
    end

    it "wakes sleepers that have something to do" do
      term = maintenance_term
      ready = false
      checks = Queue.new
      sleeper = Thread.new do
        term.sleep(60) do
          checks << true
          ready
        end
      end
      checks.pop
      term.wake
      checks.pop
      ready = true
      term.wake
      expect(sleeper.join(5)).to be(sleeper)
      expect(sleeper.value).to be true
    end

    it "cancels what its services run, even if that fails for one of them" do
      term = maintenance_term
      cancelled = Queue.new
      running = Queue.new
      threads = [-> { raise "connection lost" }, -> { cancelled << true }].map do |cancellation|
        Thread.new do
          term.cancellable(cancellation) do
            running << true
            cancelled.pop
          end
        end
      end
      2.times { running.pop }
      term.cancel_statements
      expect(threads.count { |thread| thread.join(1) }).to eq(1)
      cancelled << true
      threads.each(&:join)
      term.cancel_statements
      expect(cancelled).to be_empty
    end
  end

  it "runs each service right away and then at its interval" do
    maintenance_constants(JOB_SCHEDULER_INTERVAL: 0.01)
    maintenance.start
    calls = wait_for_call(:job_schedule, count: 3)
    calls += wait_for_call(:queue_delete_expired) unless calls.include?(:queue_delete_expired)
    expect(calls.tally).to include(leader_acquire: 1, queue_delete_expired: 1)
    expect(calls).not_to include(:notification_delete_before)
  end

  it "cleans notifications up only on SQLite, where they're stored" do
    sqlite = FakeMaintenanceDriver.new(migration_backend: :sqlite)
    value = described_class.new(client: Object.new, config: config.with(reindexer_index_names: []), driver: sqlite, periodic_jobs: periodic_jobs, stuck_job_outcome: nil)
    sqlite.on(:notification_delete_before) { |horizon:, max:|
      sqlite.calls << [max, horizon]
      0
    }
    value.start
    call = nil
    Timeout.timeout(5) { call = sqlite.calls.pop until call.is_a?(Array) }
    expect(call).to match([10_000, be_within(5).of(Time.now.utc - 300)])
  ensure
    value&.stop
    value&.join
  end

  it "renews leadership and runs other services while one of them is stuck" do
    maintenance_constants(ELECTION_INTERVAL: 0.01, JOB_SCHEDULER_INTERVAL: 0.01)
    release = Queue.new
    driver.on(:job_delete_finalized) { |**|
      release.pop
      0
    }
    maintenance.start
    calls = wait_for_call(:leader_renew, count: 3) + wait_for_call(:job_schedule, count: 3)
    expect(calls).to include(:job_delete_finalized)
  ensure
    release << true
  end

  it "logs errors of any kind and runs the service again" do
    maintenance_constants(JOB_SCHEDULER_INTERVAL: 0.01)
    errors = [RuntimeError.new("failed"), NotImplementedError.new("not even standard")]
    driver.on(:job_schedule) { |**| (error = errors.shift) ? raise(error) : 0 }
    maintenance.start
    wait_for_call(:job_schedule, count: 3)
    expect(output.string).to include("River maintenance service failed (job scheduler)", "failed", "not even standard")
  end

  context "with custom services" do
    let(:runs) { Queue.new }
    let(:options) do
      broken, healthy = [-> { raise "broken service" }, -> {}].map do |body|
        Object.new.tap do |service|
          queue = runs
          service.define_singleton_method(:run) do |client, driver, now|
            queue << [self, client, driver, now]
            body.call
          end
        end
      end
      {maintenance_services: [broken, healthy]}
    end

    it "runs them on their own, at an interval of five seconds" do
      expect(described_class::CUSTOM_SERVICE_INTERVAL).to eq(5)
      maintenance_constants(CUSTOM_SERVICE_INTERVAL: 0.01)
      maintenance.start
      calls = 6.times.map { runs.pop(timeout: 5) }
      expect(calls.group_by(&:first).keys).to match_array(config.maintenance_services)
      expect(calls.first.last(2)).to match([be(driver), be_a(Time)])
      expect(output.string).to include("broken service")
    end

    it "finishes them before another client can lead and run them" do
      release = Queue.new
      started = Queue.new
      config.maintenance_services.last.define_singleton_method(:run) do |*|
        started << true
        release.pop
      end
      maintenance.start
      started.pop
      maintenance.request_resign
      sleep(0.3)
      calls = Array.new(driver.calls.size) { driver.calls.pop }
      release << true
      expect(calls).not_to include(:leader_release)
      wait_for_call(:leader_release)
    end

    it "resigns once its lease ran out if one still runs, and waits for it before it leads again" do
      maintenance_constants(ELECTION_INTERVAL: 0.01, ELECTION_JITTER: 0.0..0.0, LEASE_DURATION: 1.3)
      release = Queue.new
      started = Queue.new
      config.maintenance_services.last.define_singleton_method(:run) do |*|
        started << true
        release.pop
      end
      maintenance.start
      started.pop
      maintenance.request_resign
      begin
        wait_for_call(:leader_release)
        sleep(0.3)
        calls = Array.new(driver.calls.size) { driver.calls.pop }
      ensure
        release.close
      end
      expect(calls).not_to include(:leader_acquire)
      wait_for_call(:leader_acquire)
    end

    it "knows its own threads" do
      here = Queue.new
      service = config.maintenance_services.last
      value = maintenance
      service.define_singleton_method(:run) { |*| here << value.running_here? }
      value.start
      expect(here.pop(timeout: 5)).to be true
      expect(value.running_here?).to be false
    end
  end

  it "stops its services without releasing anything when another client took over" do
    maintenance_constants(ELECTION_INTERVAL: 0.01)
    terms = Queue.new
    driver.on(:leader_acquire) { |*, **| terms.size.zero? ? Time.at(1).tap { terms << true } : nil }
    driver.on(:leader_renew) { |*, **| false }
    maintenance.start
    calls = wait_for_call(:leader_acquire, count: 2)
    expect(calls).to include(:leader_renew)
    expect(calls).not_to include(:leader_release)
    expect(maintenance.instance_variable_get(:@term)).to be_nil
  end

  it "stops before its lease expires if it can't renew it" do
    maintenance_constants(ELECTION_INTERVAL: 0.01, LEASE_DURATION: 1.1)
    driver.on(:leader_renew) { |*, **| raise "database unavailable" }
    terms = [Time.at(1)]
    driver.on(:leader_acquire) { |*, **| terms.shift }
    started_at = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    maintenance.start
    calls = wait_for_call(:leader_release)
    expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started_at).to be_between(0.09, 1.0)
    expect(calls).to include(:leader_renew)
    expect(output.string).to include("River leadership renewal failed", "database unavailable", "couldn't renew its leadership in time")
  end

  it "starts a new term if it learns too late that it renewed its leadership" do
    # Renews after 0.15 seconds, and learns of it 0.05 seconds after its time ran out.
    maintenance_constants(ELECTION_INTERVAL: 0.15, JOB_SCHEDULER_INTERVAL: 0.01, LEASE_DURATION: 1.3)
    delays = [0.2]
    driver.on(:leader_renew) { |*, **| sleep(delays.shift || 0) || true }
    maintenance.start
    expect(wait_for_call(:leader_acquire, count: 2)).to include(:leader_release)
    wait_for_call(:job_schedule, count: 3)
    expect(output.string.scan("couldn't renew its leadership in time").length).to eq(1)
  end

  it "doesn't wait for the network when it's asked to stop" do
    cancelling, release = Queue.new, Queue.new
    running = Queue.new
    driver.define_singleton_method(:with_statement_limit) do |_timeout, term = nil, &block|
      cancel = -> {
        cancelling << true
        release.pop
      }
      term ? term.cancellable(cancel, &block) : block.call
    end
    driver.on(:job_schedule) { |**|
      running << true
      release.pop
      0
    }
    maintenance.start
    running.pop(timeout: 5)
    Timeout.timeout(5) do
      maintenance.stop
      cancelling.pop
      maintenance.stop
    end
  ensure
    release.close
  end

  it "renews with its term's election time" do
    maintenance_constants(ELECTION_INTERVAL: 0.01)
    renewals = Queue.new
    errors = [RuntimeError.new("temporary")]
    driver.on(:leader_renew) do |id, elected_at:, ttl:|
      renewals << [id, elected_at, ttl]
      (error = errors.shift) ? raise(error) : true
    end
    maintenance.define_singleton_method(:backoff) { |*, **| 0.001 }
    maintenance.start
    expect(3.times.map { renewals.pop(timeout: 5) }.uniq).to eq([["maintenance", Time.at(1), 15]])
  end

  it "tries again to release its leadership" do
    failures = 2
    driver.on(:leader_release) { |*, **| raise "database unavailable" if (failures -= 1) >= 0 }
    maintenance.define_singleton_method(:backoff) { |_attempt| 0 }
    maintenance.start
    wait_for_call(:job_schedule)
    maintenance.stop
    maintenance.join
    expect(wait_for_call(:leader_release, count: 3)).to include(:leader_release)
    expect(output.string.scan("couldn't release its leadership").length).to eq(2)
  end

  it "gives up releasing its leadership after three attempts" do
    driver.on(:leader_release) { |*, **| raise "database unavailable" }
    maintenance.define_singleton_method(:backoff) { |_attempt| 0 }
    maintenance.start
    wait_for_call(:job_schedule)
    maintenance.stop
    maintenance.join
    expect(output.string.scan("couldn't release its leadership").length).to eq(3)
  end

  it "takes longer between elections while they fail" do
    delays = []
    driver.on(:leader_acquire) { |*, **| raise "database unavailable" }
    value = maintenance
    value.define_singleton_method(:wait_as_follower) do |duration|
      delays << duration
      stop if delays.length == 8
    end
    value.start
    value.join
    expected = [1, 2, 4, 8, 16, 32, 64, 1]
    expect(delays).to match(expected.map { |delay| be_within(delay * 0.11).of(delay) })
    expect(output.string).to include("River leader election failed")
  end

  it "bids for leadership every five to six seconds, or when its leader resigns" do
    driver.on(:leader_acquire) { |*, **| nil }
    maintenance.start
    expect(wait_for_call(:leader_acquire)).to eq([:leader_acquire])
    expect(driver.calls.pop(timeout: 0.1)).to be_nil
    maintenance.leadership_vacated
    expect(wait_for_call(:leader_acquire)).to eq([:leader_acquire])
  end

  it "bids again after an interval if nobody resigns" do
    maintenance_constants(ELECTION_INTERVAL: 0.01, ELECTION_JITTER: 0.0..0.01)
    driver.on(:leader_acquire) { |*, **| nil }
    maintenance.start
    wait_for_call(:leader_acquire, count: 3)
  end

  it "resigns on request and lets others take over before it bids again" do
    maintenance.request_resign
    maintenance.start
    wait_for_call(:job_schedule)
    maintenance.request_resign
    wait_for_call(:leader_release)
    expect(driver.calls.pop(timeout: 0.1)).to be_nil
    maintenance.leadership_vacated
    expect(wait_for_call(:leader_acquire)).to include(:leader_acquire)
  end

  it "waits for services that take a while to stop, without logging that they were cancelled" do
    started = Queue.new
    driver.on(:job_schedule) do |**|
      started << true
      sleep(0.25)
      raise "cancelled"
    end
    maintenance.start
    started.pop
    services = maintenance.instance_variable_get(:@service_threads)
    maintenance.stop
    maintenance.join
    expect(services.none?(&:alive?)).to be true
    expect(output.string).not_to include("cancelled")
  end

  it "doesn't log that inserting a periodic job was cancelled" do
    term = maintenance_term
    periodic_jobs.add(River::PeriodicJob.new(run_on_start: true, schedule: River::PeriodicInterval.new(60)) {
      term.stop
      raise "cancelled"
    })
    maintenance.send(:insert_periodic_jobs, term, Time.now.utc + 1)
    expect(output.string).to be_empty
  end

  it "doesn't insert periodic jobs once its term ended" do
    term = maintenance_term
    constructed = []
    client = Object.new
    client.define_singleton_method(:__insert_with_default_scheduled_at) { |*| constructed << :inserted }
    value = described_class.new(client: client, config: config, driver: driver, periodic_jobs: periodic_jobs, stuck_job_outcome: nil)
    2.times do |index|
      periodic_jobs.add(River::PeriodicJob.new(run_on_start: true, schedule: River::PeriodicInterval.new(60)) {
        constructed << index
        term.stop
        River::JobArgsHash.new(:late, {})
      })
    end
    value.send(:insert_periodic_jobs, term, Time.now.utc + 1)
    expect(constructed).to eq([0])
  end

  it "waits before it tries a failed schedule again, even if other jobs are due" do
    attempts = 0
    fails = false
    schedule = ->(now) { fails ? (attempts += 1) && raise("no schedule") : now + 60 }
    periodic_jobs.add(River::PeriodicJob.new(run_on_start: true, schedule: schedule) {})
    fails = true
    now = Time.now.utc + 1
    [0, 1, 4.9, 5, 6].each { |seconds| maintenance.send(:insert_periodic_jobs, maintenance_term, now + seconds) }
    expect(attempts).to eq(2)
    expect(periodic_jobs.__next_at).to eq(now + 10)
    fails = false
    maintenance.send(:insert_periodic_jobs, maintenance_term, now + 10)
    expect(periodic_jobs.__next_at).to eq(now + 70)
  end

  it "inserts other periodic jobs when one raises something other than a StandardError" do
    inserted = []
    client = Object.new
    client.define_singleton_method(:__insert_with_default_scheduled_at) { |args, *| inserted << args }
    value = described_class.new(client: client, config: config, driver: driver, periodic_jobs: periodic_jobs, stuck_job_outcome: nil)
    fails = false
    schedule = ->(now) { fails ? raise(NotImplementedError, "no schedule") : now + 60 }
    broken = River::PeriodicJob.new(run_on_start: true, schedule: schedule) { :never }
    hourly = River::PeriodicInterval.new(3_600)
    periodic_jobs.add_many([broken, *[-> { raise NotImplementedError, "no job" }, -> { :healthy }].map { |constructor|
      River::PeriodicJob.new(run_on_start: true, schedule: hourly, &constructor)
    }])
    fails = true
    value.send(:insert_periodic_jobs, maintenance_term, Time.now.utc + 1)
    expect(inserted).to eq([:healthy])
    expect(output.string).to include("no schedule", "no job")
  end

  it "can start again after it stopped" do
    2.times do
      maintenance.start
      expect(maintenance).to be_healthy
      wait_for_call(:leader_acquire)
      maintenance.stop
      maintenance.join
    end
  end

  it "stops in the middle of a batch's rescue decisions" do
    job = Struct.new(:id, :attempt).new(1, 1)
    term = maintenance_term
    value = described_class.new(client: nil, config: config, driver: driver, periodic_jobs: periodic_jobs,
      stuck_job_outcome: ->(*) {
        term.stop
        ["discarded", nil]
      })
    driver.on(:job_get_stuck) { |**| [[1, 2], [job, job]] }
    value.send(:rescue_stuck_jobs, term)
    expect(driver.calls.size).to eq(1)
  end

  it "rescues other jobs when deciding about one fails" do
    job = Struct.new(:id, :attempt)
    value = described_class.new(client: nil, config: config, driver: driver, periodic_jobs: periodic_jobs,
      stuck_job_outcome: ->(job, _error, _now) {
        raise NotImplementedError, "undecided" if job.id == 1

        job.id = nil
        ["discarded", nil]
      })
    driver.on(:job_get_stuck) { |**| [[1, 2], [job.new(1, 1), job.new(2, 1)]] }
    rescued = nil
    driver.on(:job_rescue_many) { |rescues, **| rescued = rescues.map { |entry| entry.fetch(:id) } }
    value.send(:rescue_stuck_jobs, maintenance_term)
    expect(rescued).to eq([2])
    expect(output.string).to include("can't rescue stuck job 1", "undecided")
  end

  it "checks for stuck jobs until none are left, in smaller batches after timeouts" do
    maintenance_constants(BATCH_PAUSE: 0.0..0.0)
    batches = []
    timeouts = 3
    driver.on(:job_get_stuck) do |after_id:, horizon:, max:|
      raise River::Driver::StatementTimeoutError if (timeouts -= 1) >= 0

      batches << [after_id, max, horizon]
      [(after_id + 1..[after_id + max, 2_500].min).to_a, []]
    end
    3.times { expect { maintenance.send(:rescue_stuck_jobs, maintenance_term) }.to raise_error(River::Driver::StatementTimeoutError) }
    maintenance.send(:rescue_stuck_jobs, maintenance_term)
    expect(batches).to match([0, 1_000, 2_000].map { |id| [id, 1_000, be_within(5).of(Time.now.utc - 3_600)] })
  end

  it "also rescues smaller batches when storing what happens to stuck jobs times out" do
    searches = 0
    driver.on(:job_get_stuck) do |**|
      raise River::Driver::StatementTimeoutError if (searches += 1) == 1

      [[1], [Struct.new(:id, :attempt).new(1, 1)]]
    end
    driver.on(:job_rescue_many) { |*, **| raise River::Driver::StatementTimeoutError }
    batch_size = maintenance.instance_variable_get(:@batch_sizes).fetch(:job_rescuer)
    3.times do
      expect(batch_size.current).to eq(10_000)
      expect { maintenance.send(:rescue_stuck_jobs, maintenance_term) }.to raise_error(River::Driver::StatementTimeoutError)
    end
    expect(batch_size.current).to eq(1_000)
  end

  it "schedules smaller batches of jobs after timeouts" do
    batches = []
    driver.on(:job_schedule) do |max:, **|
      batches << max
      raise River::Driver::StatementTimeoutError if batches.length <= 3

      0
    end
    3.times { expect { maintenance.send(:schedule_jobs, maintenance_term) }.to raise_error(River::Driver::StatementTimeoutError) }
    maintenance.send(:schedule_jobs, maintenance_term)
    expect(batches).to eq([10_000, 10_000, 10_000, 1_000])
  end

  it "stops between batches when its term ends" do
    term = maintenance_term
    driver.on(:job_delete_finalized) { |max:, **|
      term.stop
      max
    }
    maintenance.send(:clean_jobs, term)
    expect(driver.calls.size).to eq(1)
  end

  context "with a periodic job whose schedule fails" do
    let(:failures) { [true] }
    let(:periodic_jobs) do
      schedule = ->(now) { failures.shift ? raise("bad schedule") : now + 3_600 }
      River::PeriodicJobBundle.new([River::PeriodicJob.new(run_on_start: true, schedule: schedule) { driver.calls << :constructed && nil }], wake: -> {})
    end

    it "tries it again soon" do
      maintenance_constants(RETRY_INTERVAL: 0.01)
      maintenance.start
      wait_for_call(:constructed)
      expect(output.string).to include("River periodic job schedule failed", "bad schedule")
    end

    it "doesn't delay another that's due sooner" do
      times = [3_600, 0.05]
      periodic_jobs.add(River::PeriodicJob.new(schedule: ->(now) { now + (times.shift || 3_600) }) { driver.calls << :healthy && nil })
      failures.concat([true] * 10)
      started_at = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      maintenance.start
      wait_for_call(:healthy)
      expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started_at).to be < 4
      expect(output.string.scan("River periodic job schedule failed").length).to eq(1)
    end
  end

  it "inserts periodic jobs that are added later" do
    add = ->(name) do
      periodic_jobs.add(River::PeriodicJob.new(run_on_start: true, schedule: River::PeriodicInterval.new(60)) { driver.calls << name && nil })
    end
    add.call(:first)
    maintenance.start
    wait_for_call(:first)
    add.call(:later)
    maintenance.periodic_jobs_changed
    wait_for_call(:later)
  end

  describe "rebuilding indexes" do
    # Has indexes "one" and "two", whose rebuilds call the blocks given for them.
    class FakeIndexes # standard:disable Lint/ConstantDefinitionInBlock
      attr_reader :calls, :leftovers

      def initialize(**rebuilds)
        @calls = []
        @leftovers = {}
        @rebuilds = rebuilds
      end

      def close = @calls << [:close]

      def drop(name) = @calls << [:drop, name]

      def existing(names) = names & %w[one two]

      def rebuild(name, timeout:)
        @calls << [:rebuild, name, timeout, yield]
        @rebuilds[name.to_sym]&.call
      end

      def unfinished(name) = @leftovers.fetch(name, [])
    end

    let(:options) { {reindexer_index_names: %w[missing one two], reindexer_timeout: 30} }

    def rebuild_indexes(indexes, term = maintenance_term)
      driver.define_singleton_method(:indexes) { indexes }
      maintenance.send(:rebuild_indexes, term)
    end

    it "warns about missing ones and continues after a failure" do
      indexes = FakeIndexes.new(one: -> { raise River::Driver::StatementTimeoutError, "too slow" })
      rebuild_indexes(indexes)
      expect(indexes.calls).to eq([[:rebuild, "one", 30.0, true], [:rebuild, "two", 30.0, true], [:close]])
      expect(output.string).to include("indexes that don't exist", "missing", "couldn't rebuild index one", "too slow", "rebuilt index two")
    end

    it "skips an index with an unfinished copy" do
      indexes = FakeIndexes.new
      indexes.leftovers["one"] = ["one_ccnew"]
      rebuild_indexes(indexes)
      expect(indexes.calls).to eq([[:rebuild, "two", 30.0, true], [:close]])
      expect(output.string).to include("doesn't rebuild index one", "one_ccnew")
    end

    it "drops the unfinished copy of a rebuild that the end of its term stopped" do
      term = maintenance_term
      indexes = nil
      indexes = FakeIndexes.new(one: -> {
        indexes.leftovers["one"] = ["one_ccnew"]
        term.stop
        raise "cancelled"
      })
      rebuild_indexes(indexes, term)
      expect(indexes.calls).to eq([[:rebuild, "one", 30.0, true], [:drop, "one_ccnew"], [:close]])
      expect(output.string).not_to include("ERROR")
    end

    context "with a schedule" do
      let(:times) { [] }
      let(:options) do
        queue = times
        schedule = Object.new
        schedule.define_singleton_method(:next) do |time|
          queue << time
          (queue.length <= 2) ? time + 0.01 : time + 3_600
        end
        {reindexer_index_names: ["one"], reindexer_schedule: schedule}
      end

      it "runs at the scheduled times, each found from the one before" do
        runs = Queue.new
        indexes = FakeIndexes.new(one: -> { runs << true })
        driver.define_singleton_method(:indexes) { indexes }
        maintenance.start
        2.times { expect(runs.pop(timeout: 5)).to be true }
        Thread.pass until times.length == 3
        expect(times.each_cons(2).map { |first, second| second - first }).to all(be_within(0.0001).of(0.01))
        expect(output.string).not_to include("WARN")
      end

      it "stops with its term even if its next run is overdue" do
        term = maintenance_term
        indexes = FakeIndexes.new(one: -> { term.stop })
        driver.define_singleton_method(:indexes) { indexes }
        config.reindexer_schedule.define_singleton_method(:next) { |time| time + 0.0001 }
        Timeout.timeout(5) { maintenance.send(:rebuild_indexes_on_schedule, term) }
        expect(indexes.calls.map(&:first)).to eq([:rebuild, :close])
      end
    end
  end
end

%i[active_record sequel].each do |adapter|
  %i[postgres sqlite].each do |database|
    RSpec.describe "River maintenance #{adapter} with #{database}", database: database do
      around do |example|
        ClientTestDatabase.public_send(:"with_#{adapter}", database) do |driver|
          @driver = driver
          example.run
        end
      end

      it_behaves_like "maintenance"
      it_behaves_like "Postgres maintenance" if database == :postgres
      it_behaves_like "SQLite maintenance" if database == :sqlite
    end
  end
end
