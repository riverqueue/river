# frozen_string_literal: true

require "spec_helper"
require "stringio"

RSpec.describe River::ClientRuntime do
  it "leaves startup retryable when capability detection fails before any workers start" do
    attempts = 0
    driver = Object.new
    driver.define_singleton_method(:init_driver) do
      attempts += 1
      raise "detection failed" if attempts == 1
    end
    value = runtime(driver: driver)

    expect { value.start }.to raise_error("detection failed")
    expect(value).not_to be_started
    expect(value).to be_stopped
    expect(value.start).to equal(value)
    value.stop
  end

  # Doesn't limit how long statements take.
  def unlimited_driver
    Object.new.tap do |driver|
      driver.define_singleton_method(:with_statement_limit) { |_timeout, _term = nil, &block| block.call }
    end
  end

  def row(id: 1, metadata: {}, max_attempts: 1)
    River::JobRow.new(
      id: id,
      args: {},
      attempt: 1,
      created_at: Time.now.utc,
      kind: "branch_worker",
      max_attempts: max_attempts,
      metadata: metadata,
      priority: 1,
      queue: "branch",
      scheduled_at: Time.now.utc,
      state: River::JOB_STATE_RUNNING
    )
  end

  def config(worker: Object.new, queues: {})
    River::Config.new(
      id: "branch-runtime",
      logger: Logger.new(StringIO.new),
      queues: queues,
      workers: River::Workers.new.add("branch_worker", worker)
    )
  end

  def runtime(driver: Object.new, worker: Object.new, queues: {})
    described_class.new(Object.new, driver, config(queues: queues, worker: worker))
  end

  def execute(runtime, value)
    runtime.instance_variable_set(
      :@running,
      Thread.current => {queue: value.queue, thread: Thread.current, working: false}
    )
    runtime.send(:execute, value)
  end

  describe "event timings" do
    it "counts finalization hooks as completion time" do
      clock = 100.0
      worker = Object.new
      worker.define_singleton_method(:work) { |_job| clock += 2 }
      plugin = Object.new
      plugin.define_singleton_method(:job_finalize) { |_job, _state| clock += 3 }
      updated = row
      driver = Object.new
      driver.define_singleton_method(:job_get_cancelled_ids) { |_ids| [] }
      driver.define_singleton_method(:job_complete) do |**|
        clock += 4
        updated.state = "completed"
        updated
      end
      value = described_class.new(Object.new, driver, config(worker: worker).with(plugins: [plugin]))
      value.define_singleton_method(:monotonic_now) { clock }
      subscription = value.subscribe([:job_completed])

      execute(value, updated)

      expect(subscription.pop(true).stats).to have_attributes(complete_duration: 7.0, run_duration: 2.0)
    end

    [
      [nil, :job_completed],
      [River::JobCancelError.new, :job_cancelled],
      [River::ClientRuntime::Interrupted.new, :job_interrupted],
      [River::JobSnoozeError.new(10), :job_snoozed],
      [RuntimeError.new("failed"), :job_failed]
    ].each do |error, event_kind|
      it "separates worker and completion durations for #{event_kind}" do
        clock = 100.0
        worker = Object.new
        worker.define_singleton_method(:work) do |_job|
          clock += 2
          raise error if error
        end
        updated = row(max_attempts: 25)
        updated.scheduled_at = Time.now.utc - 60
        driver = Object.new
        driver.define_singleton_method(:job_complete) do |**|
          clock += 3
          updated.state = "completed"
          updated
        end
        driver.define_singleton_method(:job_set_state_if_running) do |**params|
          clock += 3
          updated.scheduled_at = params[:scheduled_at] if params[:scheduled_at]
          updated.state = params.fetch(:state)
          updated
        end
        value = runtime(driver: driver, worker: worker)
        value.define_singleton_method(:monotonic_now) { clock }
        subscription = value.subscribe([event_kind])

        execute(value, updated)

        expect(subscription.pop(true).stats).to have_attributes(
          complete_duration: 3.0, queue_wait_duration: be_within(1).of(60), run_duration: 2.0
        )
      end
    end

    [nil, RuntimeError.new("failed")].each do |error|
      it "measures finalization of externally claimed jobs with error #{error.inspect}" do
        clock = 100.0
        updated = row
        updated.scheduled_at = Time.now.utc - 60
        driver = Object.new
        driver.define_singleton_method(:job_complete) do |**|
          clock += 3
          updated.state = "completed"
          updated
        end
        driver.define_singleton_method(:job_set_state_if_running) do |**params|
          clock += 3
          updated.state = params.fetch(:state)
          updated
        end
        value = runtime(driver: driver)
        value.define_singleton_method(:monotonic_now) { clock }
        subscription = value.subscribe([error ? :job_failed : :job_completed])

        value.finish_claimed(updated, error)

        expect(subscription.pop(true).stats).to have_attributes(
          complete_duration: 3.0, queue_wait_duration: be_within(1).of(60), run_duration: 0.0
        )
      end
    end
  end

  it "detects dead runtime threads, excluding intentionally removed or stopped producers" do
    value = runtime
    thread = Object.new
    alive = true
    thread.define_singleton_method(:alive?) { alive }
    value.instance_variable_set(:@producer_threads, {"branch" => thread})
    expect(value.healthy?).to be true
    alive = false
    expect(value.healthy?).to be false
    value.instance_variable_set(:@removed_queues, {"branch" => true})
    expect(value.healthy?).to be true
    value.instance_variable_get(:@maintenance).instance_variable_set(:@thread, thread)
    expect(value.healthy?).to be false
    alive = true
    expect(value.healthy?).to be true
    alive = false
    value.instance_variable_set(:@stop_requested, true)
    expect(value.healthy?).to be true
  end

  it "interrupts only working attempts through the client runner extension" do
    value = runtime
    errors = []
    thread = Object.new
    thread.define_singleton_method(:raise) { |error| errors << error }
    value.instance_variable_set(:@running, {1 => {thread: thread, working: true}, 2 => {thread: thread, working: false}})
    client = River::Client.new(Object.new)
    client.instance_variable_set(:@runtime, value)
    client.__interrupt_workers
    expect(errors).to eq([River::ClientRuntime::Interrupted])
    expect(client.__runtime_healthy?).to be true
  end

  [true, false].each do |retry_error|
    it "honors worker retry? returning #{retry_error}" do
      worker = Object.new
      worker.define_singleton_method(:retry?) { |_job, _error| retry_error }
      worker.define_singleton_method(:next_retry) { |_job, _error| Time.now.utc + 60 }
      updates = []
      driver = Object.new
      driver.define_singleton_method(:job_set_state_if_running) { |**params|
        updates << params
        nil
      }

      value = row(max_attempts: 25)
      timing = described_class::JobTiming.new(Time.now.utc, 0.0, value.scheduled_at)
      runtime(driver: driver, worker: worker).send(:finish_failed, value,
        River::Job.new(Object.new, value), RuntimeError.new("failed"), timing, worker: worker)

      expect(updates.last[:state]).to eq(retry_error ? River::JOB_STATE_RETRYABLE : River::JOB_STATE_DISCARDED)
    end
  end

  it "does not publish completion when an externally claimed job lost its running state" do
    driver = Object.new
    driver.define_singleton_method(:job_complete) { |**| nil }

    expect(runtime(driver: driver).finish_claimed(row)).to be_nil
  end

  it "rejects dynamic periodic registration when leader election is disabled" do
    value = described_class.new(Object.new, Object.new, config.with(leader_election_disabled: true))
    periodic = River::PeriodicJob.new(schedule: River::PeriodicInterval.new(60)) {}
    value.start

    expect { value.periodic_jobs.add(periodic) }.to raise_error(ArgumentError, "periodic jobs require leader election")
    expect(value.periodic_jobs).to be_empty
    expect(value.periodic_jobs.add_many([])).to eq([])
  ensure
    value&.stop
  end

  it "keeps one maintenance thread when periodic jobs are added to a running client" do
    driver = unlimited_driver
    elections = Queue.new
    driver.define_singleton_method(:leader_acquire) { |_id, **|
      elections << Thread.current
      nil
    }
    value = runtime(driver: driver)
    value.define_singleton_method(:start_cancellation_polling) {}
    value.start
    periodic = River::PeriodicJob.new(schedule: River::PeriodicInterval.new(60)) {}
    value.periodic_jobs.add(periodic)
    thread = elections.pop(timeout: 3)

    value.periodic_jobs.add(periodic)

    expect(value.instance_variable_get(:@maintenance).instance_variable_get(:@thread)).to be(thread)
    value.stop
    expect(elections).to be_empty
    expect(thread).not_to be_alive
  ensure
    value&.stop
  end

  it "starts a producer and maintenance when adding a queue to a running client" do
    value = runtime
    calls = []
    value.instance_variable_set(:@started, true)
    value.instance_variable_set(:@stop_requested, false)
    value.define_singleton_method(:start_producer) { |name, queue_config| calls << [:producer, name, queue_config] }
    value.define_singleton_method(:start_maintenance) { calls << [:maintenance] }

    queue_config = value.queue_add("dynamic", 2)

    expect(calls).to eq([[:producer, "dynamic", queue_config], [:maintenance]])
  end

  it "allows retrying a queue addition after its database setup fails" do
    driver = Object.new
    attempts = 0
    driver.define_singleton_method(:queue_upsert) do |_name|
      attempts += 1
      raise "queue setup failed" if attempts == 1
    end
    value = runtime(driver: driver)
    value.instance_variable_set(:@started, true)
    value.define_singleton_method(:producer_loop) { |*_args| }
    value.define_singleton_method(:start_maintenance) {}

    expect { value.queue_add("dynamic", 1) }.to raise_error("queue setup failed")
    expect { value.queue_add("dynamic", 1) }.not_to raise_error
    expect(value.queue_remove("dynamic")).to be true
  end

  it "does not launch services after a stop during database setup" do
    driver = Object.new
    value = runtime(driver: driver, queues: {branch: 1})
    driver.define_singleton_method(:queue_upsert) { |_| value.stop }
    driver.define_singleton_method(:leader_release) { |_| }
    value.define_singleton_method(:producer_loop) { |*_args| }
    value.define_singleton_method(:maintenance_loop) {}

    value.start

    expect(value).to be_stopped
    expect(value.instance_variable_get(:@threads)).to be_empty
  end

  [:started, :replaced].each do |change|
    it "preserves a queue #{change} concurrently with a failed addition" do
      driver = Object.new
      value = runtime(driver: driver)
      value.instance_variable_set(:@started, true)
      value.define_singleton_method(:producer_loop) { |*_args| }
      value.define_singleton_method(:start_maintenance) {}
      queue_config = River::QueueConfig.new(max_workers: 1)
      attempts = 0
      driver.define_singleton_method(:queue_upsert) do |name|
        attempts += 1
        if attempts == 1
          if change == :started
            value.send(:start_producer, name, queue_config)
          else
            value.queue_remove(name)
            value.queue_add(name, 2)
          end
          raise "original setup failed"
        end
      end

      expect { value.queue_add("dynamic", queue_config) }.to raise_error("original setup failed")
      expect(value.queue_remove("dynamic")).to be true
    end
  end

  it "does not launch a producer for a queue removed during database setup" do
    driver = Object.new
    value = runtime(driver: driver, queues: {branch: 1})
    driver.define_singleton_method(:queue_upsert) { |_| value.queue_remove("branch") }
    value.define_singleton_method(:start_cancellation_polling) {}
    value.define_singleton_method(:producer_loop) { |*_args| }

    value.start

    expect(value.instance_variable_get(:@threads)).to be_empty
  end

  it "allows queue changes during startup without launching a producer twice" do
    driver = Object.new
    value = runtime(driver: driver, queues: {branch: 1})
    driver.define_singleton_method(:queue_upsert) do |name|
      value.queue_add("dynamic", 1) if name == "branch"
      Struct.new(:name, :paused_at).new(name, nil)
    end
    value.define_singleton_method(:start_cancellation_polling) {}
    value.define_singleton_method(:producer_loop) { |*_args| }
    value.define_singleton_method(:start_maintenance) {}

    value.start
    value.send(:start_producer, "dynamic", River::QueueConfig.new(max_workers: 1))
    expect(value.instance_variable_get(:@threads).length).to eq(2)
    value.queue_remove("branch")
    value.queue_remove("dynamic")
  end

  it "joins only work belonging to a queue as it is removed" do
    value = runtime(queues: {keep: 1, remove: 1})
    joins = []
    producer = Object.new
    producer.define_singleton_method(:join) { joins << :producer }
    removed_worker = Object.new
    removed_worker.define_singleton_method(:join) { joins << :removed_worker }
    kept_worker = Object.new
    kept_worker.define_singleton_method(:join) { joins << :kept_worker }
    value.instance_variable_set(:@producer_threads, {"remove" => producer})
    value.instance_variable_set(
      :@running,
      {
        1 => {queue: "remove", thread: removed_worker, working: true},
        2 => {queue: "keep", thread: kept_worker, working: true}
      }
    )

    expect(value.queue_remove("remove")).to be true
    expect(joins).to eq([:producer, :removed_worker])
  end

  it "rejects blocking lifecycle calls from a producer before requesting shutdown" do
    value = runtime(queues: {branch: 1})
    value.instance_variable_set(:@stopped, false)
    value.instance_variable_set(:@producer_threads, {"branch" => Thread.current})
    value.instance_variable_set(:@threads, [Thread.current])

    expect { value.queue_remove("branch") }.to raise_error(ThreadError, /own worker or producer/)
    expect { value.stop }.to raise_error(ThreadError, /wait: false/)
    expect(value.send(:queue_stopping?, "branch")).to be_falsey
  end

  it "handles a temporarily failing producer and retries until stopped" do
    driver = Object.new
    attempts = 0
    driver.define_singleton_method(:queue_get) do |_queue|
      attempts += 1
      raise "temporary producer failure"
    end
    value = runtime(driver: driver)
    value.define_singleton_method(:wait) { |_duration| @stop_requested = true if attempts == 2 }

    expect { value.send(:producer_loop, "branch", River::QueueConfig.new(max_workers: 1)) }.not_to raise_error
    expect(attempts).to eq(2)
  end

  it "does not retry a failed producer after its queue stops" do
    driver = Object.new
    attempts = 0
    driver.define_singleton_method(:queue_get) do |_queue|
      attempts += 1
      raise "terminal producer failure"
    end
    value = runtime(driver: driver)
    value.define_singleton_method(:wait) { |_duration| @stop_requested = true }

    expect { value.send(:producer_loop, "branch", River::QueueConfig.new(max_workers: 1)) }.not_to raise_error
    expect(attempts).to eq(1)
  end

  it "can poll a queue before its persisted queue row is visible" do
    driver = Object.new
    driver.define_singleton_method(:queue_get) { |_queue| nil }
    driver.define_singleton_method(:queue_upsert) { |_queue| nil }
    fetched = false
    driver.define_singleton_method(:job_get_available) do |**|
      fetched = true
      []
    end
    value = runtime(driver: driver)
    value.define_singleton_method(:wait_for_queue) { |_queue, _duration, _generation| @stop_requested = true }

    value.send(:producer_loop, "branch", River::QueueConfig.new(max_workers: 1))

    expect(fetched).to be true
  end

  it "wakes to show that its queue is in use, even if it's rarely polled" do
    driver = Object.new
    driver.define_singleton_method(:queue_get) { |_queue| nil }
    value = runtime(driver: driver)
    waits = []
    condition = Object.new
    condition.define_singleton_method(:wait) do |_mutex, duration|
      waits << duration
      value.instance_variable_set(:@stop_requested, true)
    end
    value.instance_variable_set(:@condition, condition)

    value.send(:wait_for_queue, "branch", 3_600, 0)

    expect(waits).to match([be_between(1, 600)])
  end

  it "honors fetch cooldown even when inserts or completions wake the producer early" do
    now = 100.0
    fetched_at = []
    waits = []
    limits = []
    job = row
    driver = Object.new
    driver.define_singleton_method(:queue_get) { |_| nil }
    driver.define_singleton_method(:queue_upsert) { |_| nil }
    driver.define_singleton_method(:job_get_available) do |max:, **|
      limits << max
      fetched_at << now
      [job]
    end
    value = runtime(driver: driver)
    value.define_singleton_method(:monotonic_now) { now }
    value.define_singleton_method(:launch) do |launched, _session|
      if fetched_at.length == 1
        @running[launched.id] = {queue: "branch"}
      else
        @stop_requested = true
      end
    end
    value.define_singleton_method(:wait) do |duration|
      @running.clear # The first job finishes during the cooldown.
      waits << duration
      now += (waits.length == 1) ? 0.25 : duration
    end

    value.send(:producer_loop, "branch", River::QueueConfig.new(max_workers: 2, fetch_cooldown: 1, fetch_poll_interval: 1))

    expect(fetched_at).to eq([100.0, 101.0])
    expect(limits).to eq([2, 2])
    expect(waits).to eq([1.0, 0.75])
  end

  it "still waits for cooldown if a full queue frees a slot while checking for a pause" do
    now = 100.0
    fetched_at = []
    job = row
    driver = Object.new
    value = runtime(driver: driver, queues: {"branch" => 1})
    driver.define_singleton_method(:queue_get) do |queue|
      if fetched_at.length == 1
        value.instance_variable_get(:@running).clear
        value.send(:wake_queue, queue)
      end
      nil
    end
    driver.define_singleton_method(:queue_upsert) { |_| nil }
    driver.define_singleton_method(:job_get_available) do |**|
      fetched_at << now
      [job]
    end
    value.define_singleton_method(:monotonic_now) { now }
    value.define_singleton_method(:wait) { |duration| now += duration }
    value.define_singleton_method(:launch) do |launched, _session|
      if fetched_at.length == 1
        @running[launched.id] = {queue: "branch"}
        refresh_queues("branch") # As a pause's notification does.
      else
        @stop_requested = true
      end
    end

    value.send(:producer_loop, "branch", River::QueueConfig.new(max_workers: 1, fetch_cooldown: 1, fetch_poll_interval: 1))

    expect(fetched_at).to eq([100.0, 101.0])
  end

  it "stops a producer woken during its fetch cooldown without another fetch" do
    now = 100.0
    fetched_at = []
    job = row
    driver = Object.new
    driver.define_singleton_method(:queue_get) { |_| nil }
    driver.define_singleton_method(:queue_upsert) { |_| nil }
    driver.define_singleton_method(:job_get_available) do |**|
      fetched_at << now
      [job]
    end
    value = runtime(driver: driver)
    value.define_singleton_method(:monotonic_now) { now }
    value.define_singleton_method(:launch) { |_, _session| }
    value.define_singleton_method(:wait) { |_| @stop_requested = true }

    value.send(:producer_loop, "branch", River::QueueConfig.new(max_workers: 1, fetch_cooldown: 1, fetch_poll_interval: 1))

    expect(fetched_at).to eq([100.0])
  end

  it "waits for active jobs when shutdown interrupts the fetch cooldown" do
    fetched = 0
    job = row
    driver = Object.new
    driver.define_singleton_method(:queue_get) { |_| nil }
    driver.define_singleton_method(:queue_upsert) { |_| nil }
    driver.define_singleton_method(:job_get_available) { |**|
      fetched += 1
      [job]
    }
    value = runtime(driver: driver)
    waited = 0
    value.define_singleton_method(:monotonic_now) { 100.0 }
    value.define_singleton_method(:launch) do |job, _session|
      track_attempt(Thread.current, job)[:working] = true
    end
    value.define_singleton_method(:wait) { |_| @stop_requested = true }
    value.define_singleton_method(:wait_for_running_jobs) do |_, _|
      waited += 1
      @running.clear
    end

    value.send(:producer_loop, "branch", River::QueueConfig.new(max_workers: 2, fetch_cooldown: 1, fetch_poll_interval: 1))

    expect(fetched).to eq(1)
    expect(waited).to eq(1)
  end

  it "waits for active jobs when a fetch fails as shutdown begins" do
    driver = Object.new
    value = runtime(driver: driver)
    driver.define_singleton_method(:queue_get) { |_| nil }
    driver.define_singleton_method(:job_get_available) do |**|
      value.instance_variable_set(:@stop_requested, true)
      raise "fetch failed"
    end
    value.instance_variable_set(:@running, 1 => {queue: "branch", thread: Thread.current, working: true})
    waited = 0
    value.define_singleton_method(:wait_for_running_jobs) do |_, _|
      waited += 1
      @running.clear if waited == 2
    end

    value.send(:producer_loop, "branch", River::QueueConfig.new(max_workers: 2, fetch_cooldown: 1, fetch_poll_interval: 1))

    expect(waited).to eq(2)
  end

  it "rechecks queue pause state after waiting for its fetch cooldown" do
    now = 100.0
    paused_at = nil
    fetched_at = []
    job = row
    driver = Object.new
    driver.define_singleton_method(:queue_get) { |_| Struct.new(:name, :paused_at).new("branch", paused_at) }
    driver.define_singleton_method(:job_get_available) do |**|
      fetched_at << now
      [job]
    end
    value = runtime(driver: driver)
    value.define_singleton_method(:monotonic_now) { now }
    value.define_singleton_method(:launch) { |_, _session| @stop_requested = true if fetched_at.length == 2 }
    value.define_singleton_method(:wait) do |duration|
      @stop_requested = true if paused_at
      paused_at = Time.now.utc
      refresh_queues("branch") # As a pause's notification does.
      now += duration
    end

    value.define_singleton_method(:wait_for_queue) { |_, duration, _| wait(duration) }

    value.send(:producer_loop, "branch", River::QueueConfig.new(max_workers: 1, fetch_cooldown: 1, fetch_poll_interval: 1))

    expect(fetched_at).to eq([100.0])
  end

  it "passes the scheduled occurrence to periodic insertion even when a pass is late" do
    occurrence = nil
    periodic = River::PeriodicJob.new(schedule: ->(time) {
      following = time + 60
      occurrence ||= following
      following
    }) { :args }
    observed = []
    client = Object.new
    client.define_singleton_method(:insert) { |_args, insert_opts:| observed << insert_opts.scheduled_at }
    client.define_singleton_method(:__insert_with_default_scheduled_at) { |_args, _opts, fallback| observed << fallback }
    value = described_class.new(client, unlimited_driver, config.with(periodic_jobs: [periodic]))

    insert_periodic_jobs(value, occurrence + 3_600)

    expect(observed).to eq([occurrence])
  end

  it "logs and isolates a periodic constructor failure" do
    output = StringIO.new
    periodic = River::PeriodicJob.new(
      constructor: -> { raise "periodic failed" },
      run_on_start: true,
      schedule: River::PeriodicInterval.new(60)
    )
    runtime_config = config.with(logger: Logger.new(output), periodic_jobs: [periodic])
    value = described_class.new(Object.new, Object.new, runtime_config)

    expect { insert_periodic_jobs(value) }.not_to raise_error
    expect(output.string).to include("River periodic job failed to insert", "periodic failed")
  end

  it "logs a broken periodic schedule and still inserts healthy jobs" do
    output = StringIO.new
    broken = River::PeriodicJob.new(schedule: ->(_) { raise "bad schedule" }, run_on_start: true) {}
    good = River::PeriodicJob.new(schedule: River::PeriodicInterval.new(60), run_on_start: true) { :args }
    inserted = []
    client = Object.new
    client.define_singleton_method(:__insert_with_default_scheduled_at) { |args, _options, _scheduled_at| inserted << args }
    value = described_class.new(client, unlimited_driver, config.with(logger: Logger.new(output), periodic_jobs: [broken, good]))

    insert_periodic_jobs(value)

    expect(inserted).to eq([:args])
    expect(output.string).to include("River periodic job schedule failed", "bad schedule")
  end

  it "handles a job deleted after successful work" do
    worker = Class.new {
      def work(_job)
      end
    }

    driver = Object.new
    driver.define_singleton_method(:job_complete) { |**| nil }
    driver.define_singleton_method(:job_set_state_if_running) { |**| nil }
    value = runtime(driver: driver, worker: worker)

    expect { execute(value, row) }.not_to raise_error
  end

  it "stores output when a finalization hook can't delete a job that stopped running" do
    worker = Object.new
    worker.define_singleton_method(:work) { |job| job.output = "late output" }
    plugin = Object.new
    plugin.define_singleton_method(:job_finalize) { |_job, _state| :delete }
    driver = Object.new
    driver.define_singleton_method(:job_get_cancelled_ids) { |_ids| [] }
    driver.define_singleton_method(:job_delete_if_running) { |_id, expected_job:| false }
    merged = []
    driver.define_singleton_method(:job_metadata_merge_for_attempt) { |job, metadata| merged << [job.id, metadata] }
    value = described_class.new(Object.new, driver, config(worker: worker).with(plugins: [plugin]))

    execute(value, row)

    expect(merged).to eq([[1, {"output" => "late output"}]])
  end

  it "uses the completion operation without fetching a full job" do
    worker = Class.new {
      def work(_job)
      end
    }

    driver = Object.new
    checked = []
    driver.define_singleton_method(:job_complete) { |**params|
      checked << params[:id]
      nil
    }
    driver.define_singleton_method(:job_set_state_if_running) { |**| nil }
    value = runtime(driver: driver, worker: worker)

    expect(execute(value, row)).to eq([:completed, nil])
    expect(checked).to eq([1])
  end

  it "handles an interrupt after another actor has already transitioned the job" do
    worker = Class.new { def work(_job) = raise(River::ClientRuntime::Interrupted) }
    driver = Object.new
    driver.define_singleton_method(:job_set_state_if_running) { |**| nil }
    value = runtime(driver: driver, worker: worker)

    expect { execute(value, row) }.not_to raise_error
  end

  it "handles a snooze after another actor has already transitioned the job" do
    worker = Class.new { def work(_job) = raise(River.job_snooze(10)) }
    driver = Object.new
    driver.define_singleton_method(:job_set_state_if_running) { |**| nil }
    driver.define_singleton_method(:job_metadata_merge_for_attempt) { |_row, _metadata| nil }
    value = runtime(driver: driver, worker: worker)

    expect { execute(value, row) }.not_to raise_error
  end

  it "fails the attempt of a job that can't be built from its row" do
    updates = []
    driver = Object.new
    driver.define_singleton_method(:job_set_state_if_running) { |**params| updates << params && nil }
    value = runtime(driver: driver)
    invalid = row(metadata: nil)
    value.send(:track_attempt, Thread.current, invalid)

    expect(execute(value, invalid)).to match([:discarded, be_a(NoMethodError)])
    expect(updates).to match([include(expected_job: have_attributes(id: invalid.id), state: "discarded")])
    expect(value.instance_variable_get(:@running)).to be_empty
  end

  it "handles a failure after another actor has already transitioned the job" do
    worker = Class.new { def work(_job) = raise("failed") }
    driver = Object.new
    driver.define_singleton_method(:job_set_state_if_running) { |**| nil }
    value = runtime(driver: driver, worker: worker)

    expect { execute(value, row) }.not_to raise_error
  end

  it "checks cancellation in one batch, excluding inactive work" do
    raised = []
    fake_thread = Object.new
    fake_thread.define_singleton_method(:raise) { |error| raised << error }
    checked = []
    driver = Object.new
    driver.define_singleton_method(:job_get_cancelled_ids) { |ids|
      checked << ids
      [3]
    }
    value = runtime(driver: driver)
    value.instance_variable_set(
      :@latest_attempts,
      {
        1 => {queue: "other", thread: Object.new, working: true},
        2 => {queue: "branch", thread: fake_thread, working: false},
        3 => {queue: "branch", thread: fake_thread, working: true}
      }
    )

    value.send(:check_remote_cancellations)

    expect(raised).to eq([River::JobCancelError])
    expect(checked).to eq([[1, 3]])
  end

  it "interrupts an attempt only once, however often its cancellation is noticed" do
    raised = []
    threads = %i[first second].to_h do |name|
      [name, Object.new.tap { |thread| thread.define_singleton_method(:raise) { |error| raised << [name, error] } }]
    end
    driver = Object.new
    driver.define_singleton_method(:job_get_cancelled_ids) { |ids| ids }
    value = runtime(driver: driver)
    job = row
    notification = JSON.generate(action: "cancel", job_id: job.id, queue: job.queue)
    threads.each_value do |thread|
      value.send(:track_attempt, thread, job)[:working] = true
      value.send(:check_remote_cancellations)
      value.send(:receive_notification, "river_control", notification)
      value.send(:check_remote_cancellations)
    end

    expect(raised).to eq(threads.keys.map { |name| [name, River::JobCancelError] })
  end

  it "interrupts neither a job that finished during the cancellation check nor its newer attempt" do
    raised = []
    checked_thread, newer_thread = [:checked, :newer].map do |name|
      Object.new.tap { |thread| thread.define_singleton_method(:raise) { |_error| raised << name } }
    end
    driver = Object.new
    value = runtime(driver: driver)
    job = row
    checked = value.send(:track_attempt, checked_thread, job)
    checked[:working] = true
    driver.define_singleton_method(:job_get_cancelled_ids) do |ids|
      checked[:working] = false
      value.send(:track_attempt, newer_thread, job)[:working] = true
      ids
    end

    value.send(:check_remote_cancellations)

    expect(raised).to be_empty
  end

  it "checks for cancellations often only while notifications don't arrive, and once after they do" do
    checks = Queue.new
    driver = Object.new
    value = runtime(driver: driver)
    fail_next = false
    driver.define_singleton_method(:job_get_cancelled_ids) { |_ids|
      session = value.instance_variable_get(:@listening_session)
      checks << session
      if fail_next && session
        fail_next = false
        raise "check failed"
      end
      []
    }
    expect([false, true].map { |listening| value.send(:cancellation_poll_interval, listening: listening) }).to eq([2, 60])
    fallback_interval = 60
    value.define_singleton_method(:cancellation_poll_interval) { |listening:| listening ? fallback_interval : 0.01 }
    value.send(:track_attempt, Thread.current, row)[:working] = true
    value.send(:listening_started)
    thread = Thread.new { value.send(:cancellation_loop) }

    # A job may have begun before listening did.
    sleep 0.1
    expect(checks.size).to eq(1)
    checks.clear

    value.instance_variable_set(:@listening_session, nil)
    Timeout.timeout(3) { 3.times { checks.pop } }

    checks_in_session = ->(session) { Array.new(checks.size) { checks.pop }.count(session) }

    # If it's checking just as the session begins, it checks once more.
    session = value.send(:listening_started)
    sleep 0.1
    expect(checks_in_session.call(session)).to be_between(1, 2)
    sleep 0.1
    expect(checks).to be_empty

    # A failed check is repeated.
    value.instance_variable_set(:@listening_session, nil)
    Timeout.timeout(3) { checks.pop }
    fail_next = true
    session = value.send(:listening_started)
    sleep 0.1
    expect(checks_in_session.call(session)).to be_between(2, 3)
    expect(fail_next).to be(false)
    sleep 0.1
    expect(checks).to be_empty

    # So is one that came too early for a job claimed before the session began.
    value.send(:track_attempt, Thread.current, row)[:listening_session] = session - 1
    value.send(:begin_work)
    sleep 0.1
    expect(checks.size).to eq(1)
    checks.clear

    # The fallback still checks.
    fallback_interval = 0.02
    Timeout.timeout(3) { 2.times { checks.pop } }
  ensure
    value.instance_variable_get(:@running).clear
    value.instance_variable_set(:@stop_requested, true)
    Timeout.timeout(3) { thread&.join }
  end

  it "interrupts work that begins after stop was requested" do
    value = runtime
    value.instance_variable_set(:@stop_requested, true)
    value.instance_variable_set(
      :@running,
      Thread.current => {queue: "branch", thread: Thread.current, working: false}
    )

    expect { value.send(:begin_work) }.to raise_error(River::ClientRuntime::Interrupted)
  end

  it "tolerates work disappearing before its working flag is cleared" do
    value = runtime

    expect(value.send(:finish_work)).to be_nil
  end

  it "does not enter a condition wait once stop is requested" do
    value = runtime
    value.instance_variable_set(:@stop_requested, true)

    expect(value.send(:wait, 0)).to be_nil
  end

  it "waits during shutdown only while the draining queue still has active attempts" do
    waits = []
    condition = Object.new
    condition.define_singleton_method(:wait) { |mutex, duration| waits << [mutex.owned?, duration] }
    value = runtime
    value.instance_variable_set(:@condition, condition)
    value.instance_variable_set(:@stop_requested, true)
    running = {1 => {queue: "branch"}, 2 => {queue: "other"}}
    value.instance_variable_set(:@running, running)

    value.send(:wait_for_running_jobs, "branch", 2)
    running.delete(1)
    value.send(:wait_for_running_jobs, "branch", 2)

    expect(waits).to eq([[true, 2]])
  end
end
