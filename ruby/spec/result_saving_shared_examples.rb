# frozen_string_literal: true

require "sqlite3"
require "stringio"
require "timeout"
require "riverqueue/testing"

# An error that comes from storing an attempt's result isn't the job's own.
RSpec.shared_examples "saving results" do
  let(:saving_output) { StringIO.new }

  # A client whose worker does what the job's `do` argument says.
  def saving_client(actions, queues: {default: 2}, **options)
    worker = Object.new
    worker.define_singleton_method(:work) { |job| actions.fetch(job.args.fetch("do").to_sym).call(job) }
    client = River::Client.new(@driver, config: River::Config.new(
      logger: Logger.new(saving_output), queues: queues, workers: River::Workers.new.add(:saving, worker), **options
    ))
    client.instance_variable_get(:@runtime).define_singleton_method(:save_retry_delay) { |_failures| 0.001 }
    client
  end

  def saving_insert(client, action, **options)
    client.insert(River::JobArgsHash.new(:saving, {do: action}), **options).job
  end

  def saving_event(events) = Timeout.timeout(10) { events.pop }

  def sqlite_error(code)
    SQLite3::Exception.new("code #{code}").tap { |error| error.instance_variable_set(:@code, code) }
  end

  # Fails a driver's method with a lost connection or a locked database for as
  # long as the block returns true.
  def fail_saving(name, &condition)
    busy = sqlite_error(5)
    @driver.define_singleton_method(name) do |*args, **options|
      if condition.call
        raise busy unless runtime_postgres?

        runtime_execute("SELECT pg_terminate_backend(pg_backend_pid())")
      end
      super(*args, **options)
    end
  end

  it "stores a success once the database is available again" do
    failures = 0
    fail_saving(:job_complete) { (failures += 1) <= 4 }
    calls = Queue.new
    client = saving_client({succeed: ->(job) { job.output = "done" }}, error_handler: ->(*) { calls << :error_handler })
    events = client.subscribe(:job_cancelled, :job_completed, :job_failed)
    row = saving_insert(client, :succeed, max_attempts: 1)

    client.start
    event = saving_event(events)

    expect(event).to have_attributes(kind: :job_completed, job: have_attributes(id: row.id, state: "completed"))
    expect(client.job_get(row.id)).to have_attributes(attempt: 1, errors: be_nil.or(be_empty), metadata: include("output" => "done"), state: "completed")
    expect(failures).to eq(5)
    expect(calls).to be_empty
    expect(saving_output.string.scan("couldn't store the result of job #{row.id} and tries again").length).to eq(4)
  ensure
    client&.stop_and_cancel
  end

  it "decides once about a failure that it can't store right away" do
    failures = 0
    fail_saving(:job_set_state_if_running) { (failures += 1) <= 4 }
    calls = Queue.new
    policy = Object.new
    policy.define_singleton_method(:next_retry) do |_job, _error, now:|
      calls << :next_retry
      now + 1_000
    end
    handler = ->(*) do
      calls << :error_handler
      nil
    end
    client = saving_client({fail: ->(_job) { raise "work failed" }}, error_handler: handler, retry_policy: policy)
    events = client.subscribe(:job_failed)
    row = saving_insert(client, :fail)

    client.start
    saving_event(events)

    expect(client.job_get(row.id)).to have_attributes(errors: [have_attributes(error: "work failed")], state: "retryable")
    expect(Array.new(calls.size) { calls.pop }).to eq(%i[error_handler next_retry])
  ensure
    client&.stop_and_cancel
  end

  it "drops a result that the database rejects, without affecting other jobs" do
    unless @driver.send(:runtime_postgres?)
      # SQLite takes the null character that Postgres rejects.
      @driver.send(:runtime_execute, <<~SQL)
        CREATE TRIGGER reject_output BEFORE UPDATE ON river_job WHEN json_extract(new.metadata, '$.output') IS NOT NULL
        BEGIN SELECT raise(ABORT, 'rejected'); END
      SQL
    end
    tries = 0
    @driver.define_singleton_method(:job_complete) do |**options|
      tries += 1 if options.fetch(:metadata).key?("output")
      super(**options)
    end
    worked = Queue.new
    client = saving_client({
      reject: ->(job) {
        job.output = "\u0000"
        worked << true
      },
      succeed: ->(_job) {}
    })
    pauses = []
    client.instance_variable_get(:@runtime).define_singleton_method(:save_retry_delay) { |failures| pauses << failures && 0 }
    events = client.subscribe(:job_completed)
    rejected = saving_insert(client, :reject)
    healthy = saving_insert(client, :succeed)

    client.start
    expect(saving_event(events).job.id).to eq(healthy.id)
    expect(worked.pop(timeout: 10)).to be true
    Timeout.timeout(10) { client.stop }

    expect(tries).to eq(3)
    expect(pauses).to be_empty
    expect(client.job_get(rejected.id)).to have_attributes(errors: be_nil.or(be_empty), state: "running")
    expect(saving_output.string).to include("couldn't store the result of job #{rejected.id}, which stays running until it's rescued")
  ensure
    client&.stop_and_cancel
  end

  it "keeps trying while another transaction holds the job's row for too long" do
    skip "Postgres only" unless @driver.send(:runtime_postgres?)

    client = saving_client({succeed: ->(_job) {}})
    events = client.subscribe(:job_completed)
    tries = Queue.new
    limits = ["statement_timeout", "lock_timeout"].cycle
    @driver.define_singleton_method(:job_complete) do |**options|
      transaction do
        runtime_execute("SET LOCAL #{limits.next} = 20")
        tries << true
        super(**options)
      end
    end
    locked, release = Queue.new, Queue.new
    row = saving_insert(client, :succeed)
    worked = Queue.new
    client.instance_variable_get(:@runtime).define_singleton_method(:finish_work) do |*args|
      super(*args)
      worked << true
      locked.pop
    end
    client.start
    worked.pop(timeout: 10)
    holder = Thread.new do
      @driver.transaction do
        @driver.send(:runtime_execute, "SELECT 1 FROM river_job WHERE id = #{row.id} FOR UPDATE")
        locked << true
        release.pop
      end
    end
    7.times { expect(tries.pop(timeout: 10)).to be true }
    release << true

    expect(saving_event(events).job.id).to eq(row.id)
  ensure
    release&.push(true)
    holder&.join
    client&.stop_and_cancel
  end

  it "ignores a cancellation that's requested when the worker is done" do
    plugin = Object.new
    plugin.define_singleton_method(:job_finalize) { |job, _state| job.client.job_cancel(job.id) && nil }
    client = saving_client({succeed: ->(job) { job.client.job_cancel(job.id) if job.client.config.plugins.empty? }}, queues: {})
    hooked = saving_client({succeed: ->(_job) {}}, plugins: [plugin], queues: {})
    [client, hooked].each do |value|
      result = River::Testing.perform_job(value, saving_insert(value, :succeed).id)
      expect(result).to have_attributes(error: nil, job: have_attributes(metadata: include("cancel_attempted_at"), state: "completed"), outcome: :completed)
    end
  end

  it "stores a failure even if a hook about it raises something other than a StandardError" do
    unimplemented = ->(*, **) { raise NotImplementedError, "not implemented" }
    policy = Object.new
    policy.define_singleton_method(:next_retry, &unimplemented)
    plugin = Object.new
    plugin.define_singleton_method(:job_finalize, &unimplemented)
    client = saving_client({fail: ->(_job) { raise "work failed" }, succeed: ->(_job) {}},
      error_handler: unimplemented, plugins: [plugin], queues: {}, retry_policy: policy)
    client.config.workers[:saving].define_singleton_method(:retry?, &unimplemented)
    jobs = %i[fail succeed].map { |action| River::Testing.perform_job(client, saving_insert(client, action).id) }
    expect(jobs.map { |result| [result.outcome, result.job.errors.fetch(0).error] }).to eq([[:retried, "work failed"], [:retried, "not implemented"]])
    expect(saving_output.string).to include("error handler failed", "retry? hook failed", "retry scheduling failed")
  end

  it "gives up after at most three tries while stopping" do
    failures = 0
    stopping = false
    started = Queue.new
    fail_saving(:job_complete) do
      failures += 1 if stopping
      started << true
      true
    end
    client = saving_client({succeed: ->(_job) {}})
    row = saving_insert(client, :succeed)
    client.start
    5.times { expect(started.pop(timeout: 10)).to be true }
    client.stop(wait: false)
    stopping = true
    Timeout.timeout(10) { client.stop }

    expect(failures).to be <= 3
    expect(client.job_get(row.id).state).to eq("running")
  ensure
    client&.stop_and_cancel
  end

  it "keeps trying after an error that it doesn't know, and drops what can't be encoded" do
    errors = {
      decode: River::JobRowDecodeError.new(Struct.new(:id, :__decode_error).new(1), "tags: expected Array"),
      encode: ArgumentError.new("string contains null byte"),
      unknown: RuntimeError.new("unknown")
    }
    tries = Hash.new(0)
    jobs = {}
    @driver.define_singleton_method(:job_complete) do |id:, **options|
      kind = jobs.key(id)
      raise errors.fetch(kind) if (tries[kind] += 1) <= 7

      super(id: id, **options)
    end
    client = saving_client({succeed: ->(_job) {}})
    errors.each_key { |kind| jobs[kind] = saving_insert(client, :succeed).id }
    events = client.subscribe(:job_completed)

    client.start
    expect(saving_event(events).job.id).to eq(jobs[:unknown])
    Timeout.timeout(10) { client.stop }

    expect(tries).to eq(decode: 3, encode: 3, unknown: 8)
    expect(client.job_get(jobs[:encode]).state).to eq("running")
  ensure
    client&.stop_and_cancel
  end

  it "works jobs whose saved progress is malformed from the beginning" do
    steps = Queue.new
    client = saving_client({step: ->(job) { job.resumable_step(:first) { steps << job.id } }}, queues: {default: 1})
    events = client.subscribe(:job_completed)
    rows = [{"river:resumable_cursor" => []}, {"river:resumable_cursor" => "x"}, {"river:resumable_step" => {"a" => 1}}].map do |metadata|
      saving_insert(client, :step, metadata: metadata)
    end

    client.start
    expect(rows.map { saving_event(events).job.id }).to match_array(rows.map(&:id))
    Timeout.timeout(10) { client.stop }

    expect(steps.size).to eq(3)
  ensure
    client&.stop_and_cancel
  end

  it "publishes a committed completion even if the database rejects metadata that's added later" do
    driver = @driver
    driver.define_singleton_method(:job_metadata_merge) { |*| raise ArgumentError, "string contains null byte" }
    client = saving_client({complete: ->(job) {
      driver.transaction { job.client.job_complete_tx(job) }
      job.output = "late"
    }})
    events = client.subscribe(:job_completed)
    row = saving_insert(client, :complete)

    client.start
    expect(saving_event(events).job).to have_attributes(id: row.id, state: "completed")
    expect(saving_output.string).to include("couldn't store the last metadata of job #{row.id}, which had already stopped running")
    expect(saving_output.string).not_to include("stays running")
  ensure
    client&.stop_and_cancel
  end

  it "raises an error about storing a result to a synchronous caller" do
    tries = 0
    @driver.define_singleton_method(:job_complete) do |**_options|
      tries += 1
      raise "can't save"
    end
    client = saving_client({succeed: ->(_job) {}}, queues: {})
    row = saving_insert(client, :succeed)

    expect { River::Testing.perform_job(client, row.id) }.to raise_error("can't save")
    expect(tries).to eq(1)
    expect(client.job_get(row.id)).to have_attributes(errors: be_nil.or(be_empty), state: "running")
  end

  it "fails an attempt whose worker raises something other than a StandardError" do
    errors = Queue.new
    [NotImplementedError.new("not implemented"), SystemExit.new(1, "exited"), SystemStackError.new("too deep")].each { |error| errors << error }
    client = saving_client({raise: ->(_job) { raise errors.pop }})
    events = client.subscribe(:job_failed)
    rows = 3.times.map { saving_insert(client, :raise) }

    client.start
    3.times { saving_event(events) }

    messages = rows.map { |row| client.job_get(row.id).errors.fetch(0).error }
    expect(messages).to contain_exactly("not implemented", "exited", "too deep")
  ensure
    client&.stop_and_cancel
  end

  it "passes something other than a StandardError on to a synchronous caller" do
    client = saving_client({raise: ->(_job) { raise NotImplementedError }}, queues: {})
    row = saving_insert(client, :raise)
    expect { River::Testing.perform_job(client, row.id) }.to raise_error(NotImplementedError)
  end

  it "stores error messages that aren't valid UTF-8" do
    messages = ["caf\xE9", "caf\xC3\xA9".b, "caf\xE9".dup.force_encoding("ISO-8859-1"), "\xFF".b]
    remaining = messages.dup
    client = saving_client({raise: ->(_job) { raise remaining.shift }}, queues: {})
    stored = messages.map { River::Testing.perform_job(client, saving_insert(client, :raise).id).job.errors.fetch(0).error }
    expect(stored).to eq(["caf\uFFFD", "café", "café", "\uFFFD"])
  end

  it "fails an attempt whose finalize hook raises" do
    plugin = Object.new
    plugin.define_singleton_method(:job_finalize) { |_job, _state| raise "hook failed" }
    client = saving_client({succeed: ->(_job) {}}, plugins: [plugin], queues: {})
    result = River::Testing.perform_job(client, saving_insert(client, :succeed).id)
    expect(result).to have_attributes(error: have_attributes(message: "hook failed"), outcome: :retried)
  end

  it "waits longer after each failure and starts over after three" do
    runtime = River::Client.new(@driver).instance_variable_get(:@runtime)
    delays = (1..4).map { |failures| runtime.send(:save_retry_delay, failures) }
    expect(delays).to match([1, 2, 4, 1].map { |delay| be_within(delay * 0.11).of(delay) })
  end

  it "tells errors about a rejected value from others" do
    errors = [RuntimeError.new, ThreadError.new, JSON::GeneratorError.new("NaN"), RangeError.new, Encoding::UndefinedConversionError.new]
    expect(errors.map { |error| @driver.rejected?(error) }).to eq([false, false, true, true, true])
    missing = ["SELECT missing FROM river_job", "SELECT * FROM missing"].map do |sql|
      @driver.send(:runtime_query_rows, sql)
    rescue => error
      error
    end
    expect(missing.map { |error| @driver.rejected?(error) }).to eq([false, false])

    if @driver.send(:runtime_postgres?)
      raised = ->(state) do
        @driver.send(:runtime_execute, "DO $$ BEGIN RAISE EXCEPTION 'failed' USING ERRCODE = '#{state}'; END $$")
      rescue => error
        @driver.rejected?(error)
      end
      expect(%w[22P05 23514 44000 54001 P0001].map(&raised)).to all(be true)
      expect(%w[08006 25006 25P02 28000 3D000 3F000 40001 42P01 53300 55000 55P03 57014 57P01 58030 XX000].map(&raised)).to all(be false)
    else
      expect([1, 18, 19, 20, 1811].map { |code| @driver.rejected?(sqlite_error(code)) }).to all(be true)
      expect([5, 6, 7, 8, 9, 10, 11, 13, 14, 261].map { |code| @driver.rejected?(sqlite_error(code)) }).to all(be false)
      # A trigger can use the same words.
      errors = [1, 19, 1811].map { |code| sqlite_error(code).exception("no such table: customers") }
      expect(errors.map { |error| @driver.rejected?(error) }).to eq([false, true, true])
    end
  end
end
