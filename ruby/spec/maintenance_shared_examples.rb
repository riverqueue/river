# frozen_string_literal: true

require "stringio"
require "timeout"
require_relative "support/maintenance_helpers"
require_relative "support/transaction_helpers"

RSpec.shared_context "maintenance client" do
  let(:output) { StringIO.new }

  def maintenance_client(workers: {}, **options)
    registry = workers.reduce(River::Workers.new) { |result, (kind, worker)| result.add(kind, worker) }
    River::Client.new(@driver, config: River::Config.new(logger: Logger.new(output), workers: registry, **options))
  end

  def run_service(client, name, term = maintenance_term)
    client.instance_variable_get(:@runtime).instance_variable_get(:@maintenance).send(name, term)
  end

  def stuck_job(client, kind, age: 7_200, metadata: {}, **options)
    at = Time.now.utc - age
    row = client.insert(River::JobArgsHash.new(kind, {}), metadata: metadata, scheduled_at: at, **options).job
    @driver.job_claim(id: row.id, attempted_by: "crashed", now: at)
  end

  def execute(sql) = @driver.send(:runtime_execute, sql)

  def query(sql) = @driver.send(:runtime_query_rows, sql).map { |row| row.values.first }

  def wait_until(timeout: 10)
    Timeout.timeout(timeout) { sleep(0.01) until yield }
  end
end

RSpec.shared_examples "maintenance" do
  include_context "maintenance client"

  it "cleans up everything that's expired, in batches" do
    small_batches
    client = maintenance_client(cancelled_job_retention_period: 60, completed_job_retention_period: 120, discarded_job_retention_period: nil)
    states = [["cancelled", 90], ["completed", 90], ["cancelled", 30], ["discarded", 1_000_000], ["completed", 150], ["cancelled", 100], ["completed", 130], ["completed", 140]]
    jobs = states.map do |state, age|
      client.insert(River::JobArgsHash.new(:clean, {})).job.tap { |job| client.job_update(job.id, finalized_at: Time.now.utc - age, state: state) }
    end
    5.times { |index| @driver.queue_upsert("expired-#{index}", now: Time.now.utc - 86_410) }
    @driver.queue_upsert("used", now: Time.now.utc - 86_390)

    run_service(client, :clean_jobs)
    run_service(client, :clean_queues)

    expect(client.job_list.jobs.map(&:id)).to match_array(jobs.values_at(1, 2, 3).map(&:id))
    expect(@driver.queue_list.map(&:name)).to eq(["used"])
  end

  it "schedules all jobs that are due before its next run, and notifies the queues of those that are due now" do
    small_batches
    notified = []
    @driver.define_singleton_method(:runtime_notify) { |topic, payload| notified << [topic, payload] }
    client = maintenance_client
    now = Time.now.utc
    jobs = [-10, -3, 0, 4, 4, 30].each_with_index.map do |delay, index|
      client.insert(River::JobArgsHash.new(:schedule, {}), queue: (delay > 0) ? "later" : "due#{index % 2}", scheduled_at: now + delay, state: :scheduled).job
    end

    run_service(client, :schedule_jobs)

    expect(jobs.map { |job| client.job_get(job.id).state }).to eq(%w[available available available available available scheduled])
    expect(notified.uniq).to contain_exactly(["river_insert", {queue: "due0"}], ["river_insert", {queue: "due1"}])
    expect(@driver.job_get_available(attempted_by: "worker", max: 10, queue: "later")).to be_empty
  end

  it "rescues all stuck jobs by their worker's rules" do
    small_batches
    now = Time.now.utc
    policy = Class.new do
      define_method(:next_retry) { |_job, error, **| (error.error == "Stuck job rescued by JobRescuer") ? now + 1_000 : raise }
      define_method(:work) { |_job| }
    end
    broken = Class.new { def initialize = raise("broken worker") }
    invalid = Class.new do
      define_method(:next_retry) { |*, **| "tomorrow" }
      define_method(:timeout) { |_job| "soon" }
      define_method(:work) { |_job| }
    end
    slow = Class.new do
      define_method(:timeout) { |_job| 10_000 }
      define_method(:work) { |_job| }
    end
    client = maintenance_client(workers: {broken: broken, invalid: invalid, policy: policy, slow: slow})
    jobs = {
      policy: stuck_job(client, :policy), unknown: stuck_job(client, :unknown), slow: stuck_job(client, :slow),
      slower: stuck_job(client, :slow, age: 10_010), broken: stuck_job(client, :broken), invalid: stuck_job(client, :invalid),
      exhausted: stuck_job(client, :policy, max_attempts: 1), recent: stuck_job(client, :policy, age: 3_000),
      cancelled: stuck_job(client, :slow, metadata: {"cancel_attempted_at" => "2026-01-02T03:04:05.123456789Z"}),
      cancel_malformed: stuck_job(client, :slow, metadata: {"cancel_attempted_at" => "soon"}),
      cancel_number: stuck_job(client, :slow, metadata: {"cancel_attempted_at" => 1})
    }

    run_service(client, :rescue_stuck_jobs)

    rows = jobs.transform_values { |job| client.job_get(job.id) }
    expect(rows.transform_values(&:state)).to eq(
      policy: "retryable", unknown: "discarded", slow: "running", slower: "retryable", broken: "retryable", invalid: "retryable",
      exhausted: "discarded", recent: "running", cancelled: "cancelled", cancel_malformed: "running", cancel_number: "running"
    )
    expect(rows[:policy]).to have_attributes(
      errors: [have_attributes(attempt: 1, error: "Stuck job rescued by JobRescuer")], finalized_at: nil,
      metadata: include("river:rescue_count" => 1), scheduled_at: be_within(0.01).of(now + 1_000)
    )
    expect(rows[:broken].scheduled_at).to be_within(5).of(now + 1)
    expect(rows[:invalid].scheduled_at).to be_within(5).of(now + 1)
    # A finalized job keeps the time of its last attempt.
    expect(rows[:unknown]).to have_attributes(finalized_at: be_within(10).of(now), scheduled_at: jobs[:unknown].scheduled_at)
    expect(output.string).to include("no worker: unknown", "broken worker", "River worker timeout failed", "River retry scheduling failed")
  end

  it "rescues other jobs when a worker or retry policy raises something other than a StandardError" do
    now = Time.now.utc
    unimplemented = ->(*) { raise NotImplementedError, "not implemented" }
    workers = %i[initialize timeout next_retry].to_h { |name| [name, Class.new { define_method(name, &unimplemented) }] }
    policy = Object.new
    policy.define_singleton_method(:next_retry) { |job, _error, now:| (job.kind == "timeout") ? unimplemented.call : now + 1_000 }
    client = maintenance_client(retry_policy: policy, workers: workers.merge(healthy: Class.new))
    jobs = [*workers.keys, :healthy].to_h { |kind| [kind, stuck_job(client, kind)] }

    run_service(client, :rescue_stuck_jobs)

    rows = jobs.transform_values { |job| client.job_get(job.id) }
    expect(rows.values.map(&:state)).to all(eq("retryable"))
    expect(rows[:healthy].scheduled_at).to be_within(10).of(now + 1_000)
    expect(rows.values_at(:next_retry, :timeout).map(&:scheduled_at)).to all(be_within(5).of(now + 1))
    expect(output.string).to include("River worker initialization failed", "River worker timeout failed", "River retry scheduling failed")
  end

  it "uses the default policy for a retry time that can't be stored" do
    now = Time.now.utc
    times = {last: Time.utc(9_999, 12, 31, 23, 59, 59.999r), rounded: Time.utc(9_999, 12, 31, 23, 59, 59.9996r), year_million: Time.utc(1_000_000)}
    workers = times.transform_values { |time| Class.new { define_method(:next_retry) { |*| time } } }
    client = maintenance_client(workers: workers)
    jobs = times.transform_values.with_index { |_time, index| stuck_job(client, times.keys[index]) }

    run_service(client, :rescue_stuck_jobs)

    rows = jobs.transform_values { |job| client.job_get(job.id) }
    expect(rows[:last].scheduled_at).to eq(times[:last])
    expect(rows.values_at(:rounded, :year_million).map(&:scheduled_at)).to all(be_within(5).of(now + 1))
    expect(output.string).to include("next_retry must be before the year 10000")
    expect(output.string.scan("River retry scheduling failed").length).to eq(2)
  end

  it "asks a worker for its timeout even if a job's metadata can't be read" do
    client = maintenance_client(workers: {endless: Class.new { def timeout(_job) = nil }})
    job = stuck_job(client, :endless)
    execute("UPDATE river_job SET metadata = #{@driver.send(:runtime_json, [])} WHERE id = #{job.id}")
    run_service(client, :rescue_stuck_jobs)
    expect(query("SELECT state FROM river_job")).to eq(["running"])
  end

  it "only takes a complete and valid time for a cancellation" do
    valid = %w[2026-01-02T03:04:05Z 2024-02-29T23:59:59.123456789-07:00]
    invalid = %w[
      0001-01-01T00:00:00Z 0001-01-01T01:00:00+01:00 2026-01-02 2026-01-02T03:04:05 2026-01-02t03:04:05z 2026-01-02T03:04:05,5Z
      2026-01-02T03:04:05+0100 2026-01-02T24:00:00Z 2026-01-02T23:59:60Z 2026-02-30T10:00:00Z 2026-13-01T10:00:00Z
    ]
    runtime = maintenance_client.instance_variable_get(:@runtime)
    expect((valid + invalid + [nil, 1]).select { |value| runtime.send(:cancellation_time?, value) }).to eq(valid)
  end

  it "waits an hour longer than a long job timeout before it rescues a job" do
    worker = Class.new { def work(_job) = nil }
    client = maintenance_client(job_timeout: 7_200, workers: {long: worker})
    jobs = [10_000, 11_000].map { |age| stuck_job(client, :long, age: age) }
    run_service(client, :rescue_stuck_jobs)
    expect(jobs.map { |job| client.job_get(job.id).state }).to eq(%w[running retryable])
  end

  it "counts on from rescue counts of any kind" do
    now = Time.now.utc
    client = maintenance_client(workers: {count: Class.new { def work(_job) = nil }})
    jobs = [{}, {"river:rescue_count" => 4}, {"river:rescue_count" => "4"}, {"river:rescue_count" => nil}].map { |metadata| stuck_job(client, :count, metadata: metadata) }
    expect(rescue_stuck(@driver, horizon: now - 60, now: now)).to eq(4)
    expect(jobs.map { |job| client.job_get(job.id).metadata.fetch("river:rescue_count") }).to eq([1, 5, 1, 1])
  end

  # No thread may wait for a second connection while it holds one.
  it "works with a single pooled connection" do
    with_pool_size(1) do
      client = maintenance_client(
        periodic_jobs: [River::PeriodicJob.new(run_on_start: true, schedule: River::PeriodicInterval.new(3_600)) { River::JobArgsHash.new(:pooled, {}) }],
        queues: {default: River::QueueConfig.new(fetch_cooldown: 0.05, fetch_poll_interval: 0.05, max_workers: 2)},
        workers: {pooled: Class.new { def work(_job) = nil }}
      )
      expired = client.insert(River::JobArgsHash.new(:pooled, {}), queue: "other").job
      client.job_update(expired.id, finalized_at: Time.now.utc - 1_000_000, state: "completed")
      events = client.subscribe(:job_completed)
      client.start
      expect(Timeout.timeout(10) { events.pop }.job.kind).to eq("pooled")
      wait_until { @driver.job_get_by_id(expired.id).nil? }
      expect(client.__runtime_healthy?).to be true
      Timeout.timeout(10) { client.stop }
      expect(query("SELECT count(*) FROM river_leader")).to eq([0])
      expect(output.string).not_to include("ERROR")
    end
  end

  def with_pool_size(size)
    if @driver.respond_to?(:connection_class)
      previous = ActiveRecord::Base.connection_db_config.configuration_hash
      # Active Record 8.1 renamed the option.
      ActiveRecord::Base.establish_connection(previous.merge(pool: size, max_connections: size))
      ActiveRecord::Base.connection_handler.clear_active_connections!
    else
      db = @driver.instance_variable_get(:@db)
      resized = Sequel.connect(db.opts.merge(max_connections: size))
      original, @driver = @driver, River::Driver::Sequel.new(resized)
    end
    yield
  ensure
    resized&.disconnect
    @driver = original if original
    ActiveRecord::Base.establish_connection(previous) if previous
  end
end

RSpec.shared_examples "Postgres maintenance" do
  include_context "maintenance client"

  # Holds a job's row lock until the block returns.
  def with_locked_job(id)
    locked, release = Queue.new, Queue.new
    holder = Thread.new do
      @driver.transaction do
        execute("SELECT 1 FROM river_job WHERE id = #{id} FOR UPDATE")
        locked << true
        release.pop
      end
    end
    locked.pop
    yield
  ensure
    release << true
    holder&.join
  end

  def unfinished_indexes
    query("SELECT count(*) FROM pg_class WHERE relname ~ '_cc(new|old)' AND relnamespace = current_schema()::regnamespace").first
  end

  def waiting_statements
    # Other tests use the same database, but have tables of their own.
    query(<<~SQL).first
      SELECT count(DISTINCT pid)
      FROM pg_stat_activity
          JOIN pg_locks USING (pid)
      WHERE datname = current_database()
          AND relation = 'river_job'::regclass
          AND wait_event_type = 'Lock'
    SQL
  end

  it "ends statements that take too long" do
    started_at = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    expect { @driver.with_statement_limit(0.05) { execute("SELECT pg_sleep(10)") } }.to raise_error(River::Driver::StatementTimeoutError)
    expect { @driver.with_statement_limit(0.05, maintenance_term) { execute("SELECT pg_sleep(10)") } }.to raise_error(River::Driver::StatementTimeoutError)
    expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started_at).to be < 5
    expect { @driver.with_statement_limit(1) { execute("SELECT 1 / 0") } }.to raise_error(/division by zero/)
    expect(query("SHOW statement_timeout")).to eq(["0"])
  end

  it "doesn't insert a periodic job if its term ends during an insertion hook" do
    term = maintenance_term
    plugin = Object.new
    plugin.define_singleton_method(:insert_begin) { |*| term.stop }
    client = maintenance_client(plugins: [plugin])
    client.periodic_jobs.add(River::PeriodicJob.new(run_on_start: true, schedule: River::PeriodicInterval.new(3_600)) { River::JobArgsHash.new(:late, {}) })
    insert_periodic_jobs(client.instance_variable_get(:@runtime), term: term)
    expect(term).not_to be_active
    expect(client.job_list.jobs).to be_empty
    expect(output.string).not_to include("ERROR")
  end

  it "cancels what its services are running when the client stops" do
    client = maintenance_client(queues: {})
    due = client.insert(River::JobArgsHash.new(:locked, {}), scheduled_at: Time.now.utc + 60).job
    execute("UPDATE river_job SET scheduled_at = now() - interval '1 minute' WHERE id = #{due.id}")
    client.periodic_jobs.add(River::PeriodicJob.new(schedule: River::PeriodicInterval.new(3_600)) {})
    with_locked_job(due.id) do
      client.start
      wait_until { waiting_statements == 1 }
      Timeout.timeout(5) { client.stop }
      expect(waiting_statements).to eq(0)
    end
    expect(client.job_get(due.id).state).to eq("scheduled")
    expect(query("SELECT count(*) FROM river_leader")).to eq([0])
    expect(output.string).not_to include("ERROR")
  end

  it "cancels what its services are running when it's no longer the leader" do
    maintenance_constants(ELECTION_INTERVAL: 0.05)
    client = maintenance_client(id: "deposed")
    due = client.insert(River::JobArgsHash.new(:locked, {}), scheduled_at: Time.now.utc + 60).job
    execute("UPDATE river_job SET scheduled_at = now() - interval '1 minute' WHERE id = #{due.id}")
    client.periodic_jobs.add(River::PeriodicJob.new(schedule: River::PeriodicInterval.new(3_600)) {})
    with_locked_job(due.id) do
      client.start
      wait_until { waiting_statements == 1 }
      execute("UPDATE river_leader SET leader_id = 'other', expires_at = now() + interval '1 hour'")
      wait_until { waiting_statements == 0 }
    end
    expect(query("SELECT leader_id FROM river_leader")).to eq(["other"])
  ensure
    client&.stop
  end

  it "doesn't wait for locked rows when it cleans up" do
    client = maintenance_client
    jobs = 2.times.map do
      client.insert(River::JobArgsHash.new(:locked, {})).job.tap { |job| client.job_update(job.id, finalized_at: Time.now.utc - 1_000_000, state: "completed") }
    end
    with_locked_job(jobs.first.id) do
      Timeout.timeout(5) { run_service(client, :clean_jobs) }
      expect(client.job_list.jobs.map(&:id)).to eq([jobs.first.id])
    end
  end

  # Sequel can't read the other rows of a result with an infinite time either.
  it "rescues other jobs when one can't be read" do
    skip "Active Record only" unless @driver.respond_to?(:connection_class)

    client = maintenance_client(workers: {unreadable: Class.new { def work(_job) = nil }})
    jobs = 2.times.map { stuck_job(client, :unreadable) }
    execute("UPDATE river_job SET created_at = 'infinity' WHERE id = #{jobs.first.id}")
    run_service(client, :rescue_stuck_jobs)
    expect(query("SELECT state FROM river_job ORDER BY id")).to eq(%w[running retryable])
    expect(output.string).to include("can't rescue stuck job #{jobs.first.id}")
  end

  it "rebuilds indexes in the schema of its tables" do
    client = maintenance_client(reindexer_index_names: %w[river_job_kind river_job_missing])
    index = -> { query("SELECT pg_relation_filenode('river_job_kind'::regclass)").first }
    before = index.call
    run_service(client, :rebuild_indexes)
    expect(index.call).not_to eq(before)
    expect(output.string).to include("river_job_missing", "River rebuilt index river_job_kind")
    expect(output.string).not_to include("ERROR")
  end

  it "leaves the unfinished copy of a rebuild that took too long, and then skips the index" do
    client = maintenance_client(reindexer_index_names: %w[river_job_kind], reindexer_timeout: 0.2)
    row = client.insert(River::JobArgsHash.new(:locked, {})).job
    with_locked_job(row.id) { run_service(client, :rebuild_indexes) }
    expect(output.string).to include("couldn't rebuild index river_job_kind", "took longer than 0.2 seconds")
    run_service(client, :rebuild_indexes)
    expect(output.string).to match(/doesn't rebuild index river_job_kind .*: river_job_kind_cc(new|old)$/)
  end

  it "cleans up after a rebuild that the end of its term stopped" do
    client = maintenance_client(reindexer_index_names: %w[river_job_kind river_job_args_index])
    row = client.insert(River::JobArgsHash.new(:locked, {})).job
    term = maintenance_term
    with_locked_job(row.id) do
      rebuild = Thread.new { run_service(client, :rebuild_indexes, term) }
      wait_until { unfinished_indexes == 1 }
      term.stop
      # Dropping the copy waits for the same lock.
      expect(rebuild.join(0.2)).to be_nil
      @rebuild = rebuild
    end
    @rebuild.join
    expect(unfinished_indexes).to eq(0)
    expect(output.string).not_to include("ERROR")
  end
end

RSpec.shared_examples "SQLite maintenance" do
  include_context "maintenance client"

  it "cleans notifications up after five minutes, in batches" do
    small_batches
    5.times { execute("INSERT INTO river_notification (created_at, payload, topic) VALUES (datetime('now', '-301 seconds'), '{}', 'old')") }
    execute("INSERT INTO river_notification (created_at, payload, topic) VALUES (datetime('now', '-290 seconds'), '{}', 'new')")
    run_service(maintenance_client, :clean_notifications)
    expect(query("SELECT topic FROM river_notification")).to eq(["new"])
  end

  it "rebuilds indexes" do
    statements = sql_statements(@driver) do
      run_service(maintenance_client(reindexer_index_names: %w[river_job_kind river_job_missing]), :rebuild_indexes)
    end
    expect(statements.grep(/REINDEX/)).to eq(['REINDEX "river_job_kind"'])
    expect(output.string).to include("river_job_missing", "River rebuilt index river_job_kind")
  end

  it "rescues other jobs when one has malformed values" do
    client = maintenance_client(workers: {malformed: Class.new { def work(_job) = nil }})
    [["created_at", "'then'"], ["scheduled_at", "'then'"], ["finalized_at", "NULL"], ["metadata", "jsonb('[]')"], ["metadata", "'{'"]].each do |column, value|
      execute("UPDATE river_job SET #{column} = #{value} WHERE id = #{stuck_job(client, :malformed).id}")
    end
    run_service(client, :rescue_stuck_jobs)
    expect(query("SELECT state FROM river_job ORDER BY id")).to eq(["retryable"] * 5)
  end

  it "leaves a job alone if it can't tell when it started, and doesn't ask the worker about unreadable arguments" do
    client = maintenance_client(workers: {endless: Class.new { def timeout(_job) = nil }, limited: Class.new})
    [[:endless, "args", "'{'"], [:limited, "attempted_at", "'1'"]].each do |kind, column, value|
      execute("UPDATE river_job SET #{column} = #{value} WHERE id = #{stuck_job(client, kind).id}")
    end
    run_service(client, :rescue_stuck_jobs)
    expect(query("SELECT state FROM river_job ORDER BY id")).to eq(%w[retryable running])
    expect(output.string).to include("attempted_at isn't a valid time")
  end
end
