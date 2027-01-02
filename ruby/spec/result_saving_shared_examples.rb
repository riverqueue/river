# frozen_string_literal: true

require "stringio"
require "timeout"
require "riverqueue/testing"

# An error that comes from storing an attempt's result isn't the job's own.
RSpec.shared_examples "saving results" do
  let(:saving_output) { StringIO.new }

  # A client whose worker runs the block, if there's one.
  def saving_client(queues: {default: 2}, **options, &work)
    worker = Object.new
    worker.define_singleton_method(:work) { |job| work&.call(job) }
    client = River::Client.new(@driver, config: River::Config.new(
      logger: Logger.new(saving_output), queues: queues, workers: River::Workers.new.add(:saving, worker), **options
    ))
    client.instance_variable_get(:@runtime).define_singleton_method(:save_retry_delay) { |_failures| 0.001 }
    client
  end

  def saving_insert(client, **options)
    client.insert(River::JobArgsHash.new(:saving, {}), **options).job
  end

  def saving_event(events) = Timeout.timeout(10) { events.pop }

  # Makes a driver's method raise the block's error for as long as it returns one.
  def fail_saving(name)
    @driver.define_singleton_method(name) do |*args, **options|
      error = yield(*args)
      error ? raise(error) : super(*args, **options)
    end
  end

  # Makes the driver take an error for one about a rejected value.
  def rejected_error
    RuntimeError.new("rejected").tap do |rejected|
      @driver.define_singleton_method(:rejected?) { |error| error.equal?(rejected) }
    end
  end

  it "stores a success once the database is available again" do
    tries = 0
    fail_saving(:job_complete) { RuntimeError.new("unavailable") if (tries += 1) <= 4 }
    handled = Queue.new
    client = saving_client(error_handler: ->(*) { handled << true }) { |job| job.output = "done" }
    events = client.subscribe(:job_cancelled, :job_completed, :job_failed)
    row = saving_insert(client, max_attempts: 1)

    client.start
    expect(saving_event(events)).to have_attributes(kind: :job_completed, job: have_attributes(id: row.id, state: "completed"))

    expect(client.job_get(row.id)).to have_attributes(attempt: 1, errors: be_nil.or(be_empty), metadata: include("output" => "done"), state: "completed")
    expect(tries).to eq(5)
    expect(handled).to be_empty
    expect(saving_output.string.scan("couldn't store the result of job #{row.id} and tries again").length).to eq(4)
  ensure
    client&.stop_and_cancel
  end

  it "drops a rejected result after one try, without affecting other jobs" do
    tries = Queue.new
    rejected = rejected_error
    client = saving_client
    rejected_row = saving_insert(client)
    healthy_row = saving_insert(client)
    @driver.define_singleton_method(:job_complete) do |id:, **options|
      tries << id
      raise rejected if id == rejected_row.id

      super(id: id, **options)
    end
    events = client.subscribe(:job_completed)

    client.start
    expect(saving_event(events).job.id).to eq(healthy_row.id)
    Timeout.timeout(10) { client.stop }

    expect(Array.new(tries.length) { tries.pop }).to contain_exactly(rejected_row.id, healthy_row.id)
    expect(client.job_get(rejected_row.id)).to have_attributes(errors: be_nil.or(be_empty), state: "running")
    expect(saving_output.string).to include("couldn't store the result of job #{rejected_row.id}, which stays running until it's rescued")
  ensure
    client&.stop_and_cancel
  end

  it "gives up after at most three tries while stopping" do
    tries = Queue.new
    fail_saving(:job_complete) { RuntimeError.new("unavailable").tap { tries << true } }
    client = saving_client
    row = saving_insert(client)
    client.start
    5.times { expect(tries.pop(timeout: 10)).to be true }

    client.stop(wait: false)
    tries.clear
    Timeout.timeout(10) { client.stop }

    expect(tries.length).to be <= 3
    expect(client.job_get(row.id).state).to eq("running")
  ensure
    client&.stop_and_cancel
  end

  it "publishes a committed completion even if metadata that's added later is rejected" do
    rejected = rejected_error
    fail_saving(:job_metadata_merge) { rejected }
    driver = @driver
    client = saving_client do |job|
      driver.transaction { job.client.job_complete_tx(job) }
      job.output = "late"
    end
    events = client.subscribe(:job_completed)
    row = saving_insert(client)

    client.start
    expect(saving_event(events).job).to have_attributes(id: row.id, state: "completed")
    expect(saving_output.string).to include("couldn't store the last metadata of job #{row.id}, which had already stopped running")
    expect(saving_output.string).not_to include("stays running")
  ensure
    client&.stop_and_cancel
  end

  it "raises an error about storing a result to a synchronous caller" do
    tries = 0
    fail_saving(:job_complete) { RuntimeError.new("unavailable").tap { tries += 1 } }
    client = saving_client(queues: {})
    row = saving_insert(client)

    expect { River::Testing.perform_job(client, row.id) }.to raise_error("unavailable")
    expect(tries).to eq(1)
    expect(client.job_get(row.id)).to have_attributes(errors: be_nil.or(be_empty), state: "running")
  end

  it "fails an attempt whose worker raises something other than a StandardError" do
    client = saving_client { raise NotImplementedError, "not implemented" }
    events = client.subscribe(:job_failed)
    saving_insert(client)

    client.start
    expect(saving_event(events).job.errors).to contain_exactly(have_attributes(error: "not implemented"))
  ensure
    client&.stop_and_cancel
  end

  it "stores error messages that aren't valid UTF-8" do
    messages = ["caf\xE9", "caf\xC3\xA9".b, "caf\xE9".dup.force_encoding("ISO-8859-1"), "\xFF".b]
    remaining = messages.dup
    client = saving_client(queues: {}) { raise remaining.shift }
    stored = messages.map { River::Testing.perform_job(client, saving_insert(client).id).job.errors.fetch(0).error }
    expect(stored).to eq(["caf\uFFFD", "café", "café", "\uFFFD"])
  end

  it "fails an attempt whose finalize hook raises" do
    plugin = Object.new
    plugin.define_singleton_method(:job_finalize) { |_job, _state| raise "hook failed" }
    client = saving_client(plugins: [plugin], queues: {})
    result = River::Testing.perform_job(client, saving_insert(client).id)
    expect(result).to have_attributes(error: have_attributes(message: "hook failed"), outcome: :retried)
  end

  it "waits longer after each failure and starts over after three" do
    runtime = River::Client.new(@driver).instance_variable_get(:@runtime)
    delays = (1..4).map { |failures| runtime.send(:save_retry_delay, failures) }
    expect(delays).to match([1, 2, 4, 1].map { |delay| be_within(delay * 0.11).of(delay) })
  end
end
