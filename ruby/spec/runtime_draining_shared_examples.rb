# frozen_string_literal: true

require "stringio"
require "timeout"

RSpec.shared_examples "cancellation while draining" do
  it "allows a worker to request nonblocking stop and finish normally" do
    worker = Object.new
    worker.define_singleton_method(:work) { |job| job.client.stop(wait: false) }
    client = River::Client.new(@driver, config: River::Config.new(
      fetch_cooldown: 0.001, fetch_poll_interval: 0.01, job_timeout: nil,
      leader_election_disabled: true, logger: Logger.new(StringIO.new),
      queues: {drain: 1}, workers: River::Workers.new.add("drain", worker)
    ))
    subscription = client.subscribe(:job_completed)
    job = client.insert(River::JobArgsHash.new("drain", {}), queue: :drain).job
    client.start

    expect(Timeout.timeout(3) { subscription.pop }).to have_attributes(job: have_attributes(id: job.id, state: "completed"))
    expect(Timeout.timeout(3) { client.stop }).to equal(client)
    expect(client).to be_stopped
  ensure
    client&.stop_and_cancel
    subscription&.close
  end

  %i[queue_remove stop stop_and_cancel].each do |operation|
    it "rejects a blocking #{operation} from its own worker without stopping the queue" do
      errors = Queue.new
      worker = Object.new
      worker.define_singleton_method(:work) do |job|
        if operation == :queue_remove
          job.client.queue_remove(:drain)
        else
          job.client.public_send(operation)
        end
      rescue ThreadError => error
        errors << error
      end
      client = River::Client.new(@driver, config: River::Config.new(
        fetch_cooldown: 0.001, fetch_poll_interval: 0.01, job_timeout: nil,
        leader_election_disabled: true, logger: Logger.new(StringIO.new),
        queues: {drain: 1}, workers: River::Workers.new.add("drain", worker)
      ))
      subscription = client.subscribe(:job_completed)
      client.start

      2.times do
        job = client.insert(River::JobArgsHash.new("drain", {}), queue: :drain).job
        error = Timeout.timeout(3) { errors.pop }

        expect(error.message).to include((operation == :queue_remove) ? "own worker" : "wait: false")
        expect(Timeout.timeout(3) { subscription.pop }).to have_attributes(job: have_attributes(id: job.id, state: "completed"))
        expect(client).to be_started
      end
    ensure
      client&.stop_and_cancel
      subscription&.close
    end
  end

  # Yields a client that works two attempts of the same job, which happens when
  # a worker ignores its timeout until the job is rescued. Each attempt waits for
  # its queue in `releases`, and is added to `released` if it isn't interrupted.
  def with_overlapping_attempts
    released = []
    releases = {1 => Queue.new, 2 => Queue.new}
    started = Queue.new
    worker = Object.new
    worker.define_singleton_method(:work) do |job|
      attempt = job.attempt
      started << attempt
      releases.fetch(attempt).pop
      released << attempt
    end
    client = River::Client.new(@driver, config: River::Config.new(
      fetch_cooldown: 0.001, fetch_poll_interval: 0.01, job_timeout: nil,
      leader_election_disabled: true, logger: Logger.new(StringIO.new),
      queues: {drain: 2}, workers: River::Workers.new.add("drain", worker)
    ))
    runtime = client.instance_variable_get(:@runtime)
    job = client.insert(River::JobArgsHash.new("drain", {}), queue: :drain).job
    yield client, runtime, job, started, releases, released
  ensure
    releases&.each_value(&:close)
    client&.stop_and_cancel
  end

  def wait_until
    Timeout.timeout(3) { sleep(0.005) until yield }
  end

  it "tracks overlapping attempts of a job separately" do
    with_overlapping_attempts do |client, runtime, job, started, releases, released|
      client.start
      expect(Timeout.timeout(3) { started.pop }).to eq(1)
      @driver.send(:runtime_execute, "UPDATE river_job SET state = 'available' WHERE id = #{job.id}")
      expect(Timeout.timeout(3) { started.pop }).to eq(2)
      expect(runtime.send(:running_count, "drain")).to eq(2)

      releases.fetch(1) << true
      wait_until { runtime.send(:running_count, "drain") < 2 }
      expect(released).to eq([1])
      expect(runtime.send(:running_count, "drain")).to eq(1)

      # The job's cancellation is meant for its latest attempt.
      runtime.send(:receive_notification, "river_control", JSON.generate(action: "cancel", job_id: job.id, queue: "drain"))
      wait_until { runtime.send(:running_count, "drain").zero? }
      expect(released).to eq([1])
    end
  end

  it "doesn't cancel an earlier attempt of a job after its latest one was cancelled" do
    with_overlapping_attempts do |client, runtime, job, started, releases, released|
      client.start
      expect(Timeout.timeout(3) { started.pop }).to eq(1)
      @driver.send(:runtime_execute, "UPDATE river_job SET state = 'available' WHERE id = #{job.id}")
      expect(Timeout.timeout(3) { started.pop }).to eq(2)

      client.job_cancel(job.id)
      wait_until { runtime.send(:running_count, "drain") == 1 }
      # Like a notification that arrives after the latest attempt has ended.
      runtime.send(:receive_notification, "river_control", JSON.generate(action: "cancel", job_id: job.id, queue: "drain"))
      expect(runtime.send(:running_count, "drain")).to eq(1)

      releases.fetch(1) << true
      wait_until { runtime.send(:running_count, "drain").zero? }
      expect(released).to eq([1])
    end
  end

  it "cancels an attempt that was claimed while an earlier attempt of its job runs" do
    with_overlapping_attempts do |client, runtime, job, started, _releases, released|
      original = @driver.method(:job_get_available)
      reclaimed = false
      @driver.define_singleton_method(:job_get_available) do |**options|
        jobs = original.call(**options)
        jobs.each do |claimed|
          next unless claimed.attempt == 2

          reclaimed = true
          # Deliver it after the claim, but before the producer knows the attempt.
          runtime.send(:receive_notification, "river_control", JSON.generate(action: "cancel", job_id: claimed.id, queue: "drain"))
        end
        jobs
      end
      events = client.subscribe(:job_cancelled)
      client.start
      expect(Timeout.timeout(3) { started.pop }).to eq(1)
      @driver.send(:runtime_execute, "UPDATE river_job SET state = 'available' WHERE id = #{job.id}")

      # The producer knows about both attempts once that fetch has ended.
      wait_until { reclaimed && !runtime.instance_variable_get(:@fetching_queues).key?("drain") }
      wait_until { runtime.send(:running_count, "drain").zero? }
      expect(Timeout.timeout(3) { events.pop }.job.id).to eq(job.id)
      expect(started).to be_empty
      expect(released).to be_empty
    end
  end

  %i[queue_remove stop stop_without_wait].product([false, true]).each do |operation, poll_failure|
    it "observes remote cancellation after #{operation} begins draining with polling failure=#{poll_failure}" do
      draining = Queue.new
      entered = Queue.new
      release = Queue.new
      worker = Object.new
      worker.define_singleton_method(:work) do |job|
        entered << job.id
        release.pop
      end
      client = River::Client.new(@driver, config: River::Config.new(
        fetch_cooldown: 0.001, fetch_poll_interval: 0.01, job_timeout: nil,
        leader_election_disabled: true, logger: Logger.new(StringIO.new), poll_only: true,
        queues: {drain: 1}, workers: River::Workers.new.add("drain", worker)
      ))
      runtime = client.instance_variable_get(:@runtime)
      runtime.define_singleton_method(:cancellation_poll_interval) { |**| 0.01 }
      signalled = false
      failures = 0
      @driver.define_singleton_method(:job_get_cancelled_ids) do |ids|
        if poll_failure && signalled && failures.zero?
          failures += 1
          raise "temporary cancellation query failure"
        end
        super(ids)
      end
      runtime.define_singleton_method(:queue_stopping?) do |queue|
        stopping = super(queue)
        if stopping && !signalled
          signalled = true
          draining << true
        end
        stopping
      end
      subscription = client.subscribe(:job_cancelled, :job_completed)
      job = client.insert(River::JobArgsHash.new("drain", {}), queue: :drain).job
      client.start
      expect(Timeout.timeout(5) { entered.pop }).to eq(job.id)
      waiting = client.insert(River::JobArgsHash.new("drain", {}), queue: :drain).job

      stopper = case operation
      when :queue_remove then Thread.new { client.queue_remove(:drain) }
      when :stop then Thread.new { client.stop }
      else
        expect(client.stop(wait: false)).to equal(client)
        nil
      end
      Timeout.timeout(5) { draining.pop }
      Timeout.timeout(5) { sleep(0.001) while poll_failure && failures.zero? }

      # Persist through another client so only database polling can deliver it.
      River::Client.new(@driver).job_cancel(job.id)
      event = Timeout.timeout(3) { subscription.pop }

      expect(event).to have_attributes(kind: :job_cancelled, job: have_attributes(id: job.id, state: "cancelled"))
      expect(Timeout.timeout(3) { stopper.value }).to equal(client) if stopper
      expect(client.job_get(waiting.id)).to have_attributes(attempt: 0, state: "available")
      expect(entered).to be_empty
      expect(failures).to eq(poll_failure ? 1 : 0)
      expect(client).to be_started if operation == :queue_remove
    ensure
      release&.close
      client&.stop_and_cancel
      stopper&.join
      subscription&.close
    end
  end
end
