# frozen_string_literal: true

require "riverqueue/testing"

# A worker can outlive its attempt, such as by hanging until the rescuer makes
# its job available again and it's claimed anew. Its result then isn't the
# job's any more, and must not change it.
RSpec.shared_examples "superseded attempt results" do
  let(:superseded_plugins) { [] }
  let(:superseded_worker) { Object.new }
  let(:superseded_client) do
    River::Client.new(@driver, config: River::Config.new(
      plugins: superseded_plugins, workers: River::Workers.new.add(:superseded, superseded_worker)
    ))
  end
  let(:event_kinds) { [:job_cancelled, :job_completed, :job_failed, :job_interrupted, :job_snoozed] }

  def insert_superseded_job(**opts)
    superseded_client.insert(River::JobArgsHash.new(:superseded, {}), metadata: {"existing" => true}, **opts).job
  end

  # Claims the job again behind its attempt's back, like a rescue would allow.
  # With reuse_attempt, the replaced attempt was given back, as after a snooze,
  # so the replacement has the same number.
  def replace_attempt(row, state: "running", reuse_attempt: false)
    @driver.job_set_state_if_running(id: row.id, state: "available")
    @driver.job_claim(id: row.id, attempted_by: "replacement", now: row.attempted_at + 1)
    superseded_client.job_update(row.id, attempt: row.attempt) if reuse_attempt
    superseded_client.job_cancel(row.id) if state == "cancelling"
    @driver.job_complete(id: row.id, finalized_at: row.attempted_at + 2) if state == "completed"
    superseded_client.job_get(row.id)
  end

  def job_columns(row)
    [:attempt, :attempted_at, :attempted_by, :errors, :finalized_at, :metadata, :scheduled_at, :state].to_h do |column|
      [column, row.public_send(column)]
    end
  end

  [
    ["cancelled", -> { raise River::JobCancelError }],
    ["completed", -> {}],
    ["discarded", -> { raise "work failed" }, {max_attempts: 1}],
    ["failed", -> { raise "work failed" }],
    ["interrupted", -> { raise River::ClientRuntime::Interrupted }],
    ["snoozed", -> { raise River::JobSnoozeError.new(60) }]
  ].each do |outcome, finish, opts = {}|
    [["running", false], ["running", true], ["cancelling", false], ["completed", false]].each do |state, reuse_attempt|
      it "drops its #{outcome} result when its replacement is #{state} with reuse_attempt=#{reuse_attempt}" do
        replacement = nil
        replace = method(:replace_attempt)
        superseded_worker.define_singleton_method(:work) do |job|
          job.output = "stale output"
          replacement = replace.call(job.row, state: state, reuse_attempt: reuse_attempt)
          finish.call
        end
        row = insert_superseded_job(**opts)
        events = superseded_client.subscribe(*event_kinds)

        River::Testing.perform_job(superseded_client, row.id)

        expect(replacement.attempt).to eq(reuse_attempt ? 1 : 2)
        expect(job_columns(superseded_client.job_get(row.id))).to eq(job_columns(replacement))
        expect { events.pop(true) }.to raise_error(ThreadError)
      ensure
        events&.close
      end

      it "drops an external #{outcome} result when its replacement is #{state} with reuse_attempt=#{reuse_attempt}" do
        row = insert_superseded_job(**opts)
        claimed = @driver.job_claim(id: row.id, attempted_by: "external")
        replacement = replace_attempt(claimed, state: state, reuse_attempt: reuse_attempt)
        events = superseded_client.subscribe(*event_kinds)
        error = begin
          finish.call
          nil
        rescue => finish_error
          finish_error
        end

        superseded_client.__finish_claimed_job(claimed, error)

        expect(job_columns(superseded_client.job_get(row.id))).to eq(job_columns(replacement))
        expect { events.pop(true) }.to raise_error(ThreadError)
      ensure
        events&.close
      end
    end
  end

  def refresh_row(row, replacement)
    row.attempt = replacement.attempt
    row.attempted_at = replacement.attempted_at
  end

  it "keeps a running job's claim time when it's cleared, so that its result is stored" do
    client = superseded_client
    updated = [] #: Array[River::JobRow]
    superseded_worker.define_singleton_method(:work) do |job|
      updated << client.job_update(job.id, attempted_at: nil) << client.job_update(job.id, attempted_at: nil, state: "running")
    end
    row = insert_superseded_job

    completed = River::Testing.perform_job(client, row.id).job
    expect(updated).to all(have_attributes(attempted_at: completed.attempted_at, state: "running"))
    expect(completed).to have_attributes(attempted_at: an_instance_of(Time), state: "completed")

    expect(client.job_update(row.id, attempted_at: nil).attempted_at).to be_nil
    claimed = @driver.job_claim(id: insert_superseded_job.id, attempted_by: "client", now: Time.now.utc)
    expect(client.job_update(claimed.id, attempted_at: nil, state: "pending")).to have_attributes(attempted_at: nil, state: "pending")
  end

  # The clock may be frozen, or two claims so close that their times are the same.
  it "drops its result when its replacement was claimed at the same time" do
    replacement = nil
    replace = method(:replace_attempt)
    superseded_worker.define_singleton_method(:work) do |job|
      replace.call(job.row)
      replacement = job.client.job_update(job.id, attempted_at: job.row.attempted_at)
    end
    row = insert_superseded_job

    River::Testing.perform_job(superseded_client, row.id)

    expect(replacement).to have_attributes(attempt: 2, state: "running")
    expect(job_columns(superseded_client.job_get(row.id))).to eq(job_columns(replacement))
  end

  it "drops its result when the worker refreshes its row from the replacement" do
    replacement = nil
    replace = method(:replace_attempt)
    refresh = method(:refresh_row)
    superseded_worker.define_singleton_method(:work) do |job|
      job.output = "stale output"
      replacement = replace.call(job.row)
      refresh.call(job.row, replacement)
    end
    row = insert_superseded_job
    events = superseded_client.subscribe(*event_kinds)

    River::Testing.perform_job(superseded_client, row.id)

    expect(job_columns(superseded_client.job_get(row.id))).to eq(job_columns(replacement))
    expect { events.pop(true) }.to raise_error(ThreadError)
  ensure
    events&.close
  end

  [false, true].each do |external|
    it "drops its error when the retry policy refreshes its row from the replacement with external=#{external}" do
      replacement = nil
      replace = method(:replace_attempt)
      refresh = method(:refresh_row)
      superseded_worker.define_singleton_method(:work) { |_job| raise "work failed" }
      superseded_worker.define_singleton_method(:next_retry) do |row, _error|
        replacement = replace.call(row)
        refresh.call(row, replacement)
        Time.now + 60
      end
      row = insert_superseded_job
      events = superseded_client.subscribe(*event_kinds)

      if external
        claimed = @driver.job_claim(id: row.id, attempted_by: "external")
        superseded_client.__finish_claimed_job(claimed, RuntimeError.new("work failed"))
      else
        River::Testing.perform_job(superseded_client, row.id)
      end

      expect(job_columns(superseded_client.job_get(row.id))).to eq(job_columns(replacement))
      expect { events.pop(true) }.to raise_error(ThreadError)
    ensure
      events&.close
    end
  end

  it "drops output added after completing in a transaction when its row is refreshed from the replacement" do
    driver = @driver
    refresh = method(:refresh_row)
    replacement = nil
    superseded_worker.define_singleton_method(:work) do |job|
      driver.transaction { job.client.job_complete_tx(job) }
      job.client.job_retry(job.row.id)
      claimed = driver.job_claim(id: job.row.id, attempted_by: "replacement", now: job.row.attempted_at + 1)
      driver.job_complete(id: claimed.id, finalized_at: claimed.attempted_at + 1)
      replacement = job.client.job_get(claimed.id)
      refresh.call(job.row, replacement)
      job.output = "stale output"
    end
    row = insert_superseded_job
    events = superseded_client.subscribe(*event_kinds)

    River::Testing.perform_job(superseded_client, row.id)

    expect(replacement).to have_attributes(attempt: 2, state: "completed")
    expect(job_columns(superseded_client.job_get(row.id))).to eq(job_columns(replacement))
    expect { events.pop(true) }.to raise_error(ThreadError)
  ensure
    events&.close
  end

  [false, true].each do |reuse_attempt|
    it "can't complete its replacement in a transaction after a checkpoint with reuse_attempt=#{reuse_attempt}" do
      driver = @driver
      replace = method(:replace_attempt)
      checkpointed = completion_error = nil
      superseded_worker.define_singleton_method(:work) do |job|
        replace.call(job.row, reuse_attempt: reuse_attempt)
        job.resumable_step("first") { job.resumable_checkpoint }
        checkpointed = job.client.job_get(job.row.id)
        job.output = "stale output"
        begin
          driver.transaction { job.client.job_complete_tx(job) }
        rescue River::Error => error
          completion_error = error
        end
      end
      row = insert_superseded_job
      events = superseded_client.subscribe(*event_kinds)

      River::Testing.perform_job(superseded_client, row.id)

      expect(completion_error&.message).to eq("job attempt is no longer current")
      expect(job_columns(superseded_client.job_get(row.id))).to eq(job_columns(checkpointed))
      expect { events.pop(true) }.to raise_error(ThreadError)
    ensure
      events&.close
    end
  end

  it "can't complete its replacement in a transaction when its row is refreshed from the replacement" do
    completion_error = replacement = nil
    driver = @driver
    refresh = method(:refresh_row)
    replace = method(:replace_attempt)
    superseded_worker.define_singleton_method(:work) do |job|
      replacement = replace.call(job.row)
      refresh.call(job.row, replacement)
      job.output = "stale output"
      driver.transaction { job.client.job_complete_tx(job) }
    rescue River::Error => error
      completion_error = error
    end
    row = insert_superseded_job

    River::Testing.perform_job(superseded_client, row.id)

    expect(completion_error&.message).to eq("job attempt is no longer current")
    expect(job_columns(superseded_client.job_get(row.id))).to eq(job_columns(replacement))
  end

  [[1, 3, "retryable"], [3, 1, "discarded"]].each do |max_attempts, new_max_attempts, state|
    it "is #{state} if its limit changes from #{max_attempts} to #{new_max_attempts} attempts while it's worked" do
      superseded_worker.define_singleton_method(:work) do |job|
        job.row.max_attempts = job.client.job_update(job.id, max_attempts: new_max_attempts).max_attempts
        raise "work failed"
      end
      superseded_worker.define_singleton_method(:next_retry) { |_row, _error| Time.now + 60 }
      row = insert_superseded_job(max_attempts: max_attempts)

      River::Testing.perform_job(superseded_client, row.id)

      expect(superseded_client.job_get(row.id)).to have_attributes(max_attempts: new_max_attempts, state: state)
    end
  end

  context "with a finalization hook that deletes jobs" do
    let(:superseded_plugins) do
      plugin = Object.new
      plugin.define_singleton_method(:job_finalize) { |_job, _state| :delete }
      [plugin]
    end

    ["running", "cancelling"].each do |state|
      it "doesn't delete a job whose replacement attempt is #{state}" do
        replacement = nil
        replace = method(:replace_attempt)
        superseded_worker.define_singleton_method(:work) { |job| replacement = replace.call(job.row, state: state) }
        row = insert_superseded_job

        River::Testing.perform_job(superseded_client, row.id)

        expect(job_columns(superseded_client.job_get(row.id))).to eq(job_columns(replacement))
      end
    end
  end

  it "stores results from drivers' own callers without an expected attempt" do
    rows = Array.new(3) { @driver.job_claim(id: insert_superseded_job.id, attempted_by: "test") }

    expect(@driver.job_complete(id: rows[0].id, finalized_at: Time.now.utc).state).to eq("completed")
    expect(@driver.job_delete_if_running(rows[1].id)).to be(true)
    expect(@driver.job_set_state_if_running(id: rows[2].id, state: "available").state).to eq("available")
  end

  it "reports a cancellation only to the attempt it applies to" do
    row = insert_superseded_job
    claimed = @driver.job_claim(id: row.id, attempted_by: "test")
    replace_attempt(claimed, state: "cancelling")
    current = superseded_client.job_get(row.id)

    expect(@driver.job_complete(id: row.id, expected_job: claimed, finalized_at: Time.now.utc)).to be_nil
    expect(@driver.job_delete_if_running(row.id, expected_job: claimed)).to be(false)
    expect(@driver.job_complete(id: row.id, expected_job: current, finalized_at: Time.now.utc)).to eq(:cancelled)
    expect(@driver.job_delete_if_running(row.id, expected_job: current)).to eq(:cancelled)
  end
end
