# frozen_string_literal: true

require "logger"

module MaintenanceHelpers
  # Has a worker for every kind.
  class AnyWorkers < River::Workers
    def [](kind) = super || Object.new

    def include?(_kind) = true
  end

  # Changes constants of River::Maintenance until the example ends.
  def maintenance_constants(**values)
    @maintenance_constants ||= {}
    values.each do |name, value|
      original = replace_maintenance_constant(name, value)
      @maintenance_constants[name] = original unless @maintenance_constants.key?(name)
    end
  end

  def restore_maintenance_constants
    @maintenance_constants.each { |name, value| replace_maintenance_constant(name, value) }
  end

  # Makes services handle fewer rows at a time, and not pause in between.
  def small_batches
    maintenance_constants(BATCH_PAUSE: 0.0..0.0, DEFAULT: 2)
  end

  private def replace_maintenance_constant(name, value)
    owner = (name == :DEFAULT) ? River::Maintenance::BatchSize : River::Maintenance
    owner.send(:remove_const, name).tap { owner.const_set(name, value) }
  end

  # Inserts the periodic jobs of a client's runtime that are due.
  def insert_periodic_jobs(runtime, now = Time.now.utc + 1, term: maintenance_term)
    runtime.instance_variable_get(:@maintenance).send(:insert_periodic_jobs, term, now)
  end

  def maintenance_term(elected_at: Time.now.utc, duration: 60)
    River::Maintenance::Term.new(elected_at, Process.clock_gettime(Process::CLOCK_MONOTONIC) + duration)
  end

  # Reads a job whose columns may be malformed.
  def read_job(driver, id)
    columns = driver.send(:runtime_job_columns)
    driver.send(:runtime_decode_job, driver.send(:runtime_query_rows, "SELECT #{columns} FROM river_job WHERE id = #{id}").first)
  rescue River::JobRowDecodeError => error
    error.job
  end

  # Rescues one batch of stuck jobs like a leader, except that the jobs' timeout
  # is a second. Returns how many jobs it decided to rescue.
  def rescue_stuck(driver, horizon:, now: Time.now.utc, max: 1_000, **options)
    config = River::Config.new(job_timeout: 1, logger: Logger.new(nil), workers: AnyWorkers.new, **options)
    runtime = River::Client.new(driver, config: config).instance_variable_get(:@runtime)
    _ids, jobs = driver.job_get_stuck(horizon: horizon, max: max) { |_id, error| raise error }
    rescues = jobs.filter_map do |job|
      error = River::AttemptError.new(at: now, attempt: job.attempt, error: "Stuck job rescued by JobRescuer", trace: "")
      state, scheduled_at = runtime.send(:stuck_job_outcome, job, error, now)
      {error: error, id: job.id, scheduled_at: scheduled_at, state: state} if state
    end
    driver.job_rescue_many(rescues, horizon: horizon, now: now)
    rescues.length
  end
end

RSpec.configure do |config|
  config.include MaintenanceHelpers

  # Services start right away.
  config.before { maintenance_constants(START_DELAY: 0.0..0.0) }
  config.after { restore_maintenance_constants }
end
