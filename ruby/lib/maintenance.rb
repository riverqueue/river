# frozen_string_literal: true

module River
  # Elects one leader among the clients of a database, and runs its maintenance
  # services. Renewing leadership and each service have their own threads, so a
  # slow service holds up neither the others nor the renewal. Intervals, time
  # limits, and the batch sizes for cleaning up and rescuing are those of River
  # for Go.
  class Maintenance # :nodoc:
    BATCH_PAUSE = 0.05..1.0
    BATCH_TIMEOUT = 30
    CUSTOM_SERVICE_INTERVAL = 5
    ELECTION_INTERVAL = 5
    ELECTION_JITTER = 0.0..1.0
    ELECTION_TIMEOUT = 5
    JOB_CLEANER_INTERVAL = 30
    JOB_RESCUER_INTERVAL = 30
    JOB_SCHEDULER_INTERVAL = 5
    LEASE_DURATION = 15
    # How long before its lease expires a leader that couldn't renew it stops.
    LEASE_SAFETY_MARGIN = 1
    NOTIFICATION_CLEANER_INTERVAL = 60
    NOTIFICATION_RETENTION_PERIOD = 300
    QUEUE_CLEANER_INTERVAL = 3_600
    QUEUE_RETENTION_PERIOD = 86_400
    RESIGN_ATTEMPTS = 3
    # How long to wait before running a service again that should have kept
    # running, or a periodic job's schedule that failed.
    RETRY_INTERVAL = 5
    # Services start at different times to spread their load.
    START_DELAY = 0.0..1.0
    # Followers wait for a moment before they replace a leader that resigned, so
    # that they don't all bid at once.
    VACANCY_DELAY = 0.0..0.05

    # How many rows a service handles at a time. A database that's too slow for
    # the usual number a few times in a row gets fewer from then on, since it's
    # likely to stay slow.
    class BatchSize
      DEFAULT = 10_000
      REDUCED = 1_000
      TIMEOUT_LIMIT = 3
      TIMEOUT_WINDOW = 600

      def initialize
        @reduced = false
        @timeouts = []
      end

      def current
        @reduced ? REDUCED : DEFAULT
      end

      def succeeded
        @timeouts.clear
      end

      def timed_out(now)
        @timeouts.reject! { |time| time < now - TIMEOUT_WINDOW }
        @timeouts << now
        @reduced ||= @timeouts.length >= TIMEOUT_LIMIT
      end
    end

    # A period of leadership, and the services running during it. Once it ends,
    # whether by a call to #stop or because its time ran out, it stays that way.
    class Term
      # Raised instead of starting a statement after the term ended.
      class Ended < StandardError; end

      # Identifies the term in the database, together with the client's ID.
      attr_reader :elected_at

      # +trusted_until+ is when another client may become leader unless the term
      # is extended, by the monotonic clock.
      def initialize(elected_at, trusted_until)
        # Separate from the other, as cancelling a statement uses the network.
        @cancellation_mutex = Mutex.new
        @cancellations = {}
        @condition = ConditionVariable.new
        @elected_at = elected_at
        @mutex = Mutex.new
        @stopped = false
        @trusted_until = trusted_until
      end

      def active?
        remaining.positive?
      end

      # Cancels the term's statements. One that's about to start isn't cancelled,
      # so call this until the services have stopped.
      def cancel_statements
        @cancellation_mutex.synchronize do
          @cancellations.each_value do |cancellation|
            cancellation.call
          rescue
            # The statement's connection is broken, so it ends on its own.
          end
        end
      end

      # Runs a block whose statement the +cancellation+ cancels if the term ends.
      def cancellable(cancellation)
        @cancellation_mutex.synchronize { @cancellations[Thread.current] = cancellation }
        ensure_active
        yield
      ensure
        # A cancellation that's under way finishes first. Otherwise, it could
        # reach the next statement on the connection, which isn't ours.
        @cancellation_mutex.synchronize { @cancellations.delete(Thread.current) }
      end

      def ensure_active
        raise Ended, "the client isn't the leader anymore" unless active?
      end

      # Returns whether the term was still going and now lasts longer. Services
      # that noticed its end have already stopped.
      def extend_until(trusted_until)
        @mutex.synchronize do
          next false unless remaining_locked.positive?

          @trusted_until = trusted_until
          true
        end
      end

      # How many seconds the term lasts unless it's extended.
      def remaining
        @mutex.synchronize { remaining_locked }
      end

      # Sleeps until the time is up, the term ends, or the block returns true. The
      # block is called again after each call to #wake. Returns whether the term
      # is still going.
      def sleep(duration)
        deadline = monotonic_now + duration
        @mutex.synchronize do
          until @stopped
            remaining = [deadline, @trusted_until].min - monotonic_now
            break if !remaining.positive? || (block_given? && yield)

            @condition.wait(@mutex, remaining)
          end
        end
        active?
      end

      # Ends the term without waiting for anything. Its statements go on until
      # they're cancelled.
      def stop
        @mutex.synchronize do
          @stopped = true
          @condition.broadcast
        end
      end

      # Whether no other client can have become leader by itself yet, even if the
      # term was stopped.
      def trusted?
        @mutex.synchronize { @trusted_until > monotonic_now }
      end

      def wake
        @mutex.synchronize { @condition.broadcast }
      end

      private def monotonic_now
        Process.clock_gettime(Process::CLOCK_MONOTONIC)
      end

      # Call with `@mutex` held.
      private def remaining_locked
        @stopped ? 0.0 : @trusted_until - monotonic_now
      end
    end

    # +stuck_job_outcome+ decides what happens to a job that may be stuck. Called
    # with the job, the error to record, and the time, it returns the job's new
    # state and the time of its next attempt, if any, or nil to leave it alone.
    def initialize(client:, config:, driver:, periodic_jobs:, stuck_job_outcome:)
      # Kept between terms, as in Go.
      @batch_sizes = %i[job_cleaner job_rescuer job_scheduler notification_cleaner queue_cleaner].to_h { |name| [name, BatchSize.new] }
      @client = client
      @condition = ConditionVariable.new
      @config = config
      @driver = driver
      @mutex = Mutex.new
      @periodic_jobs = periodic_jobs
      @resign_requested = false
      @service_threads = []
      @stopping = false
      @stuck_job_outcome = stuck_job_outcome
      @term = nil
      @thread = nil
      @vacated = false
    end

    def healthy?
      @mutex.synchronize { @thread.nil? || @thread.alive? }
    end

    # Waits for maintenance to end after #stop, and allows it to start again.
    def join
      @mutex.synchronize { @thread }&.join
      @mutex.synchronize do
        @stopping = false
        @thread = nil
      end
    end

    # Another client is no longer leader, so this one can try to become it.
    def leadership_vacated
      @mutex.synchronize do
        @vacated = true
        @condition.broadcast
      end
    end

    def periodic_jobs_changed
      @mutex.synchronize { @term }&.wake
    end

    # Lets another client become leader, if this client is it.
    def request_resign
      @mutex.synchronize do
        if @term
          @resign_requested = true
          @condition.broadcast
        end
      end
    end

    # Whether the current thread is running maintenance, such as a custom service.
    def running_here?
      @mutex.synchronize { @thread == Thread.current || @service_threads.include?(Thread.current) }
    end

    def start
      @mutex.synchronize { @thread ||= Thread.new { run } }
    end

    # Asks maintenance to end without waiting for it. Its own thread cancels what
    # the services are running, which may take a while on a slow network.
    def stop
      term = @mutex.synchronize do
        @stopping = true
        @condition.broadcast
        @term
      end
      term&.stop
    end

    private def backoff(errors, reset_after: 7)
      (2.0**((errors - 1) % reset_after)) * random(0.9..1.1)
    end

    private def clean_jobs(term)
      retention_periods = {
        JOB_STATE_CANCELLED => @config.cancelled_job_retention_period,
        JOB_STATE_COMPLETED => @config.completed_job_retention_period,
        JOB_STATE_DISCARDED => @config.discarded_job_retention_period
      }
      in_batches(term, :job_cleaner) do |max|
        sized(term, :job_cleaner) { @driver.job_delete_finalized(max: max, now: Time.now.utc, retention: retention_periods) }
      end
    end

    private def clean_notifications(term)
      horizon = Time.now.utc - NOTIFICATION_RETENTION_PERIOD
      in_batches(term, :notification_cleaner) do |max|
        sized(term, :notification_cleaner) { @driver.notification_delete_before(horizon: horizon, max: max) }
      end
    end

    private def clean_queues(term)
      in_batches(term, :queue_cleaner) do |max|
        sized(term, :queue_cleaner) { @driver.queue_delete_expired(max: max, retention: QUEUE_RETENTION_PERIOD) }
      end
    end

    # Inserts periodic jobs as they become due until the term ends.
    private def enqueue_periodic_jobs(term)
      @periodic_jobs.__restart(Time.now.utc)
      loop do
        version = @periodic_jobs.__version
        insert_periodic_jobs(term, Time.now.utc)
        next_at = @periodic_jobs.__next_at
        delay = next_at ? next_at - Time.now.utc : Float::INFINITY
        break unless term.sleep(delay) { @periodic_jobs.__version != version }
      end
    end

    # Calls the block with a batch size until it returns that it handled fewer
    # rows than that, which means that there are no more.
    private def in_batches(term, service)
      batch_size = @batch_sizes.fetch(service)
      loop do
        max = batch_size.current
        count = yield max
        break if count < max || !term.sleep(random(BATCH_PAUSE))
      end
    end

    private def insert_periodic_jobs(term, now)
      due = @periodic_jobs.__due_with_times(now) do |job, error|
        @config.logger.error("River periodic job schedule failed (id=#{job.id.inspect}): #{error.full_message}")
      end
      due.each do |periodic_job, scheduled_at|
        # Another client may be leader by now, and insert these jobs itself.
        break unless term.active?

        value = periodic_job.constructor.call
        next unless value

        args, opts = value.is_a?(Array) ? value : [value, nil]
        opts = (opts || InsertOpts.new).dup
        opts.metadata = (opts.metadata || {}).merge("periodic" => true)
        opts.metadata["river:periodic_job_id"] = periodic_job.id if periodic_job.id && !periodic_job.id.empty?
        limited(term) do
          @client.__insert_with_default_scheduled_at(args, opts, scheduled_at)
          # An insertion hook may have taken a while. On Postgres, this undoes the
          # insertion.
          term.ensure_active
        end
      rescue Exception => error # standard:disable Lint/RescueException
        # Whatever the application raises, the other jobs are still due.
        @config.logger.error("River periodic job failed to insert: #{error.full_message}") if term.active?
      end
    end

    # Renews leadership until it's lost or given up. Returns whether it's lost to
    # another client, and so can't be released.
    private def keep_leadership(term)
      delay = Float(ELECTION_INTERVAL)
      errors = 0
      while wait_as_leader(delay)
        started_at = monotonic_now
        timeout = [term.remaining, ELECTION_TIMEOUT].min
        unless timeout.positive?
          @config.logger.warn("River client stops leading because it couldn't renew its leadership in time")
          break
        end

        begin
          renewed = @driver.with_statement_limit(timeout) do
            @driver.leader_renew(@config.id, elected_at: term.elected_at, ttl: LEASE_DURATION)
          end
          return true unless renewed

          # Don't wait if the answer came too late to keep leading.
          delay = term.extend_until(trusted_until(started_at)) ? Float(ELECTION_INTERVAL) : 0.0
          errors = 0
        rescue => error
          errors += 1
          delay = [backoff(errors, reset_after: 3), term.remaining].min
          @config.logger.error("River leadership renewal failed: #{error.full_message}")
        end
      end
      false
    end

    # Runs the services until this client stops leading. They have all returned
    # by the end, so that those of two terms never overlap.
    private def lead(term)
      term_lost = false
      @mutex.synchronize do
        @resign_requested = @vacated = false
        @term = term
      end
      begin
        start_services(term)
        term_lost = keep_leadership(term)
      ensure
        term.stop
        @mutex.synchronize { @term = nil }
        # Before resigning, which can take a while, even if the lease ran out.
        term.cancel_statements
        # Repeatedly, for statements that are about to start. Another client runs
        # the same services once this one resigns, and custom services can't be
        # interrupted, so let them finish first unless the lease runs out.
        @service_threads.each { |thread| term.cancel_statements until thread.join(0.1) || !term.trusted? }
        resign(term) unless term_lost
        @service_threads.each { |thread| term.cancel_statements until thread.join(0.1) }
        @mutex.synchronize { @service_threads = [] }
      end
    end

    # Limits statements by time and to the term. Raises an error if it's over.
    private def limited(term, &block)
      term.ensure_active
      @driver.with_statement_limit(BATCH_TIMEOUT, term, &block)
    end

    private def log_service_error(name, error)
      @config.logger.error("River maintenance service failed (#{name}): #{error.full_message}")
    end

    private def monotonic_now
      Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end

    private def random(range)
      range.begin + rand * (range.end - range.begin)
    end

    # Rebuilds each index that exists, one after the other.
    private def rebuild_indexes(term)
      indexes = @driver.indexes
      begin
        names = indexes.existing(@config.reindexer_index_names)
        missing = @config.reindexer_index_names - names
        unless missing.empty?
          @config.logger.warn("River can't rebuild indexes that don't exist; run migrations or change reindexer_index_names: #{missing.join(", ")}")
        end
        names.each do |name|
          break unless term.active?

          rebuild_index(term, indexes, name)
        rescue => error
          @config.logger.error("River couldn't rebuild index #{name}: #{error.full_message}") if term.active?
        end
      ensure
        indexes.close
      end
    end

    private def rebuild_index(term, indexes, name)
      # A rebuild that didn't finish leaves an unfinished copy of the index. The
      # next one would probably fail as well, so leave it to an operator instead
      # of putting the same load on the database each time.
      unfinished = indexes.unfinished(name)
      unless unfinished.empty?
        @config.logger.warn("River doesn't rebuild index #{name} because an earlier rebuild didn't finish; drop what it left first: #{unfinished.join(", ")}")
        return
      end

      begin
        indexes.rebuild(name, timeout: @config.reindexer_timeout) { term.active? }
      rescue
        # The rebuild would have worked with more time, so clean up after it.
        indexes.unfinished(name).each { |copy| indexes.drop(copy) } unless term.active?
        raise
      end
      @config.logger.info("River rebuilt index #{name}")
    end

    # Rebuilds indexes as scheduled until the term ends.
    private def rebuild_indexes_on_schedule(term)
      # Its schedule works like that of a periodic job.
      schedule = PeriodicJob.new(schedule: @config.reindexer_schedule) {}
      next_at = schedule.next_at(Time.now.utc)
      while term.active?
        while (delay = next_at - Time.now.utc).positive?
          return unless term.sleep(delay)
        end
        rebuild_indexes(term)
        # Like Go, continue from the scheduled time to skip no run.
        next_at = schedule.next_at(next_at)
      end
    end

    private def rescue_stuck_jobs(term)
      after_id = 0
      horizon = Time.now.utc - @config.rescue_stuck_jobs_after
      in_batches(term, :job_rescuer) do |max|
        # Finding jobs and updating them count as one batch. A batch that's too
        # large to update in time would otherwise never get smaller.
        counting_timeouts(:job_rescuer) do
          ids = rescue_batch(term, after_id: after_id, horizon: horizon, max: max)
          after_id = ids.last || after_id
          ids.length
        end
      end
    end

    # Returns the IDs of the stuck jobs it found, including any that it left alone.
    private def rescue_batch(term, after_id:, horizon:, max:)
      ids, jobs = limited(term) do
        @driver.job_get_stuck(after_id: after_id, horizon: horizon, max: max) do |id, error|
          @config.logger.error("River can't rescue stuck job #{id} because it can't be read: #{error.full_message}")
        end
      end
      now = Time.now.utc
      rescues = jobs.filter_map do |job|
        # Worker timeouts and retry policies are the application's, and may be slow.
        break unless term.active?

        # They may also change the job.
        id = job.id
        error = AttemptError.new(at: now, attempt: job.attempt, error: "Stuck job rescued by JobRescuer", trace: "")
        state, scheduled_at = @stuck_job_outcome.call(job, error, now)
        {error: error, id: id, scheduled_at: scheduled_at, state: state} if state
      rescue Exception => error # standard:disable Lint/RescueException
        # Whatever the application raises, the other jobs still get rescued.
        @config.logger.error("River can't rescue stuck job #{id}: #{error.full_message}")
        nil
      end
      limited(term) { @driver.job_rescue_many(rescues, horizon: horizon, now: now) } if rescues&.any?
      ids
    end

    private def resign(term)
      1.upto(RESIGN_ATTEMPTS) do |attempt|
        # Allows more time with each attempt.
        @driver.with_statement_limit(attempt) { @driver.leader_release(@config.id, elected_at: term.elected_at) }
        break
      rescue => error
        @config.logger.error("River couldn't release its leadership: #{error.full_message}")
        sleep(backoff(attempt)) if attempt < RESIGN_ATTEMPTS
      end
    end

    # Takes part in elections, and leads after winning one, until stopped.
    private def run
      errors = 0
      until @mutex.synchronize { @stopping }
        begin
          started_at = monotonic_now
          elected_at = @driver.with_statement_limit(ELECTION_TIMEOUT) { @driver.leader_acquire(@config.id, ttl: LEASE_DURATION) }
          errors = 0
          if elected_at
            lead(Term.new(elected_at, trusted_until(started_at)))
            # After resigning on request, give others time to take over. In Go, the
            # client bids again right away and usually wins.
            next unless @mutex.synchronize { @resign_requested }
          end
          wait_as_follower(ELECTION_INTERVAL + random(ELECTION_JITTER))
        rescue => error
          errors += 1
          @config.logger.error("River leader election failed: #{error.full_message}")
          wait_as_follower(backoff(errors))
        end
      end
    end

    # Also schedules the jobs that come due before the next run. Workers leave them
    # alone until then, so this only keeps them from starting late.
    private def schedule_jobs(term)
      in_batches(term, :job_scheduler) do |max|
        sized(term, :job_scheduler) { @driver.job_schedule(now: Time.now.utc + JOB_SCHEDULER_INTERVAL, max: max) }
      end
    end

    # Limits statements like #limited, and makes the service's batches smaller if
    # they take too long a few times in a row.
    private def sized(term, service, &block)
      counting_timeouts(service) { limited(term, &block) }
    end

    private def counting_timeouts(service)
      result = yield
      @batch_sizes.fetch(service).succeeded
      result
    rescue Driver::StatementTimeoutError
      @batch_sizes.fetch(service).timed_out(monotonic_now)
      raise
    end

    # Runs the block right away and then at the interval, until the term ends. A
    # run that takes longer than that is followed by the next one.
    private def start_service(term, name, interval, &run)
      thread = Thread.new do
        next unless term.sleep(random(START_DELAY))

        loop do
          started_at = monotonic_now
          begin
            run.call
          rescue Exception => error # standard:disable Lint/RescueException
            # Not only a StandardError, as a service that ends is gone until the
            # next term. The thread can still be killed.
            log_service_error(name, error) if term.active?
          end
          break unless term.sleep(started_at + interval - monotonic_now)
        end
      end
      @mutex.synchronize { @service_threads << thread }
    end

    private def start_services(term)
      start_service(term, "job cleaner", JOB_CLEANER_INTERVAL) { clean_jobs(term) }
      start_service(term, "job rescuer", JOB_RESCUER_INTERVAL) { rescue_stuck_jobs(term) }
      start_service(term, "job scheduler", JOB_SCHEDULER_INTERVAL) { schedule_jobs(term) }
      start_service(term, "periodic job enqueuer", RETRY_INTERVAL) { enqueue_periodic_jobs(term) }
      unless @config.reindexer_index_names.empty?
        start_service(term, "index rebuilder", RETRY_INTERVAL) { rebuild_indexes_on_schedule(term) }
      end
      start_service(term, "queue cleaner", QUEUE_CLEANER_INTERVAL) { clean_queues(term) }
      if @driver.migration_backend == :sqlite
        start_service(term, "notification cleaner", NOTIFICATION_CLEANER_INTERVAL) { clean_notifications(term) }
      end
      @config.maintenance_services.each do |service|
        start_service(term, service.class.to_s, CUSTOM_SERVICE_INTERVAL) { service.run(@client, @driver, Time.now.utc) }
      end
    end

    private def trusted_until(attempt_started_at)
      attempt_started_at + LEASE_DURATION - LEASE_SAFETY_MARGIN
    end

    # Waits for the next election, or until a leader resigns.
    private def wait_as_follower(duration)
      deadline = monotonic_now + duration
      vacated = @mutex.synchronize do
        until @stopping || @vacated || (remaining = deadline - monotonic_now) <= 0
          @condition.wait(@mutex, remaining)
        end
        @vacated.tap { @vacated = false }
      end
      sleep(random(VACANCY_DELAY)) if vacated
    end

    # Returns whether to keep leading, rather than stop or resign.
    private def wait_as_leader(duration)
      deadline = monotonic_now + duration
      @mutex.synchronize do
        until @stopping || @resign_requested || (remaining = deadline - monotonic_now) <= 0
          @condition.wait(@mutex, remaining)
        end
        !@stopping && !@resign_requested
      end
    end
  end
end
