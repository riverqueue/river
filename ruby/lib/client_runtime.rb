# frozen_string_literal: true

require "timeout"

module River
  class ClientRuntime
    class Interrupted < StandardError; end

    # How often producers update their queue's row, in seconds, like River for Go.
    QUEUE_REPORT_INTERVAL = 600
    private_constant :QUEUE_REPORT_INTERVAL

    # Keep wall time for queue latency and error timestamps, and monotonic time
    # for execution and completion durations. Externally executed jobs start
    # with no locally observed execution time. Snapshot queue latency before
    # retries, snoozes, or application code change the job's schedule.
    class JobTiming
      attr_accessor :finished_monotonic
      attr_reader :queue_wait_duration, :started_at, :started_monotonic

      def initialize(started_at, started_monotonic, scheduled_at)
        @queue_wait_duration = started_at - scheduled_at
        @started_at = started_at
        @finished_monotonic = @started_monotonic = started_monotonic
      end
    end

    # IDs per query for cancellation requests, like Go.
    CANCELLATION_POLL_BATCH_SIZE = 1_000
    # How often to try to store a result before giving up or, while the client runs
    # and the database didn't reject it, starting over.
    SAVE_TRIES = 3
    # Seconds between checks of running jobs for cancellation requests.
    CANCELLATION_POLL_INTERVAL = 2
    # The same while notifications arrive, in case one is lost.
    CANCELLATION_POLL_INTERVAL_LISTENING = 60

    # What code of the application may raise when it's asked about a job. That
    # only matters to this job, unlike signals and the like.
    CALLBACK_ERRORS = [StandardError, NoMemoryError, ScriptError, SystemExit, SystemStackError].freeze
    private_constant :CALLBACK_ERRORS

    # Seconds that a `work_end` hook gets even if the worker left it less.
    END_HOOK_MIN_TIMEOUT = 0.1
    private_constant :END_HOOK_MIN_TIMEOUT

    # Go marks cancelled jobs with such a time.
    RFC3339_TIME = /\A(\d{4})-(\d{2})-(\d{2})T(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d+)?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)\z/
    private_constant :RFC3339_TIME

    attr_reader :periodic_jobs

    def initialize(client, driver, config)
      @client = client
      @condition = ConditionVariable.new
      # Whether a job began whose cancellation the last check may have missed.
      @cancellation_check_missed_jobs = false
      @config = config
      @driver = driver
      @fetching_queues = {}
      @last_listening_session = 0
      # The last attempt that started of each job in `@running`, by job ID.
      # Cancellations are meant for it, and not for earlier ones.
      @latest_attempts = {}
      # Identifies the period for which notifications have arrived without
      # interruption. Nil while they don't, such as while reconnecting.
      @listening_session = nil
      @mutex = Mutex.new
      @notifications_disabled = false
      @producer_threads = {}
      @queue_configs = config.queues.dup
      @queue_generations = Hash.new(0)
      @queue_paused = {}
      # When each producer last read its queue's row. Without an entry, it reads
      # the row again before its next fetch.
      @queue_refreshed_at = {}
      # When each producer last updated its queue's row to show that it's in use.
      @queue_reported_at = {}
      @removed_queues = {}
      # Every attempt being worked, by its thread. A job can start again while an
      # earlier attempt of it still runs, such as after a rescue.
      @running = {}
      @started = false
      @stopped = true
      @subscriptions = []
      @threads = []
      @periodic_jobs = PeriodicJobBundle.new(config.periodic_jobs,
        enabled: !config.leader_election_disabled, wake: method(:periodic_jobs_changed))
      @maintenance = Maintenance.new(client: client, config: config, driver: driver,
        periodic_jobs: @periodic_jobs, stuck_job_outcome: method(:stuck_job_outcome))
    end

    def finish_claimed(row, error = nil)
      timing = JobTiming.new(row.attempted_at || Time.now.utc, monotonic_now, row.scheduled_at)
      job = Job.new(@client, row)
      row = job.__claimed_row
      case error
      when nil
        now = Time.now.utc
        completed = @driver.job_complete(id: row.id, expected_job: row, finalized_at: now, now: now)
        publish(EVENT_JOB_COMPLETED, completed, timing) if completed
      when JobCancelError
        finish_failed(row, job, error, timing, cancelled: true)
      when JobSnoozeError
        finish_snoozed(row, job, error, timing)
      when Interrupted
        finish_interrupted(row, job, timing)
      else
        worker = begin
          resolve_worker(row.kind) if !row.__decode_error && @config.workers.include?(row.kind)
        rescue *CALLBACK_ERRORS => worker_error
          @config.logger.error("River worker initialization failed during finalization: #{worker_error.full_message}")
          nil
        end
        finish_failed(row, job, error, timing, worker: worker)
      end
    end

    def perform_job(id, allow_scheduled: false)
      @mutex.synchronize do
        raise ClientAlreadyStartedError, "synchronous execution requires an idle, stopped client" if @started || @performing

        @performing = true
        @stop_requested = false
      end

      begin
        row = @driver.job_claim(id: id, allow_scheduled: allow_scheduled, attempted_by: @config.id)
        raise ArgumentError, "job #{id} is missing, not runnable, or scheduled in the future" unless row

        @mutex.synchronize { track_attempt(Thread.current, row) }
        outcome, error = execute(row)
        final_row = begin
          @driver.job_get_by_id(id)
        rescue JobRowDecodeError => decode_error
          decode_error.job
        end
        [final_row, error, outcome]
      ensure
        @mutex.synchronize { @performing = false }
      end
    end

    # Applies and publishes a queue's state. Returns whether it changed.
    def publish_queue(kind, queue)
      event = Event.new(kind, nil, queue, nil)
      subscriptions = @mutex.synchronize do
        paused = kind == EVENT_QUEUE_PAUSED
        return false if @queue_paused[queue.name] == paused

        @queue_paused[queue.name] = paused
        @subscriptions.dup
      end
      subscriptions.each { |subscription| subscription.publish(event) }
      true
    end

    def healthy?
      @mutex.synchronize do
        @stop_requested || (@producer_threads.all? { |name, thread| @removed_queues[name] || thread.alive? } &&
          @maintenance.healthy? &&
          (!@notification_thread || @notifications_disabled || @notification_thread.alive?))
      end
    end

    def interrupt_workers
      @mutex.synchronize do
        @running.values.each { |entry| entry[:thread].raise(Interrupted) if entry[:working] }
      end
    end

    def queue_add(name, queue_config)
      name = name.to_s
      queue_config = QueueConfig.new(max_workers: queue_config) unless queue_config.is_a?(QueueConfig)
      raise ArgumentError, "invalid queue name: #{name.inspect}" unless name.match?(QUEUE_NAME_REGEX) && name.length < 128

      queue_config.resolved_fetch_poll_interval(@config)
      should_start = @mutex.synchronize do
        raise ArgumentError, "queue is already configured: #{name}" if @queue_configs.key?(name)

        @queue_configs[name] = queue_config
        @removed_queues.delete(name)
        @started && !@stop_requested
      end

      if should_start
        begin
          start_producer(name, queue_config)
        rescue
          @mutex.synchronize do
            if @queue_configs[name].equal?(queue_config) && !@producer_threads.key?(name)
              @queue_configs.delete(name)
            end
          end
          raise
        end
        start_maintenance
      end

      wake
      queue_config
    end

    def queue_remove(name)
      name = name.to_s
      producer = @mutex.synchronize do
        raise NotFoundError, "queue is not configured: #{name}" unless @queue_configs.key?(name)
        if @producer_threads[name] == Thread.current || @running.any? { |_thread, entry| entry[:queue] == name && entry[:thread] == Thread.current }
          raise ThreadError, "cannot remove a queue from its own worker or producer"
        end

        @removed_queues[name] = true
        @condition.broadcast
        @producer_threads[name]
      end

      producer&.join
      running = @mutex.synchronize do
        @running.values.filter_map { |entry| entry[:thread] if entry[:queue] == name }
      end
      running.each(&:join)

      @mutex.synchronize do
        @queue_configs.delete(name)
        @producer_threads.delete(name)
      end

      true
    end

    def start
      @driver.init_driver if @driver.respond_to?(:init_driver)
      @mutex.synchronize do
        raise ClientAlreadyStartedError, "client is already started" if @started || @performing

        @queue_paused.clear
        @started = true
        @stop_requested = false
        @stopped = false
      end

      begin
        start_notifications
        start_cancellation_polling
        queues = @mutex.synchronize { @queue_configs.dup }
        queues.each { |name, queue_config| start_producer(name, queue_config) }
        start_maintenance unless @queue_configs.empty? && @periodic_jobs.empty? && @config.maintenance_services.empty?

        self
      rescue
        stop(cancel: true)
        raise
      end
    end

    # Whether a producer reads this queue's row, and publishes its changes.
    def producing?(queue)
      @mutex.synchronize { @producer_threads.key?(queue) }
    end

    # Makes producers read a queue's row again, or every queue's with +"*"+.
    def refresh_queues(queue = "*")
      @mutex.synchronize { @queue_refreshed_at.delete_if { |name, _| queue == "*" || queue == name } }
      wake_queue(queue)
    end

    def started?
      @mutex.synchronize { @started }
    end

    def stop(cancel: false, wait: true)
      threads = @mutex.synchronize do
        return self if @stopped
        if wait && (@threads.include?(Thread.current) || @maintenance.running_here? || @running.any? { |_thread, entry| entry[:thread] == Thread.current })
          raise ThreadError, "cannot wait for client stop from its own runtime thread; use wait: false"
        end

        @stop_requested = true
        @condition.broadcast
        @running.values.each { |entry| entry[:thread].raise(Interrupted) if cancel && entry[:working] }
        @threads.dup
      end
      @maintenance.stop

      return self unless wait

      threads.each(&:join)

      running_threads = @mutex.synchronize { @running.values.map { |entry| entry[:thread] } }
      running_threads.each(&:join)

      @maintenance.join
      @mutex.synchronize do
        @started = false
        @stopped = true
        @threads.clear
        @producer_threads.clear
        @notification_thread = nil
      end

      self
    end

    def stopped?
      @mutex.synchronize { @stopped }
    end

    def subscribe(kinds, buffer_size: 100)
      subscription = Subscription.new(
        kinds,
        buffer_size: buffer_size,
        on_close: method(:remove_subscription)
      )
      @mutex.synchronize { @subscriptions << subscription }
      subscription
    end

    def wake
      wake_queue("*")
    end

    private def begin_work
      interruption = @mutex.synchronize do
        entry = @running.fetch(Thread.current)
        if @stop_requested
          Interrupted
        elsif entry[:cancelled]
          JobCancelError
        else
          entry[:working] = true
          # A cancellation may have been lost while notifications didn't arrive.
          # The check after they do again may have been too early for this job.
          @cancellation_check_missed_jobs = true if entry[:listening_session] != @listening_session
          nil
        end
      end

      raise interruption if interruption
    end

    # Interrupts an attempt, or keeps its worker from starting. Does so only once,
    # however often a cancellation is noticed, so that a worker that rescues the
    # error can finish in peace. Call with `@mutex` held.
    private def cancel_attempt(entry)
      return if entry[:cancelled]

      entry[:cancelled] = true
      entry[:thread].raise(JobCancelError) if entry[:working]
    end

    # Checks running jobs for cancellation requests until the last one finishes,
    # independently of fetching, like Go. Notifications sent while this client
    # isn't listening are lost, so it checks often then, and once more after it
    # starts to listen, or after that check failed or missed new jobs. While
    # it's listening, this is only a fallback.
    private def cancellation_loop
      last_poll = monotonic_now
      last_session = nil #: Integer?
      until drained?
        session, missed_jobs = @mutex.synchronize do
          # Wake regularly because nothing signals the last producer's exit.
          @condition.wait(@mutex, [cancellation_poll_interval(listening: false), 0.1].min)
          [@listening_session, @cancellation_check_missed_jobs]
        end
        listening = !session.nil? && session == last_session && !missed_jobs
        next if monotonic_now - last_poll < cancellation_poll_interval(listening: listening)

        last_poll = monotonic_now
        last_session = begin
          check_remote_cancellations
          session
        rescue => error
          @config.logger.error("River could not check running jobs for cancellation requests: #{error.full_message}")
          nil
        end
      end
    end

    # Like Go, ignores a value that isn't a complete and valid time, or is the one
    # that Go uses for none.
    private def cancellation_time?(value)
      match = RFC3339_TIME.match(value) if value.is_a?(String)
      return false unless match && Date.valid_date?(match[1].to_i, match[2].to_i, match[3].to_i, Date::GREGORIAN)

      Time.iso8601(value) != Driver::JobRowDecoder::ZERO_TIME
    end

    # Returns the job of an attempt. If the row's metadata makes that impossible,
    # returns one without it, and the error that the attempt then fails with.
    private def build_job(row)
      [Job.new(@client, row), nil]
    rescue => error
      row = row.dup
      row.metadata = {}
      [Job.new(@client, row), error]
    end

    private def cancellation_poll_interval(listening:)
      listening ? CANCELLATION_POLL_INTERVAL_LISTENING : CANCELLATION_POLL_INTERVAL
    end

    private def check_remote_cancellations
      entries = @mutex.synchronize do
        @cancellation_check_missed_jobs = false
        @latest_attempts.select { |_id, entry| entry[:working] && !entry[:cancelled] }
      end
      entries.keys.each_slice(CANCELLATION_POLL_BATCH_SIZE) do |ids|
        cancelled = @driver.job_get_cancelled_ids(ids)
        @mutex.synchronize do
          # A job may have finished since, and even run again with a new entry.
          # That attempt must not be cancelled.
          cancelled.each do |id|
            cancel_attempt(entries.fetch(id))
          end
        end
      end
    end

    # Whether the client is stopping and its last job and producer are done.
    private def drained?
      @mutex.synchronize do
        @stop_requested && @running.empty? && @producer_threads.values.none?(&:alive?)
      end
    end

    private def error_handler_cancel?(error, job)
      return false unless @config.error_handler

      result = if @config.error_handler.respond_to?(:handle_error)
        @config.error_handler.handle_error(error, job)
      else
        @config.error_handler.call(error, job)
      end
      result == :cancel || result == true
    rescue *CALLBACK_ERRORS => handler_error
      @config.logger.error("River error handler failed: #{handler_error.full_message}")
      false
    end

    private def execute(row)
      timing = JobTiming.new(Time.now.utc, monotonic_now, row.scheduled_at)
      job, job_error = build_job(row)
      row = job.__claimed_row
      error = worker = nil #: untyped
      begin
        begin
          raise job_error if job_error
          raise row.__decode_error if row.__decode_error

          worker = resolve_worker(row.kind)
          begin_work
          Thread.handle_interrupt(Interrupted => :immediate, JobCancelError => :immediate) do
            invoke_worker(worker, job)
          end
        rescue Exception => work_error # standard:disable Lint/RescueException
          # As with a panic in Go, the attempt fails whatever the error is, or the
          # job would stay running. A synchronous caller gets errors such as
          # signals and failed expectations itself.
          raise if @performing && !work_error.is_a?(StandardError)

          error = work_error
        ensure
          timing.finished_monotonic = monotonic_now
          finish_work
        end

        finish(row, job, error, timing, worker)
      ensure
        @mutex.synchronize do
          attempt = @running.delete(Thread.current)
          @latest_attempts.delete(row.id) if attempt.equal?(@latest_attempts[row.id])
          @queue_generations[row.queue] += 1
          @condition.broadcast
        end
      end
    end

    # Decides an attempt's outcome once, and stores it. Errors that come from
    # storing it never become the job's own. Returns the outcome and the error.
    private def finish(row, job, error, timing, worker)
      return [:completed, nil] if finish_transactional_completion(row, job, timing)

      unless error
        outcome, error = finish_successful(row, job, timing)
        return [outcome, nil] unless error
      end

      job.__capture_resumable_metadata!
      outcome = case error
      when JobSnoozeError
        finish_snoozed(row, job, error, timing)
      when JobCancelError
        finish_failed(row, job, error, timing, cancelled: true)
        :cancelled
      when Interrupted
        finish_interrupted(row, job, timing)
      else
        finish_failed(row, job, error, timing, worker: worker)
      end
      [outcome, error]
    end

    private def finish_failed(row, job, error, timing, cancelled: false, worker: nil)
      cancelled ||= error_handler_cancel?(error, job)
      now = Time.now.utc
      attempt_error = AttemptError.new(
        at: timing.started_at,
        attempt: row.attempt,
        error: valid_text(error.message),
        trace: valid_text(Array(error.backtrace).join("\n"))
      )
      final = cancelled || row.attempt >= job.row.max_attempts || !retry_allowed?(worker, job, error)
      state = if cancelled
        JOB_STATE_CANCELLED
      elsif final
        JOB_STATE_DISCARDED
      else
        JOB_STATE_RETRYABLE
      end
      scheduled_at = final ? nil : next_retry(job.row, error, now, worker: worker)
      state = JOB_STATE_AVAILABLE if scheduled_at && scheduled_at <= now + 5

      updated = save(row) do
        @driver.job_set_state_if_running(
          id: row.id,
          error: attempt_error,
          expected_job: row,
          finalized_at: final ? now : nil,
          metadata: job.metadata_updates,
          scheduled_at: scheduled_at,
          state: state
        )
      end
      event = cancelled ? EVENT_JOB_CANCELLED : EVENT_JOB_FAILED
      updated ? publish(event, updated, timing) : merge_late_metadata(row, job.metadata_updates)

      case updated&.state || state
      when JOB_STATE_CANCELLED then :cancelled
      when JOB_STATE_DISCARDED then :discarded
      else :retried
      end
    end

    private def finish_interrupted(row, job, timing)
      scheduled_at = Time.now.utc
      interrupted = save(row) do
        @driver.job_set_state_if_running(
          id: row.id,
          attempt: [row.attempt - 1, 0].max,
          expected_job: row,
          metadata: job.metadata_updates,
          scheduled_at: scheduled_at,
          state: JOB_STATE_AVAILABLE
        )
      end
      interrupted ? publish(EVENT_JOB_INTERRUPTED, interrupted, timing) : merge_late_metadata(row, job.metadata_updates)

      (interrupted&.state == JOB_STATE_CANCELLED) ? :cancelled : :interrupted
    end

    private def finish_snoozed(row, job, error, timing)
      scheduled_at = Time.now.utc + error.duration
      state = (error.duration <= 5) ? JOB_STATE_AVAILABLE : JOB_STATE_SCHEDULED
      metadata = job.metadata_updates.merge("snoozes" => next_snooze_count(row.metadata["snoozes"]))
      updated = save(row) do
        @driver.job_set_state_if_running(
          id: row.id,
          attempt: [row.attempt - 1, 0].max,
          expected_job: row,
          metadata: metadata,
          scheduled_at: scheduled_at,
          state: state
        )
      end
      updated ? publish(EVENT_JOB_SNOOZED, updated, timing) : merge_late_metadata(row, metadata)
      (updated&.state == JOB_STATE_CANCELLED) ? :cancelled : :snoozed
    end

    # Completes a job whose worker returned. Like Go, does so even if its
    # cancellation was requested, since the work is done. Returns the outcome, or
    # an error if a hook fails.
    private def finish_successful(row, job, timing)
      if @config.plugins.any? { |plugin| plugin.respond_to?(:job_finalize) }
        begin
          delete = invoke_plugins(:job_finalize, job, JOB_STATE_COMPLETED).include?(:delete)
        rescue *CALLBACK_ERRORS => error
          return [nil, error]
        end

        if delete
          deleted = save(row) { @driver.job_delete_if_running(row.id, expected_job: row) }
          # The driver keeps a job whose cancellation was requested.
          unless deleted == :cancelled
            merge_late_metadata(row, job.metadata_updates) unless deleted
            return [:deleted, nil]
          end
        end
      end

      completed_at = Time.now.utc
      completed = save(row) do
        @driver.job_complete(id: row.id, expected_job: row, finalized_at: completed_at, metadata: job.metadata_updates, now: completed_at)
      end
      completed ? publish(EVENT_JOB_COMPLETED, completed, timing) : merge_late_metadata(row, job.metadata_updates)
      [:completed, nil]
    end

    private def finish_transactional_completion(row, job, timing)
      return false unless job.__completion_attempted

      completed = save(row) { @driver.job_get_by_id(row.id) }
      unless completed
        snapshot = job.__completion_snapshot
        return false unless snapshot

        publish(EVENT_JOB_COMPLETED, snapshot, timing)
        return true
      end

      # A retry can replace a committed attempt before its worker or middleware
      # returns; never finalize or publish a replacement.
      return true unless completed.attempt == row.attempt && completed.attempted_at == row.attempted_at
      # A job that's still running needs normal finalization, because its
      # completion rolled back. Check this first: Active Record can take the
      # snapshot before an unjoinable outer transaction rolls back.
      return false if completed.state == JOB_STATE_RUNNING
      # Without a snapshot, the completion failed because the job had already
      # stopped running, such as by being rescued. Normal finalization then stores
      # only metadata. With one, the completion committed and the job was retried.
      return !job.__completion_snapshot.nil? unless completed.state == JOB_STATE_COMPLETED

      # Work middleware (including persisted logging) can add metadata after the
      # worker commits. Save it without changing the committed state or timestamp.
      # Guard the write too: a retry can happen after the read above.
      metadata = job.metadata_updates
      completed = save_late_metadata(row) { @driver.job_metadata_merge(row.id, metadata, completed) } || completed unless metadata.empty?

      publish(EVENT_JOB_COMPLETED, completed, timing)
      true
    end

    private def finish_work
      @mutex.synchronize do
        entry = @running[Thread.current]
        entry[:working] = false if entry
      end
    end

    private def invoke_plugins(name, ...)
      @config.plugins.filter_map { |plugin| plugin.public_send(name, ...) if plugin.respond_to?(name) }
    end

    private def invoke_worker(worker, job)
      return perform_work(worker, job, worker_timeout(worker, job)) if @config.plugins.empty?

      operation = -> do
        invoke_plugins(:work_begin, job)

        deadline = error = nil
        result = begin
          timeout = worker_timeout(worker, job)
          deadline = monotonic_now + timeout if timeout
          perform_work(worker, job, timeout)
        rescue => work_error
          error = work_error
          nil
        end

        # The job's timeout includes these. If it ended the worker, they still have
        # to learn of that, so they then run without a limit.
        deadline = nil if deadline && error.is_a?(Timeout::Error) && monotonic_now >= deadline
        @config.plugins.each do |plugin|
          next unless plugin.respond_to?(:work_end)

          limit = [deadline - monotonic_now, END_HOOK_MIN_TIMEOUT].max if deadline
          error = Timeout.timeout(limit) { plugin.work_end(job, error) }
        end
        raise error if error

        result
      end
      @config.plugins.reverse_each do |plugin|
        next unless plugin.respond_to?(:work)

        next_operation = operation
        operation = -> { plugin.work(job, next_operation) }
      end

      operation.call
    end

    private def launch(row, listening_session = nil)
      gate = ::Queue.new
      thread = Thread.new do
        gate.pop
        begin
          Thread.handle_interrupt(Interrupted => :never, JobCancelError => :never) { execute(row) }
        rescue Interrupted, JobCancelError
          # A late asynchronous interrupt may become pending after work has
          # already finalized. The database transition won that race.
        rescue Exception => error # standard:disable Lint/RescueException
          @config.logger.error("River couldn't store the result of job #{row.id}, which stays running until it's rescued: #{error.full_message}")
        end
      end

      @mutex.synchronize do
        entry = track_attempt(thread, row, cancelled: @fetching_queues.fetch(row.queue).include?(row.id))
        entry[:listening_session] = listening_session
      end
      gate.push(true)
    end

    private def listening_started
      @mutex.synchronize { @listening_session ||= (@last_listening_session += 1) }
    end

    # The job stopped running before its attempt finished, such as by being
    # rescued, so its state is already decided. Metadata recorded by the attempt
    # is still stored, unless a later attempt has replaced it.
    private def merge_late_metadata(row, metadata)
      save_late_metadata(row) { @driver.job_metadata_merge_for_attempt(row, metadata) } unless metadata.empty?
    end

    private def monotonic_now
      Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end

    private def next_retry(row, error, now, worker: nil)
      worker ||= @config.workers[row.kind] unless row.__decode_error
      custom = worker.next_retry(row, error) if worker.respond_to?(:next_retry)

      retry_at = custom || @config.retry_policy.next_retry(row, error, now: now)
      raise ArgumentError, "next_retry must return a Time" unless retry_at.is_a?(Time)
      raise ArgumentError, "next_retry must be before the year 10000: #{retry_at}" if retry_at.getutc.round(3).year > 9_999

      (retry_at < now) ? DefaultClientRetryPolicy.new.next_retry(row, error, now: now) : retry_at
    rescue *CALLBACK_ERRORS => retry_error
      @config.logger.error("River retry scheduling failed; using default backoff: #{retry_error.full_message}")
      DefaultClientRetryPolicy.new.next_retry(row, error, now: now)
    end

    # Preserve Ruby's lenient counter conversion without calling to_i on
    # booleans/collections, or accepting only a prefix of a numeric string.
    # Only canonical non-negative integers are part of the shared protocol.
    private def next_snooze_count(value)
      count = case value
      when Integer then value
      when Float then value.finite? ? value.to_i : 0
      when String then /\A-?[0-9]+\z/.match?(value) ? value.to_i : 0
      when true then 1
      else 0
      end
      # Go stores and increments a signed 64-bit integer.
      ((count + 1 + (1 << 63)) % (1 << 64)) - (1 << 63)
    end

    private def notification_loop(ready)
      listener = nil #: untyped
      retry_delay = 0.1
      begin
        until drained?
          begin
            unless listener
              listener = @driver.notification_listener
              @mutex.synchronize { @notifications_disabled = listener.nil? }
              ready << true if ready
              ready = nil
              return unless listener

              listening_started
              # Poll durable state after reconnecting: Postgres messages sent
              # while disconnected cannot be replayed.
              refresh_queues
              @maintenance.leadership_vacated
            end
            listener.poll(0.1).each { |topic, payload| receive_notification(topic, payload) }
            listening_started
            retry_delay = 0.1
          rescue => error
            @mutex.synchronize { @listening_session = nil }
            if ready
              ready << error
              ready = nil
              return
            end
            @config.logger.error("River notification receiver failed: #{error.full_message}")
            # SQLite's cursor survives temporary read errors. Reopening it would
            # skip requests committed while the database was unavailable.
            unless listener.is_a?(Driver::NotificationListener::SQLite)
              listener&.close
              listener = nil
            end
            sleep(retry_delay) unless drained?
            retry_delay = [retry_delay * 2, 1.0].min
          end
        end
      ensure
        @mutex.synchronize { @listening_session = nil }
        ready << true if ready
        listener&.close
      end
    end

    private def perform_work(worker, job, timeout)
      result = timeout ? Timeout.timeout(timeout) { worker.work(job) } : worker.work(job)
      job.__finish_resumable_work!
      result
    end

    private def periodic_jobs_changed
      start_maintenance
      # Jobs from the configuration are added before it exists.
      @maintenance&.periodic_jobs_changed
    end

    private def producer_loop(queue, queue_config)
      cooldown = queue_config.resolved_fetch_cooldown(@config)
      # Capture registrations (including aliases) at startup, not construction.
      fetch_options = {} #: Hash[Symbol, Array[String]]
      fetch_options[:kinds] = @config.workers.kinds if @config.fetch_only_known_kinds
      last_fetch ||= -Float::INFINITY # Kept if an error restarts the loop.
      poll_interval = queue_config.resolved_fetch_poll_interval(@config)
      loop do
        generation = @mutex.synchronize { @queue_generations[queue] }
        draining = queue_stopping?(queue)
        break if draining && running_count(queue).zero?

        if draining
          wait_for_running_jobs(queue, poll_interval)
          next
        end

        capacity = queue_config.max_workers - running_count(queue)
        if capacity.positive?
          # Inserts, completions, and spurious condition wakes must not bypass
          # the minimum interval between database fetches.
          waited = false
          while (sleep_for = cooldown - (monotonic_now - last_fetch)).positive? && !queue_stopping?(queue)
            refresh_in = @mutex.synchronize { queue_refresh_at(queue) } - monotonic_now
            wait(refresh_in.clamp(0, sleep_for))
            refresh_queue(queue)
            waited = true
          end
          next if queue_stopping?(queue)

          # Include any slots freed during the cooldown in this fetch.
          capacity = queue_config.max_workers - running_count(queue) if waited
        end

        # Refresh controls even when every worker slot is occupied. A pause
        # can also arrive during cooldown, so check immediately before fetching.
        refresh_queue(queue)
        if capacity.positive? && !@mutex.synchronize { @queue_paused[queue] }
          listening_session = @mutex.synchronize do
            @fetching_queues[queue] = []
            @listening_session
          end
          begin
            jobs = @driver.job_get_available(attempted_by: @config.id, max: capacity, queue: queue, **fetch_options)
            last_fetch = monotonic_now
            jobs.each { |job| launch(job, listening_session) }
            next unless jobs.empty?
          ensure
            @mutex.synchronize { @fetching_queues.delete(queue) }
          end
        end

        wait_for_queue(queue, poll_interval, generation)
      end
    rescue => error
      @config.logger.error("River producer for #{queue.inspect} stopped: #{error.full_message}")
      retry_interval = poll_interval || @config.fetch_poll_interval
      if queue_stopping?(queue)
        wait_for_running_jobs(queue, retry_interval)
      else
        wait([retry_interval, @mutex.synchronize { queue_refresh_interval }].min)
      end
      retry unless queue_stopping?(queue) && running_count(queue).zero?
    end

    private def publish(kind, job, timing)
      # Another actor may have changed the row after our update. Pending,
      # running, and unknown states do not represent a settled attempt.
      return unless %w[available cancelled completed discarded retryable scheduled].include?(job.state)

      kind = EVENT_JOB_CANCELLED if job.state == JOB_STATE_CANCELLED
      stats = JobStatistics.new(
        monotonic_now - timing.finished_monotonic,
        timing.queue_wait_duration,
        timing.finished_monotonic - timing.started_monotonic
      )
      event = Event.new(kind, job, nil, stats)
      @mutex.synchronize { @subscriptions.dup }.each { |subscription| subscription.publish(event) }
    end

    private def queue_stopping?(queue)
      @mutex.synchronize { @stop_requested || @removed_queues[queue] }
    end

    private def receive_notification(topic, payload)
      message = JSON.parse(payload)
      return unless message.is_a?(Hash)

      case topic
      when "river_insert"
        wake_queue(message["queue"]) if message["queue"].is_a?(String)
      when "river_control"
        queue = message["queue"]
        return unless queue.is_a?(String)

        case message["action"]
        when "cancel"
          return unless message["job_id"].is_a?(Integer)

          @mutex.synchronize do
            entry = @latest_attempts[message["job_id"]]
            cancel_attempt(entry) if entry && entry[:queue] == queue
            # A claim may have committed before its workers are registered, even
            # if an earlier attempt of the job is still running.
            @fetching_queues[queue]&.push(message["job_id"])
          end
        when "metadata_changed", "pause", "resume"
          refresh_queues(queue)
        end
      when "river_leadership"
        case message["action"]
        when "request_resign"
          @maintenance.request_resign
        when "resigned"
          @maintenance.leadership_vacated if message["leader_id"].is_a?(String) && message["leader_id"] != @config.id
        end
      end
    rescue JSON::ParserError, TypeError => error
      @config.logger.warn("River ignored invalid notification: #{error.message}")
    end

    # How often to check whether a queue was paused or resumed, in seconds, like
    # River for Go: often if there are no notifications to report it, and
    # otherwise only in case one was lost. Call with `@mutex` held.
    private def queue_refresh_interval
      (@notification_thread && !@notifications_disabled) ? 60 : 2
    end

    # When to check again whether a queue was paused or resumed. Call with
    # `@mutex` held.
    private def queue_refresh_at(queue)
      @queue_refreshed_at.fetch(queue, -Float::INFINITY) + queue_refresh_interval
    end

    # Reads whether a queue is paused if a notification reported a change, or if
    # it's time to check again. Fetches rely on the result until then. Returns
    # whether the queue was paused or resumed.
    private def refresh_queue(queue)
      now = monotonic_now
      report = false
      @mutex.synchronize do
        return false if now < queue_refresh_at(queue)

        # A change that arrives while reading the row makes it due again.
        @queue_refreshed_at[queue] = now
        report = now - @queue_reported_at.fetch(queue, now) >= QUEUE_REPORT_INTERVAL
      end

      begin
        state = @driver.queue_get(queue)
        if report
          # Leaders delete the rows of queues that haven't been used for a while.
          # Don't wait for a transaction that's changing the row, since it might
          # also remove the queue and wait for this producer.
          reported = state ? @driver.queue_touch(queue) : (state = @driver.queue_upsert(queue))
          @mutex.synchronize { @queue_reported_at[queue] = now } if reported
        end
      rescue
        @mutex.synchronize { @queue_refreshed_at.delete(queue) }
        raise
      end
      return false unless state

      publish_queue(state.paused_at ? EVENT_QUEUE_PAUSED : EVENT_QUEUE_RESUMED, state)
    end

    private def remove_subscription(subscription)
      @mutex.synchronize { @subscriptions.delete(subscription) }
    end

    private def resolve_worker(kind)
      worker = @config.workers[kind]
      raise UnknownJobKindError, kind unless worker
      worker.is_a?(Class) ? worker.new : worker
    end

    private def retry_allowed?(worker, job, error)
      !worker.respond_to?(:retry?) || worker.retry?(job, error)
    rescue *CALLBACK_ERRORS => retry_error
      @config.logger.error("River retry? hook failed; allowing retry: #{retry_error.full_message}")
      true
    end

    private def running_count(queue)
      @mutex.synchronize { @running.count { |_thread, entry| entry[:queue] == queue } }
    end

    # Runs the block, which stores part of an attempt's result, and returns what
    # it returns. Like Go, tries again after failures, with pauses, until the client
    # stops and then up to three times. If the database rejects the result itself,
    # that's pointless, so it has three tries without pauses. Raises the error if
    # it gives up, and always for callers that wait for the result.
    private def save(row)
      failures = rejections = 0
      begin
        yield
      rescue => error
        failures += 1
        raise if @mutex.synchronize { @performing || !@running.key?(Thread.current) }

        # A row that can't be decoded won't change either.
        rejected = error.is_a?(JobRowDecodeError) || @driver.rejected?(error)
        rejections += 1 if rejected
        raise if rejections == SAVE_TRIES || ((failures % SAVE_TRIES).zero? && @mutex.synchronize { @stop_requested })

        delay = rejected ? 0.0 : save_retry_delay(failures)
        @config.logger.error("River couldn't store the result of job #{row.id} and tries again in #{delay.round(1)} seconds: #{error.full_message}")
        sleep(delay)
        retry
      end
    end

    # Runs the block, which adds metadata to a job that has stopped running. If
    # that fails for good, only the metadata is lost.
    private def save_late_metadata(row, &block)
      save(row, &block)
    rescue => error
      @config.logger.error("River couldn't store the last metadata of job #{row.id}, which had already stopped running: #{error.full_message}")
      nil
    end

    private def save_retry_delay(failures)
      (2.0**((failures - 1) % SAVE_TRIES)) * (0.9 + rand * 0.2)
    end

    private def start_cancellation_polling
      # If a stop was requested meanwhile, it ends on its own.
      @mutex.synchronize { @threads << Thread.new { cancellation_loop } }
    end

    private def start_maintenance
      return if @config.leader_election_disabled

      @mutex.synchronize do
        @maintenance.start if @started && !@stop_requested
      end
    end

    private def start_notifications
      return if @config.poll_only || !@driver.respond_to?(:notification_listener)

      ready = ::Queue.new
      @mutex.synchronize do
        return if @stop_requested

        thread = Thread.new { notification_loop(ready) }
        @notification_thread = thread
        @threads << thread
      end
      result = ready.pop
      raise result if result.is_a?(Exception)
    end

    private def start_producer(name, queue_config)
      queue = @driver.queue_upsert(name)
      @mutex.synchronize do
        return if @stop_requested || @removed_queues[name] || @producer_threads.key?(name)

        # The caller's transaction may have changed the row and roll back. Prefer
        # what a previous producer found, and have this one read the row itself.
        @queue_paused[name] = !queue.paused_at.nil? if queue && !@queue_paused.key?(name)
        @queue_refreshed_at.delete(name)
        @queue_reported_at[name] = monotonic_now

        # Shutdown must see every launched thread, including a producer whose
        # database setup overlapped a stop or queue removal.
        thread = Thread.new { producer_loop(name, queue_config) }
        @producer_threads[name] = thread
        @threads << thread
      end
    end

    # Decides what happens to a job that was claimed long ago, by the same rules as
    # Go. Returns its new state and, if it will run again, when. Returns nil if it
    # may still be running.
    private def stuck_job_outcome(row, error, now)
      return [JOB_STATE_CANCELLED, nil] if cancellation_time?(row.metadata["cancel_attempted_at"])

      unless @config.workers.include?(row.kind)
        @config.logger.error("River discards stuck job #{row.id} because its kind has no worker: #{row.kind}")
        return [JOB_STATE_DISCARDED, nil]
      end

      worker = nil #: untyped
      # The worker can't tell about a job whose arguments can't be read.
      unless row.__decode_error&.fields&.include?(:args)
        begin
          worker = resolve_worker(row.kind)
        rescue *CALLBACK_ERRORS => worker_error
          @config.logger.error("River worker initialization failed for a stuck job: #{worker_error.full_message}")
        end
        timeout = worker_timeout(worker, Job.new(@client, row))
        attempted_at = row.attempted_at || raise(ArgumentError, "attempted_at isn't a valid time")
        return if timeout.nil? || now - attempted_at < timeout
      end
      return [JOB_STATE_DISCARDED, nil] if row.attempt >= row.max_attempts

      [JOB_STATE_RETRYABLE, next_retry(row, error, now, worker: worker)]
    end

    # Call with `@mutex` held.
    private def track_attempt(thread, row, cancelled: false)
      @running[thread] = @latest_attempts[row.id] =
        {cancelled: cancelled, queue: row.queue, thread: thread, working: false}
    end

    private def wait(duration)
      @mutex.synchronize { @condition.wait(@mutex, duration) unless @stop_requested }
    end

    # JSON text has to be UTF-8. Like Go, replace what isn't.
    private def valid_text(text)
      text = text.to_s
      text = (text.encoding == Encoding::BINARY) ? text.dup.force_encoding(Encoding::UTF_8) : text.encode(Encoding::UTF_8, invalid: :replace, undef: :replace)
      text.scrub
    end

    # Waits until the producer is woken, the next fetch is due, or the queue is
    # paused or resumed. Checks for the latter in time even if fetches are rare.
    private def wait_for_queue(queue, duration, generation)
      deadline = monotonic_now + duration
      loop do
        @mutex.synchronize do
          loop do
            return if @stop_requested || @removed_queues[queue] || @queue_generations[queue] != generation

            now = monotonic_now
            return if now >= deadline
            break if now >= queue_refresh_at(queue)

            @condition.wait(@mutex, [deadline, queue_refresh_at(queue)].min - now)
          end
        end
        return if refresh_queue(queue)
      end
    end

    private def wait_for_running_jobs(queue, duration)
      @mutex.synchronize do
        # Check under the same mutex as completion so the last job's wake
        # isn't lost.
        @condition.wait(@mutex, duration) if @running.any? { |_thread, entry| entry[:queue] == queue }
      end
    end

    private def wake_queue(queue)
      @mutex.synchronize do
        @queue_configs.each_key { |name| @queue_generations[name] += 1 if queue == "*" || queue == name }
        @condition.broadcast
      end
    end

    private def worker_timeout(worker, job)
      timeout = worker.respond_to?(:timeout) ? worker.timeout(job) : @config.job_timeout
      timeout = Float(timeout) unless timeout.nil?
      timeout = @config.job_timeout if timeout == 0
      raise ArgumentError, "worker timeout must be finite and nonnegative, or nil" if timeout && (!timeout.finite? || timeout.negative?)

      timeout
    rescue Interrupted, JobCancelError
      raise
    rescue *CALLBACK_ERRORS => error
      @config.logger.error("River worker timeout failed; using the client's job timeout: #{error.full_message}")
      @config.job_timeout
    end
  end
end
