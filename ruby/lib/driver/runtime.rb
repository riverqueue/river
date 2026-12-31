# frozen_string_literal: true

require "time"

module River::Driver
  # Database operations used by River's worker runtime. Driver gems implement a
  # small set of raw SQL primitives and include this module so the state machine
  # stays identical across ActiveRecord and Sequel. Those private primitives
  # provide execution, quoting, row access, and connection management inside
  # driver modules; callers use the driver's public operations and Ruby values.
  module Runtime
    # Errors about a value that can't be encoded for the database.
    ENCODING_ERRORS = [ArgumentError, EncodingError, JSON::JSONError, RangeError, TypeError].freeze
    # Classes of errors about data, constraints, check options of views, and
    # program limits, and of those that triggers raise.
    REJECTED_SQLSTATES = /\A(?:22|23|44|54|P0)/
    # SQLITE_TOOBIG, CONSTRAINT, and MISMATCH.
    SQLITE_REJECTED_CODES = [18, 19, 20].freeze
    private_constant :ENCODING_ERRORS, :REJECTED_SQLSTATES, :SQLITE_REJECTED_CODES

    def init_driver
      postgres_capabilities if runtime_postgres?
    end

    # Returns the UTC timestamp that writing and reading +time+ preserves.
    def normalize_time(time)
      runtime_postgres? ? time.getutc.floor(6) : time.getutc.round(3)
    end

    def postgres_capabilities
      @postgres_capabilities_cache.fetch(runtime_connection_pool) do
        row = runtime_query_rows(<<~SQL).first
          SELECT version()::text AS product,
                 current_setting('server_version_num')::int AS version_num,
                 coalesce(current_setting('yb_enable_listen_notify', true), 'off')::boolean AS yb_listen_notify_enabled
        SQL
        PostgresCapabilities.new(
          product: runtime_value(row, :product),
          version_num: runtime_value(row, :version_num),
          yb_listen_notify_enabled: runtime_value(row, :yb_listen_notify_enabled) == true
        )
      end
    end

    # Notifications and rows must commit together. The insertion drivers call
    # this inside their transaction; Postgres defers delivery until commit.
    private def postgres_notify_insert(params)
      queues = params.select { |param| param.state == River::JOB_STATE_AVAILABLE }.map(&:queue).uniq
      return if queues.empty?
      return unless postgres_capabilities.supports_listen_notify

      payloads = queues.map { |queue| "(#{runtime_quote(JSON.generate(queue: queue))})" }.join(",")
      runtime_execute("SELECT pg_notify(current_schema() || '.river_insert', payload) FROM (VALUES #{payloads}) AS notifications(payload)")
    end

    # A cancellation that arrives while another transaction changes the job applies
    # to what that transaction leaves behind. On Postgres, that takes locking the
    # row before looking at its state.
    def job_cancel(id, now: nil)
      id = Integer(id)
      assignments = <<~SQL
        state = CASE WHEN state = 'running' THEN state ELSE 'cancelled' END,
        finalized_at = CASE WHEN state = 'running' THEN finalized_at ELSE #{runtime_now(now)} END,
        metadata = #{runtime_merge_metadata("cancel_attempted_at" => (now || Time.now.utc).iso8601(6))}
      SQL
      cancellable = "state NOT IN ('cancelled', 'completed', 'discarded') AND finalized_at IS NULL"

      # Other engines interrupt running workers through the notification; the
      # durable marker remains Ruby's polling fallback.
      if runtime_postgres?
        payload = "json_build_object('action', 'cancel', 'job_id', id, 'queue', queue)::text"
        notify = "pg_notify(concat(current_schema(), '.river_control'), #{payload})" if postgres_capabilities.supports_listen_notify
        # In a transaction, an error about a job that can't be read undoes the change.
        return transaction do
          runtime_query_jobs(<<~SQL).first
            WITH locked_job AS (
              SELECT id, queue, state, finalized_at
              FROM river_job
              WHERE river_job.id = #{id}
              FOR UPDATE
            ),
            notification AS (
              SELECT id, #{notify || "NULL"}
              FROM locked_job
              WHERE #{cancellable}
            ),
            updated_job AS (
              UPDATE river_job
              SET #{assignments}
              FROM notification
              WHERE river_job.id = notification.id
              RETURNING river_job.*
            )
            SELECT * FROM (
              SELECT *
              FROM river_job
              WHERE id = #{id}
              FOR UPDATE
            ) AS fallback_job
            WHERE fallback_job.id NOT IN (SELECT id FROM updated_job)
            UNION
            SELECT *
            FROM updated_job
          SQL
        end
      end

      transaction do
        updated = runtime_query_jobs("UPDATE river_job SET #{assignments} WHERE id = #{id} AND #{cancellable} RETURNING #{runtime_job_columns}").first
        runtime_notify("river_control", action: "cancel", job_id: id, queue: updated.queue) if updated
        updated || job_get_by_id(id)
      end
    end

    def job_claim(id:, attempted_by:, allow_scheduled: false, now: nil)
      predicate = "id = #{Integer(id)} AND state IN ('available', 'retryable', 'scheduled')"
      predicate += " AND scheduled_at <= #{runtime_now(now)}" unless allow_scheduled

      runtime_claim_jobs(predicate, 1, attempted_by, now).first
    end

    # Completes a running job, even if its cancellation was requested meanwhile.
    # When supplied, expected_job keeps the result from being stored for another
    # attempt of the same job. That job is left alone, and nil is returned.
    def job_complete(id:, finalized_at:, expected_job: nil, metadata: nil, now: Time.now.utc)
      assignments = ["state = 'completed'", "finalized_at = #{runtime_time(finalized_at)}"]
      assignments << "metadata = #{runtime_merge_metadata(metadata)}" unless metadata.nil? || metadata.empty?

      runtime_query_jobs(<<~SQL, tolerate_decode_errors: true).first
        UPDATE river_job SET #{assignments.join(", ")}
        WHERE #{runtime_running_job_predicate(id, expected_job: expected_job)}
        RETURNING #{runtime_job_columns}
      SQL
    end

    # Deletes a job, or returns it if it's running. What decides is the state that
    # other transactions leave it in, as with job_cancel.
    def job_delete(id)
      id = Integer(id)
      # In a transaction, an error about a job that can't be read undoes the deletion,
      # and the job can't finish between SQLite's two statements.
      transaction do
        next runtime_query_jobs(<<~SQL).first if runtime_postgres?
          WITH job_to_delete AS (
            SELECT *
            FROM river_job
            WHERE river_job.id = #{id}
            FOR UPDATE
          ),
          deleted_job AS (
            DELETE FROM river_job
            USING job_to_delete
            WHERE river_job.id = job_to_delete.id
              AND job_to_delete.state != 'running'
            RETURNING river_job.*
          )
          SELECT *
          FROM job_to_delete
          WHERE id NOT IN (SELECT id FROM deleted_job)
          UNION
          SELECT *
          FROM deleted_job
        SQL

        runtime_query_jobs("DELETE FROM river_job WHERE id = #{id} AND state != 'running' RETURNING #{runtime_job_columns}").first || job_get_by_id(id)
      end
    end

    # Skips jobs that another transaction has locked, such as to retry them.
    def job_delete_finalized(retention:, now: Time.now.utc, max: 10_000)
      clauses = retention.filter_map do |state, seconds|
        next unless seconds

        "(state = #{runtime_quote(state.to_s)} AND finalized_at < #{runtime_time(now - seconds)})"
      end

      return 0 if clauses.empty?

      runtime_returning_ids(<<~SQL).length
        DELETE FROM river_job
        WHERE #{runtime_in_subquery("river_job.id", <<~SUBQUERY)}
          SELECT id
          FROM river_job
          WHERE #{clauses.join(" OR ")}
          ORDER BY id
          LIMIT #{Integer(max)}
          #{"FOR UPDATE SKIP LOCKED" if runtime_postgres?}
        SUBQUERY
        RETURNING id
      SQL
    end

    # Deletes a running job, or returns :cancelled and leaves it alone if its
    # cancellation was requested. The caller decides what happens to it then. When
    # supplied, expected_job prevents deleting a job on another attempt.
    def job_delete_if_running(id, expected_job: nil)
      id = Integer(id)
      predicate = "id = #{id}"
      predicate += " AND #{runtime_job_attempt_predicate(expected_job)}" if expected_job

      deleted = runtime_returning_ids(<<~SQL).any?
        DELETE FROM river_job
        WHERE #{runtime_running_job_predicate(id, expected_job: expected_job, uncancelled: true)}
        RETURNING id
      SQL
      return true if deleted
      return :cancelled if runtime_returning_ids("SELECT id FROM river_job WHERE #{predicate} AND (#{runtime_cancel_attempted})").any?

      false
    end

    def job_delete_many(params)
      where, order_by = runtime_job_list_clauses(params, for_delete: true)
      jobs_to_delete = "FROM river_job #{where} ORDER BY #{order_by} LIMIT #{params.limit}"
      transaction do
        next runtime_query_jobs(<<~SQL) if runtime_postgres?
          WITH jobs_to_delete AS (
            SELECT *
            #{jobs_to_delete}
            FOR UPDATE SKIP LOCKED
          ),
          deleted_jobs AS (
            DELETE FROM river_job
            WHERE id IN (SELECT id FROM jobs_to_delete)
            RETURNING *
          )
          SELECT *
          FROM deleted_jobs
          ORDER BY #{order_by}
        SQL

        # SQLite doesn't return deleted rows in a given order.
        jobs = runtime_query_jobs("DELETE FROM river_job WHERE id IN (SELECT id #{jobs_to_delete}) RETURNING #{runtime_job_columns}")
        with_value, without_value = jobs.sort_by(&:id).partition(&params.sort_by)
        [with_value.sort_by { |job| [job.public_send(params.sort_by), job.id] }, without_value].flat_map do |sorted|
          (params.sort_order == :asc) ? sorted : sorted.reverse
        end
      end
    end

    def job_get_available(queue:, max:, attempted_by:, kinds: nil, now: nil)
      return [] if kinds&.empty?

      predicate = "state = 'available' AND queue = #{runtime_quote(queue)} AND scheduled_at <= #{runtime_now(now)}"
      # As in Go's query for SQLite. All priorities are positive.
      predicate += " AND priority >= 0" unless runtime_postgres?
      predicate += " AND #{runtime_in_clause("kind", kinds)}" if kinds
      runtime_claim_jobs(predicate, max, attempted_by, now)
    end

    def job_get_cancelled_ids(ids)
      return [] if ids.empty?

      runtime_query_rows("SELECT id FROM river_job WHERE id IN (#{ids.map { |id| Integer(id) }.join(",")}) AND (#{runtime_cancel_attempted}) AND state = 'running' ORDER BY id")
        .map { |row| runtime_value(row, :id).to_i }
    end

    def job_list(params = nil)
      params ||= River::JobListParams.new
      return runtime_job_list_without_params if params == :all

      runtime_job_list(params)
    end

    # When supplied, expected_job prevents metadata from crossing into another
    # attempt or state. RETURNING provides the snapshot from the update itself.
    def job_metadata_merge(id, metadata, expected_job = nil)
      predicate = "id = #{Integer(id)}"
      if expected_job
        predicate += " AND #{runtime_job_attempt_predicate(expected_job)}"
        predicate += " AND #{runtime_job_state_column} = #{runtime_quote(expected_job.state)}"
      end

      runtime_merge_metadata_where(predicate, metadata)
    end

    # Merges metadata only while the job is still on the given row's attempt,
    # but in any state. Otherwise the job is left alone, and nil is returned.
    def job_metadata_merge_for_attempt(row, metadata)
      runtime_merge_metadata_where("id = #{Integer(row.id)} AND #{runtime_job_attempt_predicate(row)}", metadata)
    end

    # The job `River::Testing.drain` should perform next. The database decides
    # what's due, as it does when the job is then claimed.
    def job_get_next_due_id(queue)
      runtime_returning_ids(<<~SQL).first
        SELECT id FROM river_job
        WHERE queue = #{runtime_quote(queue)}
          AND state IN ('available', 'retryable', 'scheduled')
          AND scheduled_at <= #{runtime_now(nil)}
        ORDER BY priority, scheduled_at, id
        LIMIT 1
      SQL
    end

    # Finds a batch of running jobs that were claimed before the horizon. Returns
    # the IDs that were found, and the jobs. A job that can't be read isn't among
    # them, and is passed to the block with its error instead.
    def job_get_stuck(horizon:, max:, after_id: 0)
      rows = runtime_query_rows(<<~SQL)
        SELECT #{runtime_job_columns}
        FROM river_job
        WHERE state = 'running'
          AND id > #{Integer(after_id)}
          AND attempted_at < #{runtime_time(horizon)}
        ORDER BY id
        LIMIT #{Integer(max)}
      SQL
      ids = rows.map { |row| runtime_value(row, :id).to_i }
      jobs = rows.zip(ids).filter_map do |row, id|
        runtime_decode_job(row)
      rescue River::JobRowDecodeError => error
        error.job
      rescue => error
        yield id, error
        nil
      end
      [ids, jobs]
    end

    # Stores what happens to stuck jobs, each given by its +:id+, +:state+,
    # +:error+, and, if it will run again, +:scheduled_at+. Leaves those alone that
    # aren't stuck anymore.
    def job_rescue_many(rescues, horizon:, now: Time.now.utc)
      return if rescues.empty?

      runtime_postgres? ? runtime_rescue_postgres(rescues, horizon, now) : runtime_rescue_sqlite(rescues, horizon, now)
      nil
    end

    # Makes a job available, unless it's running or already due. What decides is
    # the state that other transactions leave it in, as with job_cancel.
    def job_retry(id, now: nil)
      id = Integer(id)
      retryable = "state != 'running' AND NOT (state = 'available' AND scheduled_at < #{runtime_now(now)})"
      # An error rolls the change back, including one about a job that can't be read.
      transaction do
        row = runtime_postgres? ? runtime_retry_postgres(id, now, retryable) : runtime_retry_sqlite(id, now, retryable)
        next unless row
        raise ArgumentError, "cannot retry a job with #{River::MAX_ATTEMPTS_LIMIT} or more attempts" if runtime_value(row, :outcome) == "at_limit"

        job = runtime_decode_job(row)
        runtime_notify("river_insert", queue: job.queue) if runtime_value(row, :outcome) == "retried"
        job
      end
    end

    # Makes due scheduled and retryable jobs available. A job is discarded
    # instead if another row already holds its unique key, or if an earlier
    # job in the same pass shares that key. The queries find these conflicts
    # before they write, so the pass never needs a savepoint to recover from a
    # failed write.
    #
    # With a +now+ in the future, jobs can become available before they're due.
    # Workers can't start those yet, so only queues with jobs that are due, or will
    # be by the time that the transaction commits, are notified. As in Go, that
    # includes queues with only discarded jobs.
    def job_schedule(now: nil, max: 10_000)
      transaction do
        rows = runtime_postgres? ? runtime_schedule_postgres(now, Integer(max)) : runtime_schedule_sqlite(now, Integer(max))
        due = rows.select { |row| [1, true].include?(runtime_value(row, :due)) }
        due.map { |row| runtime_value(row, :queue) }.uniq.each { |queue| runtime_notify("river_insert", queue: queue) }
        rows.length
      end
    end

    # When supplied, expected_job keeps an outcome from being stored for another
    # attempt of the same job. That job is left alone, and nil is returned.
    #
    # Go stores the outcomes of many jobs with one statement on Postgres. Here,
    # each worker's thread stores its own, so that a locked row only holds up that
    # job. It has no time limit like Go's, since setting one takes several more
    # round trips for every job.
    def job_set_state_if_running(id:, state:, now: nil, attempt: nil,
      error: nil, expected_job: nil, finalized_at: nil, metadata: nil, scheduled_at: nil)
      state = state.to_s
      # As in Go, a requested cancellation replaces an outcome after which the job
      # would run again, but not one that finalizes it.
      cancel_path = %w[available retryable scheduled].include?(state) ? runtime_cancel_attempted : "false"

      assignments = [] #: Array[String]
      assignments << "attempt = CASE WHEN NOT (#{cancel_path}) THEN #{Integer(attempt)} ELSE attempt END" unless attempt.nil?
      assignments << "errors = #{runtime_append_error(error)}" if error

      # As in Go, an outcome that finalizes the job keeps the client's time. The
      # database's is for a cancellation that replaces any other outcome.
      assignments << "finalized_at = CASE WHEN #{cancel_path} THEN #{runtime_now(now)} ELSE #{runtime_nullable_time(finalized_at)} END"
      assignments << "metadata = #{runtime_merge_metadata(metadata)}" unless metadata.nil? || metadata.empty?
      assignments << "scheduled_at = CASE WHEN NOT (#{cancel_path}) THEN #{runtime_time(scheduled_at)} ELSE scheduled_at END" if scheduled_at

      assignments << "state = CASE WHEN #{cancel_path} THEN 'cancelled' ELSE #{runtime_state(state)} END"

      runtime_query_jobs(<<~SQL, tolerate_decode_errors: true).first
        UPDATE river_job
        SET #{assignments.join(",\n    ")}
        WHERE #{runtime_running_job_predicate(id, expected_job: expected_job)}
        RETURNING #{runtime_job_columns}
      SQL
    end

    def job_update(id, params)
      values = params.each.to_h
      assignments = [] #: Array[String]
      if values.key?(:output)
        output = values.delete(:output)
        if values.key?(:metadata)
          metadata = values[:metadata]
          raise ArgumentError, "metadata must be a Hash" unless metadata.is_a?(Hash)

          values[:metadata] = metadata.transform_keys(&:to_s).merge("output" => output)
        else
          # Merge against the database row in the UPDATE, preserving metadata
          # written since the caller last read the job.
          assignments << "metadata = #{runtime_merge_metadata("output" => output)}"
        end
      end
      values.each do |field, value|
        raise ArgumentError, "unknown update field: #{field}" unless River::JobUpdateParams.method_defined?(field)

        value = runtime_update_value(field, value)
        if field == :attempted_at && value == "NULL"
          # Clients compare a running job's claim time before storing its result,
          # and use it to find jobs to rescue. Without it, the job would never
          # leave the running state.
          state = values.key?(:state) ? runtime_update_value(:state, values[:state]) : runtime_job_state_column
          value = "CASE WHEN #{state} = 'running' THEN attempted_at END"
        end
        assignments << "#{field} = #{value}"
      end

      return job_get_by_id(id) if assignments.empty?

      runtime_query_jobs(<<~SQL).first
        UPDATE river_job SET #{assignments.join(", ")}
        WHERE id = #{Integer(id)}
        RETURNING #{runtime_job_columns}
      SQL
    end

    # Connection for rebuilding indexes, which the caller has to close.
    def indexes
      if runtime_postgres?
        connection, schema = runtime_notification_connection
        return Indexes::Postgres.new(connection, schema)
      end

      Indexes::SQLite.new(query: method(:runtime_query_rows), quote: method(:runtime_quote))
    end

    # Returns when the client was elected, which identifies its term, or nil if
    # another one is the leader.
    def leader_acquire(id, ttl: 15, now: nil)
      transaction do
        runtime_execute("DELETE FROM river_leader WHERE expires_at < #{runtime_now(now)}")
        row = runtime_query_rows(<<~SQL).first
          INSERT INTO river_leader (leader_id, elected_at, expires_at)
          VALUES (#{runtime_quote(id)}, #{runtime_now(now)}, #{runtime_now(now, plus: ttl)})
          ON CONFLICT (name) DO NOTHING
          RETURNING #{runtime_postgres? ? "elected_at" : "CAST(elected_at AS text) AS elected_at"}
        SQL
        runtime_parse_time(runtime_value(row, :elected_at)) if row
      end
    end

    def leader_release(id, elected_at:)
      transaction do
        deleted = runtime_query_rows(<<~SQL)
          DELETE FROM river_leader
          WHERE #{runtime_elected_at_predicate(elected_at)}
            AND leader_id = #{runtime_quote(id)}
          RETURNING leader_id
        SQL
        runtime_notify("river_leadership", action: "resigned", leader_id: id) unless deleted.empty?
      end
    end

    def leader_renew(id, elected_at:, ttl: 15, now: nil)
      runtime_query_rows(<<~SQL).any?
        UPDATE river_leader
        SET expires_at = #{runtime_now(now, plus: ttl)}
        WHERE #{runtime_elected_at_predicate(elected_at)}
          AND expires_at >= #{runtime_now(now)}
          AND leader_id = #{runtime_quote(id)}
        RETURNING leader_id
      SQL
    end

    # Bounded batches release SQLite's writer lock between maintenance passes.
    def notification_delete_before(horizon:, max: 10_000)
      return 0 if runtime_postgres?

      runtime_returning_ids(<<~SQL).length
        DELETE FROM river_notification
        WHERE id IN (
          SELECT id FROM river_notification
          WHERE created_at < #{runtime_time(horizon)}
          ORDER BY created_at, id LIMIT #{Integer(max)}
        )
        RETURNING id
      SQL
    end

    # Opens a receiver independent of application transactions. Postgres uses
    # one dedicated connection; SQLite keeps a cursor in its shared outbox.
    def notification_listener
      return NotificationListener::SQLite.new(method(:notification_query)) unless runtime_postgres?
      return unless postgres_capabilities.supports_listen_notify

      connection, schema = runtime_notification_connection
      NotificationListener::Postgres.new(connection, schema)
    end

    # Deletes queues that no client has used for the retention period in seconds.
    # Skips those that are locked, since a client may be starting to use them.
    def queue_delete_expired(retention:, max: 10_000, now: nil)
      runtime_query_rows(<<~SQL).length
        DELETE FROM river_queue
        WHERE #{runtime_in_subquery("river_queue.name", <<~SUBQUERY)}
          SELECT name
          FROM river_queue
          WHERE river_queue.updated_at < #{runtime_now(now, plus: -retention)}
          ORDER BY name ASC
          LIMIT #{Integer(max)}
          #{"FOR UPDATE SKIP LOCKED" if runtime_postgres?}
        SUBQUERY
        RETURNING name
      SQL
    end

    def queue_get(name)
      row = runtime_query_rows("SELECT #{runtime_queue_columns} FROM river_queue WHERE name = #{runtime_quote(name)}").first
      runtime_queue_from_row(row)
    end

    def queue_list(max: 100)
      runtime_query_rows("SELECT #{runtime_queue_columns} FROM river_queue ORDER BY name LIMIT #{Integer(max)}")
        .map { |row| runtime_queue_from_row(row) }
    end

    def queue_pause(name, now: nil)
      transaction do
        filter = (name == "*") ? "true" : "name = #{runtime_quote(name)}"
        changed = runtime_query_rows(<<~SQL)
          UPDATE river_queue
          SET paused_at = CASE WHEN paused_at IS NULL THEN #{runtime_now(now)} ELSE paused_at END,
              updated_at = CASE WHEN paused_at IS NULL THEN #{runtime_now(now)} ELSE updated_at END
          WHERE #{filter}
          RETURNING #{runtime_queue_columns}
        SQL
        runtime_notify("river_control", action: "pause", queue: name) unless changed.empty?
        changed.map { |row| runtime_queue_from_row(row) }
      end
    end

    def queue_resume(name, now: nil)
      transaction do
        filter = (name == "*") ? "true" : "name = #{runtime_quote(name)}"
        changed = runtime_query_rows(<<~SQL)
          UPDATE river_queue
          SET updated_at = CASE WHEN paused_at IS NOT NULL THEN #{runtime_now(now)} ELSE updated_at END,
              paused_at = NULL
          WHERE #{filter}
          RETURNING #{runtime_queue_columns}
        SQL
        runtime_notify("river_control", action: "resume", queue: name) unless changed.empty?
        changed.map { |row| runtime_queue_from_row(row) }
      end
    end

    def queue_update(name, metadata:, now: nil)
      raise ArgumentError, "metadata must be a Hash" unless metadata.is_a?(Hash)

      transaction do
        row = runtime_query_rows(<<~SQL).first
          UPDATE river_queue SET metadata = #{runtime_json(metadata)}, updated_at = #{runtime_now(now)}
          WHERE name = #{runtime_quote(name)} RETURNING #{runtime_queue_columns}
        SQL
        if row
          runtime_notify("river_control", action: "metadata_changed", queue: name, metadata: metadata)
          runtime_queue_from_row(row)
        end
      end
    end

    # Records that a queue is in use. Returns false if it doesn't exist or, on Postgres, if another
    # transaction is changing it.
    def queue_touch(name, now: nil)
      runtime_query_rows(<<~SQL).any?
        UPDATE river_queue SET updated_at = #{runtime_now(now)}
        WHERE name IN (
          SELECT name FROM river_queue WHERE name = #{runtime_quote(name)}
          #{"FOR UPDATE SKIP LOCKED" if runtime_postgres?}
        )
        RETURNING name
      SQL
    end

    def queue_upsert(name, metadata: {}, now: nil)
      raise ArgumentError, "metadata must be a Hash" unless metadata.is_a?(Hash)

      row = runtime_query_rows(<<~SQL).first
        INSERT INTO river_queue (name, created_at, metadata, updated_at)
        VALUES (#{runtime_quote(name)}, #{runtime_now(now)}, #{runtime_json(metadata)}, #{runtime_now(now)})
        ON CONFLICT (name) DO UPDATE SET updated_at = excluded.updated_at
        RETURNING #{runtime_queue_columns}
      SQL
      runtime_queue_from_row(row)
    end

    # Delivery follows the caller's transaction, just like job insertion.
    def request_resign
      runtime_notify("river_leadership", action: "request_resign", leader_id: "")
      nil
    end

    # Runs the block in a transaction whose statements can take up to +timeout+
    # seconds each, and raises StatementTimeoutError if one takes longer. Given a
    # Maintenance::Term, its end cancels them. On SQLite, the block just runs.
    # Statements there block all of Ruby's threads, so none could cancel them, and
    # the time limit of the `sqlite3` gem only works since its version 2.10.
    def with_statement_limit(timeout, term = nil)
      return yield unless runtime_postgres?

      transaction do
        connection = runtime_raw_connection
        limited = -> do
          runtime_execute("SET LOCAL statement_timeout = #{(timeout * 1_000).ceil}")
          yield
        end
        term ? term.cancellable(-> { connection.cancel }, &limited) : limited.call
      end
    rescue => error
      cancelled = runtime_sqlstate(error) == "57014"
      raise if !cancelled || term&.active? == false

      raise StatementTimeoutError, "statement took longer than #{timeout} seconds: #{error.message}"
    end

    # Whether an error may be the fault of the values being stored, so that trying
    # again is pointless. Any other, such as about a lost connection, a missing
    # table, or a row that's locked for too long, may pass.
    def rejected?(error)
      return false if runtime_connection_error?(error)

      if runtime_postgres?
        sqlstate = runtime_sqlstate(error)
        return REJECTED_SQLSTATES.match?(sqlstate) if sqlstate
      elsif (code = runtime_sqlite_code(error))
        # SQLITE_ERROR is for anything else, including missing tables and columns.
        # Both adapters put the error's class before its message.
        return SQLITE_REJECTED_CODES.include?(code) || (code == 1 && !error.message.match?(/\A(?:SQLite3::\w+: )?no such /))
      end

      while error
        return true if ENCODING_ERRORS.any? { |encoding_error| encoding_error === error }

        error = error.cause
      end
      false
    end

    private def notification_query(sql)
      runtime_query_rows(sql)
    end

    # Smallest timestamp increment preserved by this driver, in seconds.
    def time_precision
      runtime_postgres? ? Rational(1, 1_000_000) : Rational(1, 1_000)
    end

    private def runtime_append_error(error)
      value = error.respond_to?(:to_h) ? error.to_h : error
      if runtime_postgres?
        "array_append(errors, #{runtime_json(value)})"
      else
        encoded = "json(#{runtime_quote(JSON.generate(value))})"
        # Damaged JSONB may contain invalid UTF-8. Preserve its bytes as hex
        # rather than creating an unreadable JSON string by casting it to text.
        <<~SQL
          CASE WHEN NOT json_valid(errors, 10) AND errors IS NOT NULL THEN
                 jsonb(json_array(CASE WHEN typeof(errors) = 'blob' THEN 'invalid JSONB: ' || hex(errors) ELSE errors END, #{encoded}))
               WHEN coalesce(json_type(errors), 'array') <> 'array' THEN jsonb(json_array(json(errors), #{encoded}))
               ELSE jsonb(json_insert(json(coalesce(errors, jsonb('[]'))), '$[#]', #{encoded})) END
        SQL
      end
    end

    private def runtime_cancel_attempted
      runtime_postgres? ? "metadata ? 'cancel_attempted_at'" : "(CASE WHEN json_valid(metadata, 10) THEN metadata -> 'cancel_attempted_at' END) IS NOT NULL"
    end

    private def runtime_claim_jobs(predicate, max, attempted_by, now)
      attempted_by_sql = if runtime_postgres?
        "array_append(CASE WHEN cardinality(river_job.attempted_by) >= 100 THEN river_job.attempted_by[(cardinality(river_job.attempted_by) - 98):] ELSE river_job.attempted_by END, #{runtime_quote(attempted_by)})"
      else
        # Preserve corrupt history so decoding can fail this attempt instead
        # of silently repairing it or aborting the entire claim batch. Trim
        # to the newest 99 entries before appending, preserving JSON types.
        <<~SQL
          CASE WHEN NOT json_valid(attempted_by, 10) AND attempted_by IS NOT NULL THEN attempted_by
               ELSE jsonb(json_insert(json(
                 CASE WHEN json_array_length(attempted_by) >= 100 THEN (
                   SELECT json_group_array(json(value)) FROM (
                     SELECT attempted_by -> ('$[' || key || ']') AS value FROM json_each(attempted_by)
                     WHERE key >= json_array_length(attempted_by) - 99 ORDER BY key
                   )
                 ) ELSE coalesce(attempted_by, jsonb('[]')) END
               ), '$[#]', #{runtime_quote(attempted_by)})) END
        SQL
      end

      # An administratively requeued job may already be at the counter limit.
      # Saturate instead of letting that row abort the entire claim batch.
      assignments = <<~SQL
        attempt = CASE WHEN river_job.attempt < #{River::MAX_ATTEMPTS_LIMIT} THEN river_job.attempt + 1 ELSE river_job.attempt END,
        attempted_at = #{runtime_now(now)},
        attempted_by = #{attempted_by_sql},
        state = 'running'
      SQL
      candidates = <<~SQL
        FROM river_job
        WHERE #{predicate}
        ORDER BY priority ASC, scheduled_at ASC, id ASC
        LIMIT #{Integer(max)}
      SQL
      # A CTE that locks rows runs only once, so it can't claim more than the
      # limit, as a subquery could.
      sql = if runtime_postgres?
        <<~SQL
          WITH locked_jobs AS (
            SELECT *
            #{candidates}
            FOR UPDATE SKIP LOCKED
          )
          UPDATE river_job
          SET #{assignments}
          FROM locked_jobs
          WHERE river_job.id = locked_jobs.id
          RETURNING river_job.*
        SQL
      else
        <<~SQL
          UPDATE river_job
          SET #{assignments}
          WHERE id IN (
            SELECT id
            #{candidates}
          )
          RETURNING #{runtime_job_columns}
        SQL
      end
      runtime_query_jobs(sql, tolerate_decode_errors: true)
    end

    private def runtime_decode_postgres_job(row)
      row = row.transform_keys(&:to_sym)
      decoder = JobRowDecoder.new
      decoder.finish(River::JobRow.new(
        id: row[:id], args: decoder.decoded(:args, row[:args], default: {}, null: nil),
        attempt: row[:attempt], attempted_at: row[:attempted_at]&.getutc,
        attempted_by: decoder.decoded(:attempted_by, row[:attempted_by], type: Array, strings: true),
        created_at: row[:created_at].getutc,
        errors: row[:errors]&.map { |error| JobRowDecoder.attempt_error(error) },
        finalized_at: row[:finalized_at]&.getutc, kind: row[:kind], max_attempts: row[:max_attempts],
        metadata: decoder.decoded(:metadata, row[:metadata], type: Hash, default: {}),
        priority: row[:priority], queue: row[:queue], scheduled_at: row[:scheduled_at].getutc,
        state: row[:state], tags: decoder.decoded(:tags, row[:tags], type: Array, strings: true),
        unique_key: row[:unique_key]&.to_s,
        unique_states: row[:unique_states] ? River::UniqueBitmask.to_states(row[:unique_states].to_i(2)) : nil
      ))
    end

    private def runtime_decode_sqlite_job(row)
      row = row.transform_keys(&:to_sym)
      decoder = JobRowDecoder.new
      errors = decoder.json(:errors, row[:errors], type: Array, default: [])
      decoder.finish(River::JobRow.new(
        id: row[:id], args: decoder.json(:args, row[:args], default: {}, null: nil),
        attempt: row[:attempt], attempted_at: decoder.time(:attempted_at) { runtime_parse_time(row[:attempted_at]) },
        attempted_by: decoder.json(:attempted_by, row[:attempted_by], type: Array, strings: true),
        created_at: decoder.time(:created_at, default: JobRowDecoder::ZERO_TIME) { runtime_parse_time(row[:created_at]) },
        errors: errors.map { |error| JobRowDecoder.attempt_error(error) },
        finalized_at: decoder.time(:finalized_at) { runtime_parse_time(row[:finalized_at]) }, kind: row[:kind], max_attempts: row[:max_attempts],
        metadata: decoder.json(:metadata, row[:metadata], type: Hash, default: {}),
        priority: row[:priority], queue: row[:queue], scheduled_at: decoder.time(:scheduled_at, default: JobRowDecoder::ZERO_TIME) { runtime_parse_time(row[:scheduled_at]) },
        state: row[:state], tags: decoder.json(:tags, row[:tags], type: Array, strings: true),
        unique_key: row[:unique_key]&.to_s,
        unique_states: row[:unique_states] ? River::UniqueBitmask.to_states(row[:unique_states]) : nil
      ))
    end

    private def runtime_elected_at_predicate(elected_at)
      return "elected_at = #{runtime_time(elected_at)}" if runtime_postgres?

      "unixepoch(elected_at, 'subsec') = unixepoch(#{runtime_time(elected_at)}, 'subsec')"
    end

    private def runtime_encode_time(value)
      time = normalize_time(value)
      runtime_postgres? ? time.iso8601(6) : time.strftime("%Y-%m-%d %H:%M:%S.%3N")
    end

    private def runtime_in_clause(column, values)
      "#{column} IN (#{values.map { |value| runtime_quote(value) }.join(",")})"
    end

    # On Postgres, an array keeps the planner from running the subquery more than
    # once, which could select more rows than its limit.
    private def runtime_in_subquery(column, subquery)
      runtime_postgres? ? "#{column} = ANY(ARRAY(\n#{subquery}))" : "#{column} IN (\n#{subquery})"
    end

    private def runtime_notify(topic, payload)
      encoded = runtime_quote(JSON.generate(payload))
      if runtime_postgres?
        return unless postgres_capabilities.supports_listen_notify

        runtime_execute("SELECT pg_notify(current_schema() || '.' || #{runtime_quote(topic)}, #{encoded})")
      else
        runtime_execute("INSERT INTO river_notification (topic, payload) VALUES (#{runtime_quote(topic)}, #{encoded})")
      end
    end

    private def sqlite_insert_nonces(params)
      keys = {} #: Hash[String, bool]
      params.map do |param|
        key = param.unique_key
        if key && !key.empty? && River::UniqueBitmask.to_states((param.unique_states || "0").to_i(2)).include?(param.state)
          # Postgres rejects batches that upsert the same indexed row twice.
          raise ArgumentError, "unique key appears more than once in batch" if keys[key]

          keys[key] = true
        end
        SecureRandom.hex(8)
      end
    end

    private def runtime_cursor_clause(params)
      cursor = params.after
      comparison = (params.sort_order == :asc) ? ">" : "<"
      id_clause = "id #{comparison} #{Integer(cursor.id)}"
      return id_clause if params.sort_by == :id

      column = params.sort_by
      return "(#{column} IS NULL AND #{id_clause})" if cursor.value.nil?

      value = runtime_time(cursor.value)
      "(#{column} IS NULL OR #{column} #{comparison} #{value} OR (#{column} = #{value} AND #{id_clause}))"
    end

    private def runtime_insert_transaction(params)
      notify = params.any? { |param| param.state == River::JOB_STATE_AVAILABLE } &&
        (!runtime_postgres? || postgres_capabilities.supports_listen_notify)
      notify ? transaction { yield } : yield
    end

    private def runtime_job_attempt_predicate(job)
      "attempt = #{Integer(job.attempt)} AND attempted_at IS NOT DISTINCT FROM #{runtime_nullable_time(job.attempted_at)}"
    end

    private def runtime_job_list(params)
      where, order_by = runtime_job_list_clauses(params)
      runtime_job_rows("#{where} ORDER BY #{order_by} LIMIT #{params.limit}")
    end

    private def runtime_job_list_clauses(params, for_delete: false)
      clauses = [] #: Array[String]
      clauses << "state != 'running'" if for_delete
      clauses << runtime_cursor_clause(params) if params.after
      clauses << "id #{(params.sort_order == :asc) ? ">" : "<"} #{Integer(params.after_id)}" if params.after_id
      clauses << runtime_in_clause("id", params.ids.map { |value| Integer(value) }) if params.ids&.any?
      clauses << runtime_in_clause("kind", params.kinds) if params.kinds&.any?
      clauses << runtime_in_clause("priority", params.priorities.map { |value| Integer(value) }) if params.priorities&.any?
      clauses << runtime_in_clause("queue", params.queues) if params.queues&.any?
      clauses << runtime_in_clause("state", params.states) if params.states&.any?

      finalized = params.sort_by == :finalized_at && params.states&.length == 1 &&
        %w[cancelled completed discarded].include?(params.states.first)
      # Schemas require finalized timestamps for terminal states. Spell this out
      # so Postgres can use the partial (state, finalized_at) index.
      clauses << "finalized_at IS NOT NULL" if finalized
      # Explicit NULLS LAST prevents a backward index scan, even when there are
      # no nulls. Only request it for timestamps that can actually be null.
      null_order = (params.sort_by == :finalized_at && !finalized) ? " NULLS LAST" : ""

      params.metadata&.each { |key, value| clauses << runtime_metadata_equals(key, value) }
      Array(params.tags_all).each { |tag| clauses << runtime_tag_contains(tag) }
      if params.tags_any&.any?
        clauses << "(" + params.tags_any.map { |tag| runtime_tag_contains(tag) }.join(" OR ") + ")"
      end

      where = clauses.empty? ? "" : "WHERE #{clauses.join(" AND ")}"
      order = params.sort_order.to_s.upcase
      [where, "#{params.sort_by} #{order}#{null_order}, id #{order}"]
    end

    # Use this only for state checks on mutations already targeted by ID.
    # Casting the enum prevents a fetching-index scan when state statistics
    # are stale; Postgres can still use the primary key to find the target.
    private def runtime_job_state_column
      runtime_postgres? ? "state::text" : "state"
    end

    private def runtime_json(value)
      encoded = value.is_a?(String) ? value : JSON.generate(value)
      runtime_postgres? ? "#{runtime_quote(encoded)}::jsonb" : "jsonb(#{runtime_quote(encoded)})"
    end

    # Temporary fallback: when true, transaction helpers open a savepoint
    # inside an open transaction instead of joining it.
    private def runtime_legacy_subtransactions?
      %w[1 true].include?(ENV.fetch("RIVER_USE_LEGACY_SUBTRANSACTIONS", ""))
    end

    private def runtime_merge_metadata(metadata)
      raise ArgumentError, "metadata must be a Hash" unless metadata.is_a?(Hash)

      if runtime_postgres?
        "metadata || #{runtime_json(metadata)}"
      else
        # Keep the SQL shape fixed regardless of the number of updated keys.
        # -> preserves JSON booleans and large numeric tokens during aggregation.
        merged = <<~SQL.strip
          (WITH updates(doc) AS (SELECT #{runtime_json(metadata)})
              SELECT CASE WHEN json_type(metadata) = 'object' THEN (
                  SELECT jsonb_group_object(key, jsonb(doc -> fullkey))
                  FROM (
                      SELECT key, fullkey, metadata AS doc FROM json_each(metadata)
                      WHERE key NOT IN (SELECT key FROM updates, json_each(doc))
                      UNION ALL
                      SELECT key, fullkey, doc FROM updates, json_each(doc)
                  )
              ) WHEN json_type(metadata) = 'array' THEN jsonb_insert(metadata, '$[#]', doc)
              ELSE jsonb_array(json(metadata), doc) END FROM updates)
        SQL
        "CASE WHEN json_valid(metadata, 10) THEN #{merged} ELSE metadata END"
      end
    end

    private def runtime_merge_metadata_where(predicate, metadata)
      runtime_query_jobs(<<~SQL).first
        UPDATE river_job
        SET metadata = #{runtime_merge_metadata(metadata)}
        WHERE #{predicate}
        RETURNING #{runtime_job_columns}
      SQL
    end

    private def runtime_metadata_equals(key, value)
      encoded = runtime_quote(JSON.generate(value))
      if runtime_postgres?
        "metadata -> #{runtime_quote(key.to_s)} = #{encoded}::jsonb"
      else
        # Compare JSON trees so object key order is immaterial, while strings,
        # booleans, null, and missing keys remain distinct. json_each also treats
        # the requested metadata key literally instead of as a JSON path.
        columns = "fullkey, CASE WHEN type IN ('integer', 'real') THEN 'number' ELSE type END, atom"
        actual = <<~SQL
          SELECT #{columns} FROM json_tree(CASE entry.type
            WHEN 'text' THEN json_quote(entry.value)
            WHEN 'null' THEN 'null'
            WHEN 'true' THEN 'true'
            WHEN 'false' THEN 'false'
            ELSE entry.value END)
        SQL
        expected = "SELECT #{columns} FROM json_tree(#{encoded})"
        <<~SQL
          EXISTS (SELECT 1 FROM json_each(metadata) AS entry
            WHERE entry.key = #{runtime_quote(key.to_s)}
              AND NOT EXISTS (#{actual} EXCEPT #{expected})
              AND NOT EXISTS (#{expected} EXCEPT #{actual}))
        SQL
      end
    end

    # The current time as SQL, `plus` a number of seconds. Like River for Go,
    # this is the database's own time unless the caller passes one, since clients
    # on different machines share a database but not a clock.
    private def runtime_now(now, plus: 0)
      return runtime_time(now + plus) if now
      return plus.zero? ? "now()" : "now() + make_interval(secs => #{Float(plus)})" if runtime_postgres?

      plus.zero? ? "datetime('now', 'subsec')" : "datetime('now', 'subsec', '#{Float(plus)} seconds')"
    end

    private def runtime_nullable_time(value)
      value ? runtime_time(value) : "NULL"
    end

    private def runtime_parse_time(value)
      return nil unless value

      if value.respond_to?(:getutc)
        value.getutc
      else
        Time.parse(value.to_s + (value.to_s.match?(/(?:Z|[+-]\d{2}:?\d{2})\z/) ? "" : " UTC")).utc
      end
    end

    # Runtime transitions must retain corrupt rows so the worker can fail the
    # affected attempt without losing the rest of a claimed batch.
    private def runtime_decode_job(row)
      runtime_postgres? ? runtime_decode_postgres_job(row) : runtime_decode_sqlite_job(row)
    end

    private def runtime_query_jobs(sql, tolerate_decode_errors: false)
      runtime_query_rows(sql).map do |row|
        runtime_decode_job(row)
      rescue River::JobRowDecodeError => error
        raise unless tolerate_decode_errors

        error.job
      end
    end

    private def runtime_queue_columns
      runtime_postgres? ? "name, created_at, metadata, paused_at, updated_at" : "name, CAST(created_at AS text) AS created_at, CASE WHEN typeof(metadata) = 'text' AND NOT json_valid(metadata) THEN metadata ELSE json(metadata) END AS metadata, CAST(paused_at AS text) AS paused_at, CAST(updated_at AS text) AS updated_at"
    end

    private def runtime_queue_from_row(row)
      return nil unless row

      River::Queue.new(
        runtime_value(row, :name),
        runtime_parse_time(runtime_value(row, :created_at)),
        runtime_queue_metadata(runtime_value(row, :metadata)),
        runtime_parse_time(runtime_value(row, :paused_at)),
        runtime_parse_time(runtime_value(row, :updated_at))
      )
    end

    # Other clients can store metadata that isn't an object. Read it as empty, so
    # that it doesn't keep a producer from working the queue.
    private def runtime_queue_metadata(value)
      value = JSON.parse(value) if value.is_a?(String)
      value.respond_to?(:to_hash) ? value.to_hash : {}
    rescue JSON::ParserError
      {}
    end

    private def runtime_rescue_postgres(rescues, horizon, now)
      errors = rescues.map { |job| runtime_quote(JSON.generate(job.fetch(:error).to_h)) }
      finalized_at = rescues.map { |job| job[:scheduled_at] ? "NULL" : runtime_quote(runtime_encode_time(now)) }
      scheduled_at = rescues.map { |job| job[:scheduled_at] ? runtime_quote(runtime_encode_time(job[:scheduled_at])) : "NULL" }
      runtime_execute(<<~SQL)
        UPDATE river_job
        SET
            errors = array_append(errors, updated_job.error),
            finalized_at = updated_job.finalized_at,
            scheduled_at = coalesce(updated_job.scheduled_at, river_job.scheduled_at),
            metadata = river_job.metadata || jsonb_build_object(
                'river:rescue_count',
                coalesce(
                    CASE
                        WHEN jsonb_typeof(river_job.metadata -> 'river:rescue_count') = 'number'
                            AND river_job.metadata ->> 'river:rescue_count' ~ '^[0-9]{1,9}$'
                            THEN (river_job.metadata ->> 'river:rescue_count')::int
                    END,
                    0
                ) + 1
            ),
            state = updated_job.state
        FROM (
            SELECT
                unnest(ARRAY[#{rescues.map { |job| Integer(job.fetch(:id)) }.join(",")}]::bigint[]) AS id,
                unnest(ARRAY[#{errors.join(",")}]::text[])::jsonb AS error,
                unnest(ARRAY[#{finalized_at.join(",")}]::timestamptz[]) AS finalized_at,
                unnest(ARRAY[#{scheduled_at.join(",")}]::timestamptz[]) AS scheduled_at,
                unnest(ARRAY[#{rescues.map { |job| runtime_quote(job.fetch(:state)) }.join(",")}]::text[])::river_job_state AS state
        ) AS updated_job
        WHERE river_job.id = updated_job.id
            AND river_job.state = 'running'
            AND river_job.attempted_at < #{runtime_time(horizon)}
      SQL
    end

    # Metadata that isn't JSON stays as it is.
    private def runtime_rescue_sqlite(rescues, horizon, now)
      transaction do
        rescues.each do |job|
          scheduled_at = job[:scheduled_at]
          runtime_execute(<<~SQL)
            UPDATE river_job
            SET
                errors = #{runtime_append_error(job.fetch(:error))},
                finalized_at = #{scheduled_at ? "NULL" : runtime_time(now)},
                scheduled_at = #{scheduled_at ? runtime_time(scheduled_at) : "scheduled_at"},
                metadata = CASE WHEN NOT json_valid(metadata, 10)
                                THEN metadata
                                ELSE jsonb_set(
                                    metadata,
                                    '$."river:rescue_count"',
                                    coalesce(
                                        CASE json_type(metadata, '$."river:rescue_count"')
                                            WHEN 'integer' THEN json_extract(metadata, '$."river:rescue_count"')
                                        END,
                                        0
                                    ) + 1
                                ) END,
                state = #{runtime_quote(job.fetch(:state))}
            WHERE id = #{Integer(job.fetch(:id))}
                AND state = 'running'
                AND attempted_at < #{runtime_time(horizon)}
          SQL
        end
      end
    end

    private def runtime_returning_ids(sql)
      runtime_query_rows(sql).map { |row| runtime_value(row, :id).to_i }
    end

    # UPDATE/DELETE lock and recheck the attempt and cancellation predicates
    # after waiting for a concurrent change to the target row.
    private def runtime_running_job_predicate(id, expected_job: nil, uncancelled: false)
      predicate = "id = #{Integer(id)}"
      predicate += " AND #{runtime_job_attempt_predicate(expected_job)}" if expected_job
      predicate += " AND #{runtime_job_state_column} = 'running'"
      predicate += " AND NOT (#{runtime_cancel_attempted})" if uncancelled
      predicate
    end

    # Finds conflicts and changes the whole pass in one statement.
    #
    # Starting in Postgres 17, column statistics are visible through
    # materialized CTEs. That can lead to reading all of river_job to schedule a
    # few jobs, so job_updates avoids depending on them in two ways:
    #
    # - It looks for conflicts with EXISTS for one job at a time. A join on
    #   unique_key can be estimated at millions of rows when keys repeat across
    #   finalized jobs.
    # - It adds zero to id to hide the column's statistics from the final update.
    #   Otherwise, a hash join that scans river_job can look cheaper than looking
    #   up each job by ID.
    #
    # job_updates is MATERIALIZED because Postgres would otherwise repeat the
    # EXISTS lookup for each use of discard.
    #
    # Only the first job for each key can be made available. If one of them
    # already holds the key's unique slot, jobs_with_rownum puts it first, since
    # the slot isn't free for any other.
    #
    # A discarded job's unique_states may include discarded, which would make it
    # claim the key again and conflict with the job that holds the unique slot.
    # That state's bit is cleared to prevent this. The key and its other states are
    # kept so that the job is still unique if it's retried.
    private def runtime_schedule_postgres(now, max)
      now = runtime_now(now)
      runtime_query_rows(<<~SQL)
        WITH jobs_to_schedule AS (
            SELECT id, state, unique_key, unique_states, priority, scheduled_at
            FROM river_job
            WHERE state IN ('retryable', 'scheduled')
                AND priority >= 0
                AND queue IS NOT NULL
                AND scheduled_at <= #{now}
            ORDER BY priority, scheduled_at, id
            LIMIT #{max}
            FOR UPDATE
        ),
        jobs_with_rownum AS (
            SELECT
                *,
                CASE
                    WHEN unique_key IS NOT NULL AND unique_states IS NOT NULL THEN
                        ROW_NUMBER() OVER (
                            PARTITION BY unique_key
                            ORDER BY coalesce(river_job_state_in_bitmask(unique_states, state), false) DESC, priority, scheduled_at, id
                        )
                END AS row_num
            FROM jobs_to_schedule
        ),
        job_updates AS MATERIALIZED (
            SELECT
                job.id + 0 AS id,
                CASE
                    WHEN job.row_num IS NULL THEN false
                    WHEN job.row_num > 1 THEN true
                    ELSE EXISTS (
                        SELECT 1
                        FROM river_job
                        WHERE river_job.unique_key = job.unique_key
                            AND river_job.id != job.id
                            AND river_job.unique_key IS NOT NULL
                            AND river_job.unique_states IS NOT NULL
                            AND river_job_state_in_bitmask(river_job.unique_states, river_job.state)
                    )
                END AS discard
            FROM jobs_with_rownum job
        )
        UPDATE river_job
        SET state = CASE WHEN job_updates.discard THEN 'discarded'::river_job_state ELSE 'available'::river_job_state END,
            finalized_at = CASE WHEN job_updates.discard THEN #{now} ELSE river_job.finalized_at END,
            metadata = CASE WHEN job_updates.discard THEN river_job.metadata || '{"unique_key_conflict": "scheduler_discarded"}'::jsonb
                            ELSE river_job.metadata END,
            unique_states = CASE WHEN job_updates.discard THEN set_bit(river_job.unique_states, 4, 0)
                                 ELSE river_job.unique_states END
        FROM job_updates
        WHERE river_job.id = job_updates.id
        RETURNING river_job.queue, river_job.scheduled_at <= clock_timestamp() + interval '5 milliseconds' AS due
      SQL
    end

    # Follows Go's SQLite driver: check each unique job in order, and make it
    # available before checking the next one, so a later job with the same
    # key sees it as a conflict. SQLite allows one writer at a time. Once this
    # pass writes, other connections cannot write until it ends. If another
    # connection writes first, this pass's next write fails instead of using
    # stale rows.
    #
    # As on Postgres, a discarded job's discarded bit is cleared from
    # unique_states so that it doesn't conflict with the job that holds the key.
    private def runtime_schedule_sqlite(now, max)
      rows = runtime_query_rows(<<~SQL)
        SELECT id, unique_key IS NOT NULL AS has_unique_key
        FROM river_job
        WHERE state IN ('retryable', 'scheduled') AND scheduled_at <= #{runtime_now(now)}
        ORDER BY priority, scheduled_at, id
        LIMIT #{max}
      SQL
      return rows if rows.empty?

      available = [] #: Array[Integer]
      discarded = [] #: Array[Integer]
      rows.each do |row|
        id = runtime_value(row, :id).to_i
        next available << id if runtime_value(row, :has_unique_key).to_i.zero?

        conflict = runtime_query_rows(<<~SQL).any?
          SELECT 1 FROM river_job
          WHERE id <> #{id}
            AND unique_key = (SELECT job.unique_key FROM river_job AS job WHERE job.id = #{id})
            AND unique_states IS NOT NULL
            AND CASE state
                  WHEN 'available' THEN unique_states & (1 << 0)
                  WHEN 'cancelled' THEN unique_states & (1 << 1)
                  WHEN 'completed' THEN unique_states & (1 << 2)
                  WHEN 'discarded' THEN unique_states & (1 << 3)
                  WHEN 'pending'   THEN unique_states & (1 << 4)
                  WHEN 'retryable' THEN unique_states & (1 << 5)
                  WHEN 'running'   THEN unique_states & (1 << 6)
                  WHEN 'scheduled' THEN unique_states & (1 << 7)
                  ELSE 0
                END >= 1
          LIMIT 1
        SQL
        next discarded << id if conflict

        runtime_execute("UPDATE river_job SET state = 'available' WHERE id = #{id}")
      end

      unless discarded.empty?
        runtime_execute(<<~SQL)
          UPDATE river_job
          SET state = 'discarded', finalized_at = #{runtime_now(now)},
              metadata = #{runtime_merge_metadata("unique_key_conflict" => "scheduler_discarded")},
              unique_states = unique_states & ~(1 << 3)
          WHERE id IN (#{discarded.join(",")})
        SQL
      end
      runtime_execute("UPDATE river_job SET state = 'available' WHERE id IN (#{available.join(",")})") unless available.empty?

      # Checked last because more jobs may have come due in the meantime.
      runtime_query_rows(<<~SQL)
        SELECT queue, scheduled_at <= #{runtime_now(nil, plus: 0.005)} AS due
        FROM river_job
        WHERE id IN (#{rows.map { |row| runtime_value(row, :id).to_i }.join(",")})
      SQL
    end

    private def runtime_retry_assignments(now)
      <<~SQL
        state = 'available',
        max_attempts = CASE WHEN river_job.attempt = river_job.max_attempts THEN river_job.max_attempts + 1 ELSE river_job.max_attempts END,
        finalized_at = NULL,
        metadata = #{runtime_postgres? ? "river_job.metadata - 'cancel_attempted_at'" : "jsonb_remove(metadata, '$.cancel_attempted_at')"},
        scheduled_at = #{runtime_now(now)}
      SQL
    end

    # The attempt limit is checked along with the rest so that it only matters for
    # a job that could be retried otherwise. Only the database knows whether a job
    # is already due.
    private def runtime_retry_postgres(id, now, retryable)
      runtime_query_rows(<<~SQL).first
        WITH job_to_update AS (
          SELECT *
          FROM river_job
          WHERE river_job.id = #{id}
          FOR UPDATE
        ),
        retryable_job AS (
          SELECT id
          FROM job_to_update
          WHERE #{retryable}
        ),
        updated_job AS (
          UPDATE river_job
          SET #{runtime_retry_assignments(now)}
          FROM job_to_update
          WHERE river_job.id = job_to_update.id
            AND job_to_update.id IN (SELECT id FROM retryable_job)
            AND job_to_update.attempt < #{River::MAX_ATTEMPTS_LIMIT}
          RETURNING river_job.*
        )
        SELECT *, CASE WHEN id IN (SELECT id FROM retryable_job) THEN 'at_limit' ELSE 'unchanged' END AS outcome
        FROM job_to_update
        WHERE id NOT IN (SELECT id FROM updated_job)
        UNION
        SELECT *, 'retried' AS outcome
        FROM updated_job
      SQL
    end

    private def runtime_retry_sqlite(id, now, retryable)
      retried = runtime_query_rows(<<~SQL).first
        UPDATE river_job
        SET #{runtime_retry_assignments(now)}
        WHERE id = #{id}
          AND #{retryable}
          AND attempt < #{River::MAX_ATTEMPTS_LIMIT}
        RETURNING #{runtime_job_columns}, 'retried' AS outcome
      SQL
      retried || runtime_query_rows(<<~SQL).first
        SELECT #{runtime_job_columns}, CASE WHEN #{retryable} THEN 'at_limit' ELSE 'unchanged' END AS outcome
        FROM river_job
        WHERE id = #{id}
      SQL
    end

    # Postgres's code for an error, which the adapter may have wrapped.
    private def runtime_sqlstate(error)
      while error
        result = error.respond_to?(:result) && error.result
        return result.error_field(67) if result.respond_to?(:error_field) # PG::Result::PG_DIAG_SQLSTATE

        error = error.cause
      end
    end

    private def runtime_sqlite_code(error)
      while error
        return error.code & 0xFF if error.respond_to?(:code) && error.code.is_a?(Integer)

        error = error.cause
      end
    end

    private def runtime_state(value)
      runtime_postgres? ? "#{runtime_quote(value)}::river_job_state" : runtime_quote(value)
    end

    private def runtime_tag_contains(tag)
      if runtime_postgres?
        "tags @> ARRAY[#{runtime_quote(tag)}]::varchar[]"
      else
        "EXISTS (SELECT 1 FROM json_each(json(tags)) WHERE value = #{runtime_quote(tag)})"
      end
    end

    private def runtime_time(value)
      raise ArgumentError, "time cannot be nil" unless value

      "#{runtime_quote(runtime_encode_time(value))}#{"::timestamptz" if runtime_postgres?}"
    end

    private def runtime_update_value(field, value)
      case field
      when :attempt
        attempt = Integer(value)
        raise ArgumentError, "attempt must be between 0 and #{River::MAX_ATTEMPTS_LIMIT}" unless (0..River::MAX_ATTEMPTS_LIMIT).cover?(attempt)

        attempt.to_s
      when :attempted_at, :finalized_at
        value ? runtime_time(value) : "NULL"
      when :attempted_by
        values = Array(value) #: Array[untyped]
        raise ArgumentError, "attempted_by must contain only Strings" unless values.all? { |item| item.is_a?(String) }

        runtime_postgres? ? "ARRAY[#{values.map { |item| runtime_quote(item) }.join(",")}]::text[]" : runtime_json(values)
      when :errors
        input_values = Array(value) #: Array[untyped]
        values = input_values.map { |error| error.respond_to?(:to_h) ? error.to_h : error }
        runtime_postgres? ? "ARRAY[#{values.map { |item| runtime_json(item) }.join(",")}]::jsonb[]" : runtime_json(values)
      when :max_attempts
        max_attempts = Integer(value)
        raise ArgumentError, "max_attempts must be greater than zero" unless max_attempts > 0
        raise ArgumentError, "max_attempts must not exceed #{River::MAX_ATTEMPTS_LIMIT}" if max_attempts > River::MAX_ATTEMPTS_LIMIT

        max_attempts.to_s
      when :metadata
        raise ArgumentError, "metadata must be a Hash" unless value.is_a?(Hash)

        runtime_json(value)
      when :state
        runtime_state(value)
      end
    end
  end
end
