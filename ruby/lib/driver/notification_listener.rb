# frozen_string_literal: true

module River::Driver
  # Internal notification transports. Each client owns its listener; SQLite
  # cursors never consume or delete another client's notifications.
  module NotificationListener
    TOPICS = %w[river_control river_insert river_leadership].freeze

    class Postgres
      # Like Go, ping after this many idle seconds, so that a connection that
      # was lost without an error is noticed.
      PING_INTERVAL = 5
      # How long subscribing and each ping may take, also like Go.
      QUERY_TIMEOUT = 10

      def initialize(connection, schema, ping_interval: PING_INTERVAL, query_timeout: QUERY_TIMEOUT)
        @connection = connection
        @channels = TOPICS.to_h { |topic| ["#{schema}.#{topic}", topic] }
        @ping_interval = ping_interval
        @query_timeout = query_timeout
        @channels.each_key { |channel| query("LISTEN #{@connection.escape_identifier(channel)}") }
        @last_active = monotonic_now
      rescue
        close
        raise
      end

      def close
        @connection.close unless @connection.finished?
      end

      def poll(timeout)
        notifications = [] #: Array[untyped]
        @connection.wait_for_notify(timeout) do |channel, _pid, payload|
          notifications << [@channels[channel], payload]
        end
        # Bound each batch so a busy sender cannot prevent shutdown.
        while notifications.length < 1_000 && (notification = @connection.notifies)
          notifications << [@channels[notification[:relname]], notification[:extra]]
        end
        if !notifications.empty?
          @last_active = monotonic_now
        elsif monotonic_now - @last_active >= @ping_interval
          query("SELECT 1")
          @last_active = monotonic_now
        end
        notifications
      end

      private def monotonic_now
        Process.clock_gettime(Process::CLOCK_MONOTONIC)
      end

      # A lost connection would otherwise block the query without an error.
      private def query(sql)
        deadline = monotonic_now + @query_timeout
        @connection.send_query(sql)
        loop do
          unless @connection.block([deadline - monotonic_now, 0].max)
            raise IOError, "notification connection didn't respond within #{@query_timeout} seconds"
          end

          result = @connection.get_result or break
          result.check
          result.clear
        end
      end
    end

    class SQLite
      def initialize(query)
        @query = query
        # Historical requests must not resign a newly started client.
        @last_id = @query.call("SELECT coalesce(max(id), 0) AS id FROM river_notification").first.transform_keys(&:to_sym).fetch(:id).to_i
      end

      def close
      end

      def poll(timeout)
        rows = @query.call("SELECT id, topic, payload FROM river_notification WHERE id > #{@last_id} ORDER BY id LIMIT 1000")
        if rows.empty?
          sleep(timeout)
          return []
        end

        rows.map do |row|
          row = row.transform_keys(&:to_sym)
          @last_id = row.fetch(:id).to_i
          [row.fetch(:topic), row.fetch(:payload)]
        end
      end
    end
  end
end
