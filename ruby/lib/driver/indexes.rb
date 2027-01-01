# frozen_string_literal: true

module River::Driver
  # Connections that maintenance uses to rebuild indexes.
  module Indexes
    # Uses a connection of its own, since `CONCURRENTLY` can't run in a
    # transaction, and a build would keep a pooled connection for a long time.
    class Postgres
      POLL_INTERVAL = 0.1
      QUERY_TIMEOUT = 15

      def initialize(connection, schema, poll_interval: POLL_INTERVAL)
        @connection = connection
        @poll_interval = poll_interval
        @schema = schema
      end

      def close
        @connection.finish
      end

      def drop(name)
        query("DROP INDEX CONCURRENTLY IF EXISTS #{qualified(name)}", QUERY_TIMEOUT)
      end

      def existing(names)
        query(<<~SQL, QUERY_TIMEOUT).column_values(0)
          WITH index_names AS (
              SELECT unnest(ARRAY[#{names.map { |name| @connection.escape_literal(name) }.join(",")}]::text[]) AS index_name
          )
          SELECT index_names.index_name
          FROM index_names
          WHERE EXISTS (
              SELECT 1
              FROM pg_catalog.pg_class c
              JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = #{@connection.escape_literal(@schema)}
              AND c.relname = index_names.index_name
              AND c.relkind = 'i'
          )
        SQL
      end

      # Runs until it's done, the time limit in seconds passes, if any, or the
      # block returns false. Either of the latter raises and leaves an unfinished
      # index.
      def rebuild(name, timeout:, &block)
        query("REINDEX INDEX CONCURRENTLY #{qualified(name)}", timeout, &block)
      end

      # Names of the copies of an index left by rebuilds that didn't finish.
      def unfinished(name)
        index = @connection.escape_literal(name)
        query(<<~SQL, QUERY_TIMEOUT).column_values(0)
          WITH index_artifacts AS (
              SELECT
                  c.relname::text AS index_name,
                  substring(c.relname FROM length(#{index}) + 1) AS suffix
              FROM pg_catalog.pg_class c
                  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = #{@connection.escape_literal(@schema)}
                  AND c.relkind = 'i'
                  AND left(c.relname, length(#{index})) = #{index}
          )
          SELECT index_name
          FROM index_artifacts
          WHERE suffix ~ '^_cc(new|old)[0-9]*$'
          ORDER BY index_name
        SQL
      end

      private def monotonic_now
        Process.clock_gettime(Process::CLOCK_MONOTONIC)
      end

      private def qualified(name)
        "#{@connection.quote_ident(@schema)}.#{@connection.quote_ident(name)}"
      end

      private def query(sql, timeout)
        deadline = monotonic_now + (timeout || Float::INFINITY)
        timed_out = false
        @connection.send_query(sql)
        until @connection.block(@poll_interval)
          timed_out = monotonic_now >= deadline
          next if !timed_out && (!block_given? || yield)

          @connection.cancel
          break
        end
        @connection.get_last_result
      rescue => error
        raise unless timed_out

        raise StatementTimeoutError, "statement took longer than #{timeout} seconds: #{error.message}"
      end
    end

    # SQLite rebuilds an index in place, in a transaction. It holds up other
    # writers and, because of its adapter, all of Ruby's threads. It isn't
    # limited, for the reasons given at Runtime#with_statement_limit.
    class SQLite
      def initialize(quote:, query:)
        @query = query
        @quote = quote
      end

      def close
      end

      def existing(names)
        @query.call("SELECT name FROM sqlite_master WHERE type = 'index' AND name IN (#{names.map(&@quote).join(",")})")
          .map { |row| row[:name] || row["name"] }
      end

      def rebuild(name, timeout:)
        @query.call("REINDEX \"#{name.gsub('"', '""')}\"")
      end

      def unfinished(_name)
        []
      end
    end
  end
end
