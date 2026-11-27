# frozen_string_literal: true

module Shikibu
  module Storage
    # SQLite specifics: WAL for file databases and the restart of an activity
    # attempt that hits a write conflict.
    module SqliteOps
      SQLITE_BUSY_TIMEOUT_MS = 5000
      MAX_WRITE_CONFLICT_RESTARTS = 10
      WRITE_CONFLICT_BACKOFF_SECONDS = 0.01

      # One activity attempt in its own transaction. On SQLite a transaction
      # that read before its first write fails at once (SQLITE_BUSY, or
      # SQLITE_BUSY_SNAPSHOT under WAL) when another connection wrote in
      # between; the attempt is rolled back and run again in a new
      # transaction, up to MAX_WRITE_CONFLICT_RESTARTS times. A restart is not
      # a retry. Nested in another activity's transaction the error goes up to
      # the outer attempt, which restarts as a whole.
      def attempt_transaction(&)
        return transaction(&) if @db.database_type != :sqlite || in_transaction?

        restarts = 0
        begin
          transaction(&)
        rescue StandardError => e
          raise unless write_conflict?(e) && restarts < MAX_WRITE_CONFLICT_RESTARTS

          restarts += 1
          Kernel.sleep(WRITE_CONFLICT_BACKOFF_SECONDS * restarts)
          retry
        end
      end

      # A write conflict of an activity nested in another activity's
      # transaction: the outer attempt restarts as a whole, so the inner one
      # neither retries nor records it.
      def nested_write_conflict?(error)
        @db.database_type == :sqlite && in_transaction? && write_conflict?(error)
      end

      private

      # File databases run in WAL (readers do not block the writer, and a
      # reader does not hold up a write on another connection); an activity
      # attempt that read before it wrote restarts on a write conflict (see
      # #attempt_transaction). An in-memory database has no journal to switch.
      def configure_sqlite_connection(conn)
        conn.busy_handler_timeout = SQLITE_BUSY_TIMEOUT_MS
        conn.execute('PRAGMA journal_mode=WAL') unless [':memory:', ''].include?(conn.filename)
      end

      # A SQLite busy error (also as the cause Sequel wraps it in)
      def write_conflict?(error)
        error.is_a?(SQLite3::BusyException) || error.cause.is_a?(SQLite3::BusyException)
      end
    end
  end
end
