# frozen_string_literal: true

module Shikibu
  module Storage
    # SQLite specifics: WAL for file databases.
    module SqliteOps
      SQLITE_BUSY_TIMEOUT_MS = 5000

      private

      # File databases run in WAL (readers do not block the writer, and a
      # reader does not hold up a write on another connection); an activity
      # attempt that read before it wrote restarts on a write conflict (see
      # TransactionOps#attempt_transaction). An in-memory database has no
      # journal to switch.
      def configure_sqlite_connection(conn)
        conn.busy_handler_timeout = SQLITE_BUSY_TIMEOUT_MS
        conn.execute('PRAGMA journal_mode=WAL') unless [':memory:', ''].include?(conn.filename)
      end
    end
  end
end
