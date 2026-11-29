# frozen_string_literal: true

module Shikibu
  module Storage
    # Transactions: their nesting and post-commit callbacks, the transaction
    # of an activity attempt, and write conflicts (a transaction that lost a
    # race for a lock, which only running it again from the start can help;
    # SEMANTICS §9).
    module TransactionOps
      MAX_WRITE_CONFLICT_RESTARTS = 10
      WRITE_CONFLICT_BACKOFF_SECONDS = 0.01
      # MySQL's ER_LOCK_DEADLOCK
      MYSQL_LOCK_DEADLOCK = 1213

      # Thread-local storage for transaction state
      # Tracks nesting depth and post-commit callbacks
      def transaction_state
        Thread.current[:shikibu_tx_state] ||= { depth: 0, callbacks: [] }
      end

      # Register a callback to be executed after successful commit of the outermost transaction
      # @param block [Proc] The callback to execute after commit
      # @raise [RuntimeError] If called outside of a transaction
      def register_post_commit_callback(&block)
        raise 'Not in transaction' unless in_transaction?
        # A raw Sequel transaction (not opened via #transaction) has no
        # callback list of ours; defer to Sequel's own commit hook.
        return @db.after_commit(&block) if transaction_state[:depth].zero?

        transaction_state[:callbacks] << block
      end

      # Run block after the current transaction commits (dropped on
      # rollback), or immediately when no transaction is open.
      def after_commit(&)
        return yield unless in_transaction?

        register_post_commit_callback(&)
      end

      def transaction(&)
        state = transaction_state
        state[:depth] += 1
        committed = false

        begin
          result = @db.transaction(&)
          committed = true

          # Execute callbacks only after successful commit of outermost transaction
          if state[:depth] == 1
            callbacks = state[:callbacks].dup
            state[:callbacks].clear
            callbacks.each(&:call)
          end

          result
        ensure
          state[:depth] -= 1
          # Clear callbacks on rollback (when not committed) at outermost level
          state[:callbacks].clear if state[:depth].zero? && !committed
        end
      end

      def in_transaction?
        @db.in_transaction?
      end

      # One activity attempt in its own transaction. When the attempt hits a
      # write conflict (#write_conflict?), it is rolled back and run again in
      # a new transaction, up to MAX_WRITE_CONFLICT_RESTARTS times. A restart
      # is not a retry. When an attempt runs inside a transaction it did not
      # begin, the error goes up to that transaction's owner. A nested
      # activity no longer has attempts of its own: a write conflict in its
      # body is an error of the outer attempt, which restarts as a whole.
      def attempt_transaction(&)
        return transaction(&) if in_transaction?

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

      # A write conflict of an attempt running inside a transaction it did
      # not begin: the transaction's owner handles it, so this attempt
      # neither retries nor records it. A nested activity has no attempt of
      # its own; a conflict in its body is the outer attempt's error.
      def nested_write_conflict?(error)
        in_transaction? && write_conflict?(error)
      end

      private

      # Whether error (or the driver error Sequel wraps in it) ended its
      # transaction in a lost race for a lock:
      #
      # - SQLite: a busy error. A deferred transaction that read before it
      #   writes holds a read snapshot, and in WAL mode its first write fails
      #   at once when another connection holds the write lock or has
      #   committed since the snapshot.
      # - PostgreSQL and MySQL: the database chose the transaction as the
      #   victim of a deadlock (40P01, 1213) and aborted it (MySQL rolls it
      #   back). Run again, the victim waits for the other one's commit
      #   instead.
      def write_conflict?(error)
        wrapped = error.wrapped_exception if error.respond_to?(:wrapped_exception)
        [error, error.cause, wrapped].compact.any? { |e| busy_or_deadlock?(e) }
      end

      def busy_or_deadlock?(error)
        return true if defined?(SQLite3::BusyException) && error.is_a?(SQLite3::BusyException)
        return true if defined?(PG::TRDeadlockDetected) && error.is_a?(PG::TRDeadlockDetected)

        defined?(Mysql2::Error) && error.is_a?(Mysql2::Error) && error.error_number == MYSQL_LOCK_DEADLOCK
      end
    end
  end
end
