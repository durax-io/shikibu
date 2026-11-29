# frozen_string_literal: true

module Shikibu
  module Storage
    # Channel insert locks (SEMANTICS §3).
    #
    # channel_messages.id is assigned when a row is inserted, and
    # transactions commit in any order. Readers move a position over the ids
    # of a channel: a broadcast subscription's delivery cursor, the mailbox
    # of a direct channel, the cursor a subscription starts at (the channel's
    # MAX(id)), the id a read_channel_after caller keeps. Were transaction A
    # to take id 5 and B id 6 on one channel, B to commit, a reader to take 6
    # and move its position to 6, and A to commit then, 5 would never be
    # read.
    #
    # So every insert into channel_messages first takes its channel's insert
    # lock in its transaction, and keeps it until the transaction commits or
    # rolls back; an insert outside a transaction runs in a short transaction
    # of its own. An inserter takes an id of a channel only after every
    # earlier inserter of the channel has ended, and PostgreSQL and InnoDB
    # make a commit visible before they release its locks: what a reader sees
    # of a channel is a prefix of its ids. Readers take no lock. romancy
    # takes the same locks with the same SQL.
    #
    # - PostgreSQL: a transaction-scoped advisory lock, whose key the server
    #   computes from the channel name.
    # - MySQL: the exclusive lock on the channel's row of
    #   channel_publish_locks. GET_LOCK belongs to the session, and would
    #   stay held on a pooled connection after the transaction ends.
    # - SQLite: none. One connection writes at a time and keeps the write
    #   lock until it commits.
    #
    # Inserts into one channel commit one at a time. A transaction that
    # publishes to two channels can deadlock with one that publishes to them
    # in the other order (SEMANTICS §9): the database aborts one
    # (TransactionOps#write_conflict?), and an activity attempt it aborts runs
    # again in a new transaction. A step (a workflow-level publish, send_to,
    # post_task) it aborts ends the run, which a later run replays.
    module ChannelLockOps
      PG_CHANNEL_LOCK = "SELECT pg_advisory_xact_lock(hashtextextended('durax:channel:' || ?::text, 0))"
      MYSQL_CHANNEL_LOCK = 'INSERT INTO channel_publish_locks (channel) VALUES (?) ' \
                           'ON DUPLICATE KEY UPDATE channel = channel'
      # Short transactions one insert outside a transaction runs at most
      MAX_CHANNEL_INSERT_ATTEMPTS = 5
      # Lock rows one cleanup removes at most
      CHANNEL_LOCK_CLEANUP_BATCH = 1000

      private

      # Run insert, which inserts into channel_messages on channel, under the
      # channel's insert lock: in the current transaction, or outside one in
      # a short transaction of its own (an autocommit statement would release
      # the lock before the insert). Returns what insert returns.
      #
      # On MySQL the short transaction runs again when it is a deadlock
      # victim. It holds nothing but its lock row, but a new lock row is a
      # fresh insert, whose duplicate-key check takes gap locks: two
      # inserters waiting on a row whose inserter rolls back can deadlock.
      def insert_on_channel(channel, &insert)
        return insert.call if @db.database_type == :sqlite
        return insert_in_transaction(channel, &insert) if in_transaction?

        attempts = 0
        begin
          attempts += 1
          @db.transaction do
            lock_channel(channel)
            insert.call
          end
        rescue Sequel::DatabaseError => e
          retry if mysql? && attempts < MAX_CHANNEL_INSERT_ATTEMPTS && write_conflict?(e)
          raise
        end
      end

      # The insert in the current transaction. A write conflict ends the
      # transaction (TransactionOps#end_on_conflict), and a later insert in it
      # raises the same error.
      def insert_in_transaction(channel, &insert)
        conflict = transaction_state[:conflict]
        raise conflict if conflict

        begin
          lock_channel(channel)
          insert.call
        rescue Sequel::DatabaseError => e
          end_on_conflict(e)
          raise
        end
      end

      def lock_channel(channel)
        @db.run(Sequel.lit(mysql? ? MYSQL_CHANNEL_LOCK : PG_CHANNEL_LOCK, channel))
      end

      # MySQL: remove the lock rows of channels without a message. There is
      # one for every channel ever published to, and a direct channel belongs
      # to one instance. Removing a row never lets two inserters of its
      # channel overlap: the delete waits for the transaction that holds the
      # row, and the next inserter creates the row again once the delete
      # commits. The candidates are read without locks and each row is
      # deleted by a statement of its own, so the cleanup holds one lock row
      # at a time and cannot deadlock with a publisher.
      def cleanup_channel_locks
        messages = @db[:channel_messages]
                   .where(Sequel[:channel_messages][:channel] => Sequel[:channel_publish_locks][:channel])
        channels = @db[:channel_publish_locks].exclude(messages.exists)
                                              .limit(CHANNEL_LOCK_CLEANUP_BATCH).select_map(:channel)
        channels.each { |channel| @db[:channel_publish_locks].where(channel: channel).delete }
      end
    end
  end
end
