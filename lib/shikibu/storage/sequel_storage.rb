# frozen_string_literal: true

require 'sequel'
require 'json'
require 'securerandom'
require_relative 'channel_ops'
require_relative 'cursor_ops'
require_relative 'wait_ops'
require_relative 'actor_ops'
require_relative 'sqlite_ops'
require_relative 'transaction_ops'
require_relative 'channel_lock_ops'

module Shikibu
  module Storage
    # Sequel-based storage implementation
    class SequelStorage
      include ChannelOps
      include BroadcastCursorOps
      include ChannelWaitOps
      include ActorOps
      include SqliteOps
      include TransactionOps
      include ChannelLockOps

      attr_reader :db
      attr_accessor :notify_enabled

      DEFAULT_LOCK_TIMEOUT = 300 # 5 minutes
      RESUMABLE_STATUSES = [Status::RUNNING, Status::RECURRED].freeze

      def initialize(database_url, auto_migrate: false)
        @database_url = database_url
        @db = Sequel.connect(database_url, **session_options(database_url))
        # Every timestamp is a UTC wall-clock value (the cross-language
        # contract): Time values are written in UTC and naive TIMESTAMP
        # columns read back from PostgreSQL/MySQL are interpreted as UTC.
        @db.timezone = :utc
        @notify_enabled = false

        # Enable extensions based on database type
        configure_database

        # Apply migrations if requested
        Migrations.apply(@db) if auto_migrate
      end

      def close
        @db.disconnect
      end

      # ============================================
      # Workflow Definitions
      # ============================================

      def save_workflow_definition(workflow_name:, source_hash:, source_code:)
        if mysql?
          # The same name and hash is the same source: a duplicate is already there
          insert_unless_exists(:workflow_definitions, %i[workflow_name source_hash],
                               workflow_name: workflow_name,
                               source_hash: source_hash,
                               source_code: source_code,
                               created_at: current_timestamp)
        else
          # PostgreSQL/SQLite: Use ON CONFLICT
          @db[:workflow_definitions].insert_conflict(
            target: %i[workflow_name source_hash],
            update: { source_code: source_code }
          ).insert(
            workflow_name: workflow_name,
            source_hash: source_hash,
            source_code: source_code,
            created_at: current_timestamp
          )
        end
      end

      def get_workflow_definition(workflow_name:, source_hash:)
        @db[:workflow_definitions]
          .where(workflow_name: workflow_name, source_hash: source_hash)
          .first
      end

      # The most recently recorded definition of a workflow
      def get_current_workflow_definition(workflow_name:)
        @db[:workflow_definitions]
          .where(workflow_name: workflow_name)
          .order(Sequel.desc(:created_at))
          .first
      end

      # ============================================
      # Workflow Instances
      # ============================================

      # framework names the runtime that runs the instance: 'ruby' (Shikibu),
      # 'go' (Romancy) or 'python' (Edda). Each runtime runs only the
      # instances of its own framework.
      def create_instance(
        instance_id:,
        workflow_name:,
        source_hash:,
        owner_service:,
        input_data:,
        status: Status::RUNNING,
        continued_from: nil,
        sandboxed: false,
        parent_instance_id: nil,
        framework: FRAMEWORK
      )
        unless sandboxed
          [parent_instance_id, continued_from].compact.uniq.each do |parent_id|
            parent_sandboxed = @db[:workflow_instances].where(instance_id: parent_id).get(:sandboxed)
            raise ArgumentError, "parent instance #{parent_id} not found" if parent_sandboxed.nil?

            if parent_sandboxed.to_i != 0
              sandboxed = true
              break
            end
          end
        end

        @db[:workflow_instances].insert(
          instance_id: instance_id,
          workflow_name: workflow_name,
          source_hash: source_hash,
          owner_service: owner_service,
          framework: framework,
          status: status,
          # The column is NOT NULL: no input is JSON null (a Go child's zero value)
          input_data: JSON.generate(input_data),
          continued_from: continued_from,
          sandboxed: sandboxed ? 1 : 0,
          started_at: current_timestamp,
          updated_at: current_timestamp
        )
        instance_id
      end

      def get_instance(instance_id)
        row = @db[:workflow_instances].where(instance_id: instance_id).first
        return nil unless row

        deserialize_instance(row)
      end

      def update_instance_status(instance_id, status, output_data: nil, current_activity_id: nil,
                                 lock_id: nil)
        updates = {
          status: status,
          updated_at: current_timestamp
        }
        updates[:output_data] = serialize_json(output_data) if output_data
        updates[:current_activity_id] = current_activity_id if current_activity_id

        dataset = @db[:workflow_instances].where(instance_id: instance_id)
        dataset = dataset.where(locked_by: lock_id) if lock_id
        # Terminal statuses are absorbing: never flip back to running/waiting
        # or to another terminal status; rewriting the same one is a no-op.
        dataset = dataset.where(Sequel.|({ status: status }, Sequel.~(status: Status::TERMINAL)))
        changed = dataset.update(updates)
        raise_status_write_refused(instance_id, lock_id) if lock_id && changed.zero?

        changed.positive?
      end

      # Cancel a cancellable instance and drop its timers and channel
      # subscriptions so nothing can resume it. Returns true if cancelled.
      # Compensating instances are not cancellable: their compensations must finish.
      def cancel_instance(instance_id)
        @db.transaction do
          changed = @db[:workflow_instances]
                    .where(instance_id: instance_id, status: Status::CANCELLABLE)
                    .update(status: Status::CANCELLED, updated_at: current_timestamp)
          next false if changed.zero?

          @db[:workflow_timer_subscriptions].where(instance_id: instance_id).delete
          @db[:channel_subscriptions].where(instance_id: instance_id).delete
          true
        end
      end

      # End one recur iteration in a single fenced transaction. The lock proof
      # inside archive_history happens before any cleanup, so a stale run rolls
      # everything back. channel_delivery_cursors deliberately survive: broadcast
      # progress is part of the instance identity, not of one iteration's waits.
      def prepare_recur(instance_id:, input_data:, lock_id:)
        transaction do
          archive_history(instance_id, lock_id: lock_id)
          @db[:channel_subscriptions].where(instance_id: instance_id).delete
          @db[:workflow_timer_subscriptions].where(instance_id: instance_id).delete
          @db[:workflow_group_memberships].where(instance_id: instance_id).delete
          clear_compensations(instance_id)

          changed = @db[:workflow_instances]
                    .where(instance_id: instance_id, locked_by: lock_id)
                    .exclude(status: Status::TERMINAL)
                    .update(
                      status: Status::RECURRED,
                      input_data: serialize_json(input_data),
                      current_activity_id: nil,
                      updated_at: current_timestamp
                    )
          raise_status_write_refused(instance_id, lock_id) if changed.zero?
        end
      end

      def list_instances(limit: 100, offset: 0, status_filter: nil, workflow_name: nil)
        query = @db[:workflow_instances].order(Sequel.desc(:updated_at))
        query = query.where(status: status_filter) if status_filter
        query = query.where(workflow_name: workflow_name) if workflow_name
        query = query.limit(limit).offset(offset)

        query.map { |row| deserialize_instance(row) }
      end

      def find_resumable_workflows(limit: 10)
        @db[:workflow_instances]
          .where(status: RESUMABLE_STATUSES)
          .where(locked_by: nil)
          .where(framework: FRAMEWORK)
          .order(:updated_at)
          .limit(limit)
          .select(:instance_id, :workflow_name, :source_hash)
          .map(&:to_h)
      end

      # Atomically claim resumable workflows (running first, then recurred,
      # unlocked): select candidates under FOR UPDATE SKIP LOCKED (Postgres/MySQL)
      # then stamp the caller's lock identity, in one transaction. Returned rows
      # are already locked by worker_id. workflow_names limits the claim to
      # the workflows this worker has registered (nil = any): claiming what
      # it cannot run only to release it again would starve the instance.
      # No source-hash filter: a resume runs the registered class whatever
      # hash the instance was started under.
      def claim_resumable_workflows(worker_id:, limit: 10, timeout: DEFAULT_LOCK_TIMEOUT, workflow_names: nil)
        now = current_timestamp
        expires = now + timeout

        immediate_transaction do
          rows = []
          [Status::RUNNING, Status::RECURRED].each do |status|
            remaining = limit - rows.length
            break unless remaining.positive?

            # MySQL locks every row a locking read reads. Two status ranges
            # cannot use idx_instances_claim for updated_at order, so MySQL
            # sorts (it also sorts a small table without the hint) and locks
            # every candidate. One status with the index hint reads in claim order.
            rows.concat(resumable_claim_dataset(status: status, limit: remaining, workflow_names: workflow_names).all)
          end
          return [] if rows.empty?

          ids = rows.map { |r| r[:instance_id] }
          @db[:workflow_instances]
            .where(instance_id: ids)
            .update(locked_by: worker_id, locked_at: now, lock_expires_at: expires, updated_at: now)

          rows.map(&:to_h)
        end
      end

      def find_stale_locked_workflows(stale_threshold_seconds: 300)
        threshold = current_timestamp - stale_threshold_seconds
        @db[:workflow_instances]
          .where(status: RESUMABLE_STATUSES)
          .where { lock_expires_at < threshold }
          .where(framework: FRAMEWORK)
          .select(:instance_id, :workflow_name, :locked_by)
          .map(&:to_h)
      end

      # ============================================
      # Distributed Locking
      # ============================================

      def try_acquire_lock(instance_id, worker_id, timeout: DEFAULT_LOCK_TIMEOUT)
        now = current_timestamp
        expires_at = now + timeout

        # Single conditional UPDATE: claim the row only when it is unlocked
        # or its lease has expired. Atomic on all dialects — no SELECT FOR
        # UPDATE needed, and it cannot block on another claimant's row lock.
        affected = @db[:workflow_instances]
                   .where(instance_id: instance_id)
                   .where(
                     Sequel.|(
                       { locked_by: nil },
                       Sequel.lit('lock_expires_at < ?', now)
                     )
                   )
                   .update(
                     locked_by: worker_id,
                     locked_at: now,
                     lock_expires_at: expires_at,
                     lock_timeout_seconds: timeout
                   )

        affected.positive?
      end

      def release_lock(instance_id, worker_id)
        @db[:workflow_instances]
          .where(instance_id: instance_id, locked_by: worker_id)
          .update(
            locked_by: nil,
            locked_at: nil,
            lock_expires_at: nil,
            lock_timeout_seconds: nil
          )
      end

      def refresh_lock(instance_id, worker_id, timeout: DEFAULT_LOCK_TIMEOUT)
        now = current_timestamp
        expires_at = now + timeout

        affected = @db[:workflow_instances]
                   .where(instance_id: instance_id, locked_by: worker_id)
                   .update(
                     locked_at: now,
                     lock_expires_at: expires_at
                   )

        affected.positive?
      end

      # Lock proof (fencing check): touch the row only while lock_id still
      # holds it. Like any update of the row it locks it until the
      # transaction ends, so what follows in the transaction is ordered
      # against a lease steal, and a run that lost its lease stops here.
      # @raise [LockLostError] unless lock_id holds the instance
      def assert_lock_held!(instance_id, lock_id)
        changed = @db[:workflow_instances]
                  .where(instance_id: instance_id, locked_by: lock_id)
                  .update(updated_at: current_timestamp)
        raise LockLostError, instance_id if changed.zero?
      end

      def lock_held_by?(instance_id, worker_id)
        # Compare in SQL: SQLite returns timestamps as strings.
        now = current_timestamp
        @db[:workflow_instances]
          .where(instance_id: instance_id, locked_by: worker_id)
          .where(Sequel.|({ lock_expires_at: nil }, Sequel.lit('lock_expires_at >= ?', now)))
          .any?
      end

      # Stale-lock sweep: release the lease only if it is still held by the
      # holder the sweep observed (a fresh re-acquisition is left alone).
      def force_release_lock(instance_id, expected_holder)
        @db[:workflow_instances]
          .where(instance_id: instance_id, locked_by: expected_holder)
          .update(locked_by: nil, locked_at: nil, lock_expires_at: nil)
          .positive?
      end

      # ============================================
      # Workflow History
      # ============================================

      def append_history(instance_id:, activity_id:, event_type:, event_data:, data_type: DataType::JSON,
                         lock_id: nil)
        # Savepoint: a duplicate insert must not abort an enclosing
        # transaction (PostgreSQL aborts the whole transaction otherwise).
        @db.transaction(savepoint: true) do
          # Fenced write: prove we still hold this lock epoch before the row
          # becomes visible.
          assert_lock_held!(instance_id, lock_id) if lock_id

          if data_type == DataType::BINARY
            @db[:workflow_history].insert(
              instance_id: instance_id,
              activity_id: activity_id,
              event_type: event_type,
              data_type: data_type,
              event_data_binary: Sequel.blob(event_data),
              created_at: current_timestamp
            )
          else
            @db[:workflow_history].insert(
              instance_id: instance_id,
              activity_id: activity_id,
              event_type: event_type,
              data_type: data_type,
              event_data: serialize_json(event_data),
              created_at: current_timestamp
            )
          end
        end
      rescue Sequel::UniqueConstraintViolation
        # Activity already recorded (idempotent)
        nil
      end

      # Count the rows and stored data bytes of the instance's current
      # iteration history. Byte counts are octets, not characters: the
      # JSON text column through the dialect's byte-length function, the
      # binary column directly (SEMANTICS §5).
      def get_history_stats(instance_id)
        byte_expression = case @db.database_type
                          when :postgres
                            'COALESCE(octet_length(event_data), 0) + COALESCE(octet_length(event_data_binary), 0)'
                          when :mysql
                            'COALESCE(LENGTH(event_data), 0) + COALESCE(LENGTH(event_data_binary), 0)'
                          else
                            'COALESCE(LENGTH(CAST(event_data AS BLOB)), 0) + COALESCE(LENGTH(event_data_binary), 0)'
                          end
        row = @db[:workflow_history]
              .where(instance_id: instance_id)
              .select(Sequel.lit('COUNT(*) AS events'),
                      Sequel.lit("COALESCE(SUM(#{byte_expression}), 0) AS bytes"))
              .first
        [row[:events].to_i, row[:bytes].to_i]
      end

      def get_history(instance_id)
        @db[:workflow_history]
          .where(instance_id: instance_id)
          .order(:id)
          .map { |row| deserialize_history_event(row) }
      end

      # The largest archived history row id of the instance, or zero when it
      # has no archived rows. Recur iterations use this fixed, growing value
      # to tell otherwise identical activity ids apart in idempotency keys.
      def max_archived_history_id(instance_id)
        @db[:workflow_history_archive]
          .where(instance_id: instance_id)
          .get(Sequel.function(:coalesce, Sequel.function(:max, :id), 0)).to_i
      end

      # Move the instance's history into the archive. Fenced by lock_id when
      # given; rows are copied with bound values (no dialect-specific
      # timestamp literal in an INSERT ... SELECT).
      def archive_history(instance_id, lock_id: nil)
        now = current_timestamp
        columns = %i[instance_id activity_id event_type data_type event_data event_data_binary created_at]

        @db.transaction do
          assert_lock_held!(instance_id, lock_id) if lock_id

          rows = @db[:workflow_history].where(instance_id: instance_id).order(:id).select(*columns).all
          @db[:workflow_history_archive].multi_insert(rows.map { |r| r.merge(archived_at: now) }) unless rows.empty?

          # Delete from main history
          @db[:workflow_history].where(instance_id: instance_id).delete
        end
      end

      # ============================================
      # Compensations
      # ============================================

      def push_compensation(instance_id:, activity_id:, activity_name:, args:)
        @db[:workflow_compensations].insert(
          instance_id: instance_id,
          activity_id: activity_id,
          activity_name: activity_name,
          args: serialize_json(args),
          created_at: current_timestamp
        )
      end

      def get_compensations(instance_id)
        @db[:workflow_compensations]
          .where(instance_id: instance_id)
          .order(Sequel.desc(:created_at))
          .map do |row|
            {
              id: row[:id],
              instance_id: row[:instance_id],
              activity_id: row[:activity_id],
              activity_name: row[:activity_name],
              args: parse_json(row[:args]),
              created_at: row[:created_at]
            }
          end
      end

      def clear_compensations(instance_id)
        @db[:workflow_compensations].where(instance_id: instance_id).delete
      end

      # ============================================
      # Timer Subscriptions
      # ============================================

      # Register (upsert) a timer; fenced by lock_id when given.
      def register_timer(instance_id:, timer_id:, expires_at:, activity_id: nil, lock_id: nil)
        @db.transaction do
          assert_lock_held!(instance_id, lock_id) if lock_id

          if mysql?
            # MySQL: Use INSERT ... ON DUPLICATE KEY UPDATE
            @db[:workflow_timer_subscriptions].on_duplicate_key_update(
              expires_at: expires_at,
              activity_id: activity_id
            ).insert(
              instance_id: instance_id,
              timer_id: timer_id,
              expires_at: expires_at,
              activity_id: activity_id,
              created_at: current_timestamp
            )
          else
            @db[:workflow_timer_subscriptions].insert_conflict(
              target: %i[instance_id timer_id],
              update: { expires_at: expires_at, activity_id: activity_id }
            ).insert(
              instance_id: instance_id,
              timer_id: timer_id,
              expires_at: expires_at,
              activity_id: activity_id,
              created_at: current_timestamp
            )
          end
        end
      end

      def find_expired_timers(limit: 100)
        now = current_timestamp
        @db[:workflow_timer_subscriptions]
          .where { expires_at <= now }
          .order(:expires_at)
          .limit(limit)
          .map(&:to_h)
      end

      def remove_timer(instance_id:, timer_id:)
        @db[:workflow_timer_subscriptions]
          .where(instance_id: instance_id, timer_id: timer_id)
          .delete
      end

      # Delete one timer row by its primary key; true when that row existed.
      def remove_timer_by_id(id)
        @db[:workflow_timer_subscriptions].where(id: id).delete.positive?
      end

      # One timer, if it exists and is due (the same test as find_expired_timers)
      def find_expired_timer(instance_id:, timer_id:)
        now = current_timestamp
        @db[:workflow_timer_subscriptions]
          .where(instance_id: instance_id, timer_id: timer_id)
          .where { expires_at <= now }
          .first
      end

      # ============================================
      # Channel Messages
      # ============================================

      def subscribe_to_channel(instance_id:, channel:, mode:, activity_id: nil, timeout_at: nil)
        row = {
          instance_id: instance_id,
          channel: channel,
          mode: mode,
          activity_id: activity_id,
          timeout_at: timeout_at,
          subscribed_at: current_timestamp
        }
        # A new broadcast subscriber only sees messages published after it
        # subscribed (cursor starts at the channel's current MAX(id), as in
        # edda). A durable delivery cursor wins: it survives recur cleanup,
        # so re-subscribing in the next iteration continues where the last one
        # stopped instead of skipping messages published meanwhile.
        if mode == ChannelMode::BROADCAST
          existing = get_subscription(instance_id: instance_id, channel: channel)
          durable_cursor = broadcast_delivery_cursor(instance_id: instance_id, channel: channel)
          if durable_cursor.nil?
            legacy_cursor = existing&.dig(:cursor_message_id)
            durable_cursor = legacy_cursor.nil? ? new_broadcast_cursor(channel) : legacy_cursor
            record_broadcast_delivery_cursor(instance_id: instance_id, channel: channel, cursor_id: durable_cursor)
          end
          row[:cursor_message_id] = durable_cursor
        end

        if mysql?
          @db[:channel_subscriptions].on_duplicate_key_update(
            mode: mode,
            activity_id: activity_id,
            timeout_at: timeout_at
          ).insert(row)
        else
          @db[:channel_subscriptions].insert_conflict(
            target: %i[instance_id channel],
            update: { mode: mode, activity_id: activity_id, timeout_at: timeout_at }
          ).insert(row)
        end
      end

      def new_broadcast_cursor(channel)
        @db[:channel_messages].where(channel: channel).max(:id) || 0
      end

      def unsubscribe_from_channel(instance_id:, channel:)
        @db[:channel_subscriptions]
          .where(instance_id: instance_id, channel: channel)
          .delete
      end

      def get_subscription(instance_id:, channel:)
        @db[:channel_subscriptions]
          .where(instance_id: instance_id, channel: channel)
          .first
      end

      # Get the mode for a channel (from first subscription)
      # @param channel [String] Channel name
      # @return [String, nil] The mode or nil if no subscriptions exist
      def get_channel_mode(channel)
        row = @db[:channel_subscriptions]
              .where(channel: channel)
              .select(:mode)
              .first
        row&.dig(:mode)
      end

      def find_waiting_subscriptions(channel:, limit: 100)
        @db[:channel_subscriptions]
          .where(channel: channel)
          .where { Sequel.~(activity_id: nil) }
          .limit(limit)
          .map(&:to_h)
      end

      def find_timed_out_subscriptions(limit: 100)
        now = current_timestamp
        ruby_instances = @db[:workflow_instances].where(framework: 'ruby').select(:instance_id)
        @db[:channel_subscriptions]
          .where(instance_id: ruby_instances)
          .where { timeout_at <= now }
          .where { Sequel.~(timeout_at: nil) }
          .limit(limit)
          .map(&:to_h)
      end

      # ============================================
      # Outbox
      # ============================================

      def add_outbox_event(event_id:, event_type:, event_source:, event_data:, data_type: nil, content_type: nil)
        # Bytes are a String in the binary encoding, as on a channel
        # (SEMANTICS §3); every other value is JSON.
        data_type ||= MessageData.bytes?(event_data) ? DataType::BINARY : DataType::JSON
        content_type ||= data_type == DataType::BINARY ? 'application/octet-stream' : 'application/json'

        row = {
          event_id: event_id,
          event_type: event_type,
          event_source: event_source,
          data_type: data_type,
          content_type: content_type,
          status: OutboxStatus::PENDING,
          created_at: current_timestamp
        }
        if data_type == DataType::BINARY
          row[:event_data_binary] = Sequel.blob(event_data)
        else
          # JSON null is the JSON text null, not SQL NULL: a JSON row always has its data.
          row[:event_data] = JSON.generate(event_data)
        end
        @db[:outbox_events].insert(row)

        # Send NOTIFY for new outbox event (deferred if in transaction)
        notify_payload = { evt_id: event_id, evt_type: event_type }
        if in_transaction?
          register_post_commit_callback do
            send_notify(Notify::Channel::OUTBOX_PENDING, notify_payload)
          end
        else
          send_notify(Notify::Channel::OUTBOX_PENDING, notify_payload)
        end
      end

      def get_pending_outbox_events(limit: 100)
        stale_before = current_timestamp - ChannelOps::OUTBOX_CLAIM_STALE_SECONDS
        claimable = Sequel.|(
          { status: [OutboxStatus::PENDING, OutboxStatus::FAILED] },
          Sequel.&(
            { status: OutboxStatus::PROCESSING },
            Sequel.lit('COALESCE(claimed_at, published_at) < ?', stale_before)
          )
        )

        if supports_skip_locked?
          # PostgreSQL/MySQL: Use SELECT FOR UPDATE SKIP LOCKED
          # This allows multiple workers to fetch different events without blocking
          @db.transaction do
            rows = @db[:outbox_events]
                   .where(claimable)
                   .order(:created_at)
                   .limit(limit)
                   .for_update
                   .skip_locked
                   .all

            return [] if rows.empty?

            # Mark as processing and stamp the claim time so a crashed
            # relayer's claim becomes reclaimable after the staleness window.
            event_ids = rows.map { |r| r[:event_id] }
            @db[:outbox_events]
              .where(event_id: event_ids)
              .update(status: OutboxStatus::PROCESSING, claimed_at: current_timestamp)

            rows.map { |row| deserialize_outbox_event(row) }
          end
        else
          # SQLite: an IMMEDIATE transaction takes the write lock before the
          # SELECT, so two relayers cannot both claim the same rows.
          @db.transaction(mode: :immediate) do
            rows = @db[:outbox_events]
                   .where(claimable)
                   .order(:created_at)
                   .limit(limit)
                   .all

            return [] if rows.empty?

            event_ids = rows.map { |r| r[:event_id] }
            @db[:outbox_events]
              .where(event_id: event_ids)
              .update(status: OutboxStatus::PROCESSING, claimed_at: current_timestamp)

            rows.map { |row| deserialize_outbox_event(row) }
          end
        end
      end

      def release_outbox_events(event_ids)
        return 0 if event_ids.empty?

        events = @db[:outbox_events].where(event_id: event_ids, status: OutboxStatus::PROCESSING)
        events.update(status: OutboxStatus::PENDING, claimed_at: nil)
      end

      def mark_outbox_published(event_id)
        @db[:outbox_events]
          .where(event_id: event_id)
          .update(
            status: OutboxStatus::PUBLISHED,
            published_at: current_timestamp,
            claimed_at: nil
          )
      end

      def mark_outbox_failed(event_id, error_message)
        @db[:outbox_events]
          .where(event_id: event_id)
          .update(
            status: OutboxStatus::FAILED,
            last_error: error_message,
            retry_count: Sequel[:retry_count] + 1,
            claimed_at: nil
          )
      end

      def mark_outbox_expired(event_id, error_message)
        @db[:outbox_events]
          .where(event_id: event_id)
          .update(
            status: OutboxStatus::EXPIRED,
            last_error: error_message,
            claimed_at: nil
          )
      end

      def mark_outbox_invalid(event_id, error_message)
        @db[:outbox_events]
          .where(event_id: event_id)
          .update(
            status: OutboxStatus::INVALID,
            last_error: error_message,
            claimed_at: nil
          )
      end

      # ============================================
      # System Locks
      # ============================================

      def try_acquire_system_lock(lock_name, worker_id, timeout: 30)
        now = current_timestamp
        expires_at = now + timeout

        # Try to insert new lock
        begin
          @db[:system_locks].insert(
            lock_name: lock_name,
            locked_by: worker_id,
            locked_at: now,
            lock_expires_at: expires_at
          )
          return true
        rescue Sequel::UniqueConstraintViolation
          # Lock exists, try to acquire if expired
        end

        # Try to take over expired lock
        affected = @db[:system_locks]
                   .where(lock_name: lock_name)
                   .where { lock_expires_at < now }
                   .update(
                     locked_by: worker_id,
                     locked_at: now,
                     lock_expires_at: expires_at
                   )

        affected.positive?
      end

      def release_system_lock(lock_name, worker_id)
        @db[:system_locks]
          .where(lock_name: lock_name, locked_by: worker_id)
          .delete
      end

      def refresh_system_lock(lock_name, worker_id, timeout: 30)
        now = current_timestamp
        expires_at = now + timeout

        affected = @db[:system_locks]
                   .where(lock_name: lock_name, locked_by: worker_id)
                   .update(
                     locked_at: now,
                     lock_expires_at: expires_at
                   )

        affected.positive?
      end

      # Release every instance lease held under an identity of worker_id, and
      # delete the named system locks held under one. The identities are the
      # shapes Shikibu writes: worker_id#<16 hex>, worker_id#cancel-<16 hex>
      # and worker_id#restart-<16 hex>. Matching is by exact prefix and exact
      # length in characters, never LIKE: worker ids may contain LIKE
      # metacharacters, and MySQL's default collation must not equate holders
      # that differ only in case or accents. Returns the number of instance rows.
      def release_locks_of_worker(worker_id, system_locks: [])
        identity = worker_identity_condition(worker_id)
        transaction do
          released = @db[:workflow_instances]
                     .where(framework: FRAMEWORK)
                     .where(identity)
                     .update(
                       locked_by: nil,
                       locked_at: nil,
                       lock_expires_at: nil,
                       lock_timeout_seconds: nil,
                       updated_at: current_timestamp
                     )
          system_locks.each do |lock_name|
            @db[:system_locks].where(lock_name: lock_name).where(identity).delete
          end
          released
        end
      end

      # ============================================
      # Notifications (PostgreSQL LISTEN/NOTIFY)
      # ============================================

      # Send workflow resumable notification
      # @param instance_id [String] Workflow instance ID
      # @param workflow_name [String, nil] Optional workflow name
      def notify_workflow_resumable(instance_id, workflow_name = nil)
        send_notify(Notify::Channel::WORKFLOW_RESUMABLE, { wf_id: instance_id, wf_name: workflow_name })
      end

      private

      def worker_identity_condition(worker_id)
        shapes = [
          ["#{worker_id}#", worker_id.length + 17],
          ["#{worker_id}#cancel-", worker_id.length + 24],
          ["#{worker_id}#restart-", worker_id.length + 25]
        ]
        shapes.map { |prefix, exact_length| worker_identity_shape_condition(prefix, exact_length) }
              .reduce { |combined, condition| Sequel.|(combined, condition) }
      end

      def worker_identity_shape_condition(prefix, exact_length)
        prefix_condition = if mysql?
                             Sequel.lit('CAST(SUBSTR(locked_by, 1, ?) AS BINARY) = CAST(? AS BINARY)',
                                        prefix.length, prefix)
                           else
                             Sequel.lit('SUBSTR(locked_by, 1, ?) = ?', prefix.length, prefix)
                           end
        length_function = mysql? ? 'CHAR_LENGTH' : 'LENGTH'
        Sequel.&(prefix_condition, Sequel.lit("#{length_function}(locked_by) = ?", exact_length))
      end

      def resumable_claim_dataset(status:, limit:, workflow_names:)
        dataset = @db[:workflow_instances]
                  .where(status: status, locked_by: nil, framework: FRAMEWORK)
                  .order(:updated_at)
                  .limit(limit)
        dataset = dataset.where(workflow_name: workflow_names) if workflow_names
        dataset = dataset.for_update.skip_locked unless @db.database_type == :sqlite
        dataset.select(*resumable_claim_columns)
      end

      def resumable_claim_columns
        if mysql?
          [Sequel.lit('/*+ INDEX(workflow_instances idx_instances_claim) */ instance_id'),
           :workflow_name, :source_hash]
        else
          %i[instance_id workflow_name source_hash]
        end
      end

      def configure_database
        case @db.database_type
        when :postgres
          @db.extension :pg_json
        end
      end

      # For the kernel's own transactions that read before they write (a
      # pending re-check before a wait registration, a candidate scan before
      # a claim). SQLite begins them IMMEDIATE: a deferred transaction that
      # has read cannot take the write lock once another connection has
      # written since (SQLITE_BUSY, or SQLITE_BUSY_SNAPSHOT under WAL, at
      # once, whatever the busy timeout). Activity transactions stay
      # deferred: they run user code of any length, and holding the write
      # lock across it would stall every other writer.
      def immediate_transaction(&)
        return @db.transaction(mode: :immediate, &) if @db.database_type == :sqlite

        @db.transaction(&)
      end

      # Send PostgreSQL NOTIFY (PostgreSQL-only, no-op for other databases)
      # @param channel [String] Notification channel name
      # @param payload [Hash] Payload to send as JSON
      def send_notify(channel, payload)
        return unless @notify_enabled && @db.database_type == :postgres

        payload_json = JSON.generate(payload, ascii_only: true)
        @db.run(Sequel.lit('SELECT pg_notify(?, ?)', channel, payload_json))
      rescue Sequel::DatabaseError => e
        warn "[Shikibu::Storage] Failed to send NOTIFY on #{channel}: #{e.message}"
      end

      def current_timestamp
        # Return Time object - Sequel handles DB-specific formatting
        Time.now.utc
      end

      # Per-connection session setup.
      # PostgreSQL/MySQL: pin the session to UTC. The schema's zone-less
      # TIMESTAMP columns hold UTC wall clocks, and the server's own clock
      # (NOW()/CURRENT_TIMESTAMP defaults, other ports' comparisons) must
      # agree with them whatever the server's default zone is.
      # MySQL: READ COMMITTED, as on PostgreSQL. The kernel's protocols do
      # not expect REPEATABLE READ's stale snapshots and gap locks.
      # SQLite: wait for locks with a busy handler that releases the GVL;
      # the busy_timeout Sequel sets holds it, so a thread waiting for a
      # lock another thread holds stalls that holder until the wait fails.
      def session_options(database_url)
        case database_url.to_s
        when /\Apostgres/ then { connect_sqls: ["SET TIME ZONE 'UTC'"] }
        when /\Amysql/
          { connect_sqls: ["SET time_zone = '+00:00'", 'SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED'] }
        when /\Asqlite/ then { after_connect: method(:configure_sqlite_connection) }
        else {}
        end
      end

      # A fenced status write matched no row: the instance already
      # terminated while lock_id still holds it, or the lock was lost.
      def raise_status_write_refused(instance_id, lock_id)
        row = @db[:workflow_instances].where(instance_id: instance_id).select(:locked_by, :status).first
        if row && row[:locked_by] == lock_id && Status::TERMINAL.include?(row[:status])
          raise InstanceTerminatedError, instance_id
        end

        raise LockLostError, instance_id
      end

      # Insert a row unless one with the same unique key exists. PostgreSQL
      # and SQLite skip it with ON CONFLICT DO NOTHING (a unique violation
      # would abort an enclosing PostgreSQL transaction); MySQL keeps the
      # transaction usable after a duplicate-key error, which is rescued.
      # INSERT IGNORE (and SQLite's INSERT OR IGNORE) would also turn
      # truncation, NOT NULL and foreign-key errors into a silent no-op.
      def insert_unless_exists(table, target, row)
        if mysql?
          begin
            @db[table].insert(row)
          rescue Sequel::UniqueConstraintViolation
            nil
          end
        else
          @db[table].insert_conflict(target: target).insert(row)
        end
      end

      def mysql?
        @db.database_type == :mysql
      end

      def supports_skip_locked?
        %i[postgres mysql].include?(@db.database_type)
      end

      def serialize_json(data)
        return nil if data.nil?

        JSON.generate(data)
      end

      def parse_json(json_str)
        return nil if json_str.nil?

        JSON.parse(json_str, symbolize_names: true)
      end

      def deserialize_instance(row)
        {
          instance_id: row[:instance_id],
          workflow_name: row[:workflow_name],
          source_hash: row[:source_hash],
          owner_service: row[:owner_service],
          framework: row[:framework],
          status: row[:status],
          current_activity_id: row[:current_activity_id],
          continued_from: row[:continued_from],
          sandboxed: row[:sandboxed].to_i != 0,
          started_at: row[:started_at],
          updated_at: row[:updated_at],
          input_data: parse_json(row[:input_data]),
          output_data: row[:output_data] ? parse_json(row[:output_data]) : nil,
          locked_by: row[:locked_by],
          locked_at: row[:locked_at],
          lock_expires_at: row[:lock_expires_at]
        }
      end

      def deserialize_history_event(row)
        data = if row[:data_type] == DataType::BINARY
                 row[:event_data_binary]
               else
                 parse_json(row[:event_data])
               end

        {
          id: row[:id],
          instance_id: row[:instance_id],
          activity_id: row[:activity_id],
          event_type: row[:event_type],
          data_type: row[:data_type],
          data: data,
          created_at: row[:created_at]
        }
      end

      def deserialize_outbox_event(row)
        data = if row[:data_type] == DataType::BINARY
                 row[:event_data_binary].to_s.b
               else
                 parse_json(row[:event_data])
               end

        {
          event_id: row[:event_id],
          event_type: row[:event_type],
          event_source: row[:event_source],
          data_type: row[:data_type],
          content_type: row[:content_type],
          data: data,
          status: row[:status],
          retry_count: row[:retry_count],
          created_at: row[:created_at]
        }
      end
    end
  end
end
