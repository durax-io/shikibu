# frozen_string_literal: true

require 'sequel'
require 'json'
require 'securerandom'
require_relative 'channel_ops'
require_relative 'actor_ops'

module Shikibu
  module Storage
    # Sequel-based storage implementation
    class SequelStorage
      include ChannelOps
      include ActorOps

      attr_reader :db
      attr_accessor :notify_enabled

      DEFAULT_LOCK_TIMEOUT = 300 # 5 minutes

      def initialize(database_url, auto_migrate: false)
        @database_url = database_url
        @db = Sequel.connect(database_url)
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
      # Transaction Management
      # ============================================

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

        transaction_state[:callbacks] << block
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

      # ============================================
      # Workflow Definitions
      # ============================================

      def save_workflow_definition(workflow_name:, source_hash:, source_code:)
        if mysql?
          # MySQL: Use INSERT IGNORE + UPDATE
          @db[:workflow_definitions].insert_ignore.insert(
            workflow_name: workflow_name,
            source_hash: source_hash,
            source_code: source_code,
            created_at: current_timestamp
          )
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

      # ============================================
      # Workflow Instances
      # ============================================

      def create_instance(
        instance_id:,
        workflow_name:,
        source_hash:,
        owner_service:,
        input_data:,
        status: Status::RUNNING,
        continued_from: nil,
        sandboxed: false,
        parent_instance_id: nil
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
          framework: FRAMEWORK,
          status: status,
          input_data: serialize_json(input_data),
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
        changed = dataset.update(updates)
        raise LockLostError, instance_id if lock_id && changed.zero?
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
          .where(status: Status::RUNNING)
          .where(locked_by: nil)
          .where(framework: FRAMEWORK)
          .order(:updated_at)
          .limit(limit)
          .select(:instance_id, :workflow_name, :source_hash)
          .map(&:to_h)
      end

      # Atomically claim resumable workflows (status='running', unlocked):
      # select candidates under FOR UPDATE SKIP LOCKED (Postgres/MySQL) then
      # stamp the caller's lock identity, in one transaction. Returned rows
      # are already locked by worker_id.
      def claim_resumable_workflows(worker_id:, limit: 10, timeout: DEFAULT_LOCK_TIMEOUT)
        now = current_timestamp
        expires = now + timeout

        @db.transaction do
          dataset = @db[:workflow_instances]
                    .where(status: Status::RUNNING)
                    .where(locked_by: nil)
                    .where(framework: FRAMEWORK)
                    .order(:updated_at)
                    .limit(limit)
          dataset = dataset.for_update.skip_locked unless @db.database_type == :sqlite

          rows = dataset.select(:instance_id, :workflow_name, :source_hash).all
          return [] if rows.empty?

          ids = rows.map { |r| r[:instance_id] }
          @db[:workflow_instances]
            .where(instance_id: ids)
            .update(locked_by: worker_id, locked_at: now, lock_expires_at: expires, updated_at: now)

          rows.map(&:to_h)
        end
      end

      def find_stale_locked_workflows(stale_threshold_seconds: 300)
        threshold = Time.now - stale_threshold_seconds
        @db[:workflow_instances]
          .where(status: Status::RUNNING)
          .where { lock_expires_at < threshold }
          .where(framework: FRAMEWORK)
          .select(:instance_id, :workflow_name, :locked_by)
          .map(&:to_h)
      end

      # ============================================
      # Distributed Locking
      # ============================================

      def try_acquire_lock(instance_id, worker_id, timeout: DEFAULT_LOCK_TIMEOUT)
        now = Time.now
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
        now = Time.now
        expires_at = now + timeout

        affected = @db[:workflow_instances]
                   .where(instance_id: instance_id, locked_by: worker_id)
                   .update(
                     locked_at: now,
                     lock_expires_at: expires_at
                   )

        affected.positive?
      end

      def lock_held_by?(instance_id, worker_id)
        row = @db[:workflow_instances]
              .where(instance_id: instance_id)
              .select(:locked_by, :lock_expires_at)
              .first

        return false unless row
        return false if row[:locked_by] != worker_id
        return false if row[:lock_expires_at] && row[:lock_expires_at] < Time.now

        true
      end

      # ============================================
      # Workflow History
      # ============================================

      def append_history(instance_id:, activity_id:, event_type:, event_data:, data_type: DataType::JSON,
                         lock_id: nil)
        if lock_id
          # Fenced write: prove we still hold this lock epoch before the row
          # becomes visible.
          changed = @db[:workflow_instances]
                    .where(instance_id: instance_id, locked_by: lock_id)
                    .update(updated_at: current_timestamp)
          raise LockLostError, instance_id if changed.zero?
        end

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
      rescue Sequel::UniqueConstraintViolation
        # Activity already recorded (idempotent)
        nil
      end

      def get_history(instance_id)
        @db[:workflow_history]
          .where(instance_id: instance_id)
          .order(:id)
          .map { |row| deserialize_history_event(row) }
      end

      def archive_history(instance_id)
        now = current_timestamp

        # Copy to archive — the column list is required: without it the
        # INSERT SELECT must supply every table column (including id).
        @db[:workflow_history_archive].insert(
          %i[instance_id activity_id event_type data_type event_data event_data_binary created_at archived_at],
          @db[:workflow_history]
            .where(instance_id: instance_id)
            .select(
              :instance_id, :activity_id, :event_type, :data_type,
              :event_data, :event_data_binary, :created_at,
              Sequel.lit("'#{now}'").as(:archived_at)
            )
        )

        # Delete from main history
        @db[:workflow_history].where(instance_id: instance_id).delete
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

      def register_timer(instance_id:, timer_id:, expires_at:, activity_id: nil)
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

      def find_expired_timers(limit: 100)
        now = Time.now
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

      # ============================================
      # Channel Messages
      # ============================================

      def subscribe_to_channel(instance_id:, channel:, mode:, activity_id: nil, timeout_at: nil)
        if mysql?
          @db[:channel_subscriptions].on_duplicate_key_update(
            mode: mode,
            activity_id: activity_id,
            timeout_at: timeout_at
          ).insert(
            instance_id: instance_id,
            channel: channel,
            mode: mode,
            activity_id: activity_id,
            timeout_at: timeout_at,
            subscribed_at: current_timestamp
          )
        else
          @db[:channel_subscriptions].insert_conflict(
            target: %i[instance_id channel],
            update: { mode: mode, activity_id: activity_id, timeout_at: timeout_at }
          ).insert(
            instance_id: instance_id,
            channel: channel,
            mode: mode,
            activity_id: activity_id,
            timeout_at: timeout_at,
            subscribed_at: current_timestamp
          )
        end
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
        now = Time.now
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

      def add_outbox_event(event_id:, event_type:, event_source:, event_data:, data_type: DataType::JSON)
        if data_type == DataType::BINARY
          @db[:outbox_events].insert(
            event_id: event_id,
            event_type: event_type,
            event_source: event_source,
            data_type: data_type,
            event_data_binary: Sequel.blob(event_data),
            status: OutboxStatus::PENDING,
            created_at: current_timestamp
          )
        else
          @db[:outbox_events].insert(
            event_id: event_id,
            event_type: event_type,
            event_source: event_source,
            data_type: data_type,
            event_data: serialize_json(event_data),
            status: OutboxStatus::PENDING,
            created_at: current_timestamp
          )
        end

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
          # SQLite: serial writes make the two statements effectively atomic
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
        now = Time.now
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
        now = Time.now
        expires_at = now + timeout

        affected = @db[:system_locks]
                   .where(lock_name: lock_name, locked_by: worker_id)
                   .update(
                     locked_at: now,
                     lock_expires_at: expires_at
                   )

        affected.positive?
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

      def configure_database
        case @db.database_type
        when :postgres
          @db.extension :pg_json
        end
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
                 row[:event_data_binary]
               else
                 parse_json(row[:event_data])
               end

        {
          event_id: row[:event_id],
          event_type: row[:event_type],
          event_source: row[:event_source],
          data_type: row[:data_type],
          data: data,
          status: row[:status],
          retry_count: row[:retry_count],
          created_at: row[:created_at]
        }
      end
    end
  end
end
