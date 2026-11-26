# frozen_string_literal: true

module Shikibu
  module Storage
    # Channel claim/wait-registration operations mixed into SequelStorage.
    # Methods use @db and the storage helpers exactly as in SequelStorage.
    module ChannelOps
      # How old a channel-message claim must be before another competing
      # consumer may take it over. Aligned with the workflow lock lease (300s).
      CHANNEL_CLAIM_STALE_SECONDS = 300

      # How old an outbox 'processing' claim must be before another relayer
      # may reclaim it. Aligned with the workflow lock lease (300s).
      OUTBOX_CLAIM_STALE_SECONDS = 300

      def claim_message(message_id:, instance_id:)
        now = current_timestamp
        stale_before = now - ChannelOps::CHANNEL_CLAIM_STALE_SECONDS
        terminal_owners = @db[:workflow_instances]
                          .where(status: %w[completed failed cancelled])
                          .select(:instance_id)

        # Takeover path: same instance (idempotent, refreshes claimed_at),
        # stale claim, or claim owned by a terminal workflow instance.
        taken = @db[:channel_message_claims]
                .where(message_id: message_id)
                .where(
                  Sequel.|(
                    { instance_id: instance_id },
                    Sequel.lit('claimed_at < ?', stale_before),
                    Sequel.lit('instance_id IN ?', terminal_owners)
                  )
                )
                .update(instance_id: instance_id, claimed_at: now)
        return true if taken.positive?

        # Fresh claim (no existing row)
        @db[:channel_message_claims].insert(
          message_id: message_id,
          instance_id: instance_id,
          claimed_at: now
        )
        true
      rescue Sequel::UniqueConstraintViolation
        false
      end

      def get_next_message(channel:, mode:, instance_id:, cursor_id: nil)
        case mode
        when ChannelMode::COMPETING
          get_next_competing_message(channel, instance_id)
        when ChannelMode::BROADCAST
          get_next_broadcast_message(channel, instance_id, cursor_id)
        end
      end

      # Deliver a channel message directly to a specific workflow instance
      # Used for Point-to-Point delivery (e.g., shikibuinstanceid targeting)
      # @param instance_id [String] Target workflow instance ID
      # @param channel [String] Channel name (event type)
      # @param message_id [String] Message ID
      # @param data [Object] Message data
      # @param metadata [Hash] Message metadata
      # @param worker_id [String] Worker ID for locking
      # @return [Hash, nil] Delivery result or nil if delivery failed
      def deliver_channel_message(instance_id:, channel:, message_id:, data:, metadata:, worker_id:)
        # Try to acquire lock on the workflow instance
        return nil unless try_acquire_lock(instance_id, worker_id)

        begin
          result = @db.transaction do
            # Find waiting subscription for this channel
            sub = @db[:channel_subscriptions]
                  .where(instance_id: instance_id, channel: channel)
                  .where { Sequel.~(activity_id: nil) }
                  .first

            # No waiting subscription found
            next nil unless sub

            activity_id = sub[:activity_id]

            # Competing mode: claim before recording history so a concurrent
            # live claimer cannot double-process. Claim failure -> skip.
            if sub[:mode] == ChannelMode::COMPETING &&
               !claim_message_in_transaction(message_id: message_id, instance_id: instance_id)
              next nil
            end

            # Record message received in history (for deterministic replay)
            append_history(
              instance_id: instance_id,
              activity_id: activity_id,
              event_type: EventType::CHANNEL_MESSAGE_RECEIVED,
              event_data: {
                channel: channel,
                message_id: message_id,
                data: data,
                metadata: metadata,
                published_at: Time.now.iso8601
              }
            )

            # Competing mode consumes the message: delete it (with the
            # claim) once history is durable so it cannot be delivered again.
            if sub[:mode] == ChannelMode::COMPETING
              @db[:channel_message_claims].where(message_id: message_id).delete
              @db[:channel_messages].where(message_id: message_id).delete
            end

            # Clear activity_id from subscription (no longer waiting)
            @db[:channel_subscriptions]
              .where(instance_id: instance_id, channel: channel)
              .update(activity_id: nil, timeout_at: nil)

            # Update workflow instance status to running
            update_instance_status(instance_id, Status::RUNNING)

            { instance_id: instance_id, activity_id: activity_id }
          end

          # Send NOTIFY for workflow resumable (outside transaction for PostgreSQL)
          send_notify(Notify::Channel::WORKFLOW_RESUMABLE, { wf_id: instance_id }) if result

          result
        rescue StandardError => e
          warn "[Shikibu::Storage] Failed to deliver #{message_id} to #{instance_id}: #{e.class}: #{e.message}"
          nil
        ensure
          # Always release the lock
          release_lock(instance_id, worker_id)
        end
      end

      # Cleanup old channel messages older than retention_days
      # @param retention_days [Integer] Number of days to retain messages
      # @return [Integer] Number of deleted messages
      def cleanup_old_channel_messages(retention_days:)
        cutoff_time = Time.now - (retention_days * 24 * 60 * 60)
        @db[:channel_messages]
          .where { published_at < cutoff_time }
          .delete
      end

      def get_next_competing_message(channel, instance_id)
        # Hidden only when a *different live* instance holds a fresh claim.
        # Own claims stay visible (replay drain); stale or terminal-owner
        # claims are reclaimable via claim_message takeover.
        stale_before = Time.now.utc - ChannelOps::CHANNEL_CLAIM_STALE_SECONDS
        terminal_owners = @db[:workflow_instances]
                          .where(status: %w[completed failed cancelled])
                          .select(:instance_id)
        hidden_claims = @db[:channel_message_claims]
                        .exclude(instance_id: instance_id)
                        .where { claimed_at >= stale_before }
                        .exclude(instance_id: terminal_owners)
                        .select(:message_id)

        row = @db[:channel_messages]
              .where(channel: channel)
              .exclude(message_id: hidden_claims)
              .order(:published_at)
              .first
        deserialize_channel_message(row)
      end

      def get_next_broadcast_message(channel, _instance_id, cursor_id)
        query = @db[:channel_messages].where(channel: channel)
        query = query.where { id > cursor_id } if cursor_id
        row = query.order(:id).first
        deserialize_channel_message(row)
      end

      def deserialize_channel_message(row)
        return nil unless row

        data = if row[:data_type] == DataType::BINARY
                 row[:data_binary]
               else
                 parse_json(row[:data])
               end
        metadata = parse_json(row[:metadata])

        {
          id: row[:id],
          message_id: row[:message_id],
          channel: row[:channel],
          data: data,
          metadata: metadata,
          published_at: row[:published_at]
        }
      end

      def publish_message(channel:, data:, metadata: nil, data_type: DataType::JSON)
        message_id = SecureRandom.uuid

        if data_type == DataType::BINARY
          @db[:channel_messages].insert(
            channel: channel,
            message_id: message_id,
            data_type: data_type,
            data_binary: Sequel.blob(data),
            metadata: metadata ? serialize_json(metadata) : nil,
            published_at: current_timestamp
          )
        else
          @db[:channel_messages].insert(
            channel: channel,
            message_id: message_id,
            data_type: data_type,
            data: serialize_json(data),
            metadata: metadata ? serialize_json(metadata) : nil,
            published_at: current_timestamp
          )
        end

        # Send NOTIFY for new message (deferred if in transaction)
        notify_payload = { ch: channel, msg_id: message_id }
        if in_transaction?
          register_post_commit_callback do
            send_notify(Notify::Channel::CHANNEL_MESSAGE, notify_payload)
          end
        else
          send_notify(Notify::Channel::CHANNEL_MESSAGE, notify_payload)
        end

        message_id
      end

      # Atomically register that a workflow is waiting for a channel message
      # and release its lock. Re-checks for a deliverable pending message
      # inside the registration transaction: if one exists the wait is NOT
      # registered and the instance stays 'running' (lock still released) so
      # the resumable sweep replays it into the pending message. This closes
      # the missed-wakeup window between the caller's pending check and the
      # wait registration.
      #
      # @return [Boolean] true if the wait was registered, false if a pending
      #   message was found (workflow left running, lock released)
      def register_channel_wait(instance_id:, worker_id:, channel:, mode:, activity_id:, timeout_at: nil)
        @db.transaction do
          # Verify lock ownership
          inst = @db[:workflow_instances].where(instance_id: instance_id).first
          raise "Instance not found: #{instance_id}" unless inst
          raise "Worker #{worker_id} does not hold lock for #{instance_id}" unless inst[:locked_by] == worker_id

          # Re-check pending inside the tx
          if pending_channel_message?(instance_id: instance_id, channel: channel, mode: mode)
            # Release the lock only; keep status='running' so the resumable
            # sweep replays into the pending message.
            @db[:workflow_instances]
              .where(instance_id: instance_id)
              .update(locked_by: nil, locked_at: nil, lock_expires_at: nil, updated_at: Time.now.utc)
            next false
          end

          # Register the wait (subscription upsert) and mark the instance
          subscribe_to_channel(
            instance_id: instance_id,
            channel: channel,
            mode: mode,
            activity_id: activity_id,
            timeout_at: timeout_at
          )
          update_instance_status(
            instance_id,
            Status::WAITING_FOR_MESSAGE,
            current_activity_id: activity_id
          )
          @db[:workflow_instances]
            .where(instance_id: instance_id)
            .update(locked_by: nil, locked_at: nil, lock_expires_at: nil)
          true
        end
      end

      # Requeue 'waiting_for_message' workflows that have pending messages.
      # Backstop for the residual missed-wakeup race: under read-committed
      # isolation a publisher's waiting-subscriber scan can still run before
      # the wait registration commits.
      #
      # @return [Integer] Number of workflows requeued
      def requeue_channel_waits_with_pending
        waiting = @db[:channel_subscriptions]
                  .join(:workflow_instances, instance_id: :instance_id)
                  .where(Sequel[:workflow_instances][:status] => Status::WAITING_FOR_MESSAGE)
                  .where(Sequel[:workflow_instances][:locked_by] => nil)
                  .where(Sequel[:workflow_instances][:framework] => 'ruby')
                  .where { Sequel.~(Sequel[:channel_subscriptions][:activity_id] => nil) }
                  .select_all(:channel_subscriptions)
                  .all

        requeued = 0
        waiting.each do |sub|
          next unless pending_channel_message?(
            instance_id: sub[:instance_id],
            channel: sub[:channel],
            mode: sub[:mode]
          )

          @db[:workflow_instances]
            .where(instance_id: sub[:instance_id])
            .update(status: Status::RUNNING, updated_at: current_timestamp)
          requeued += 1
        end
        requeued
      end

      # Delete a channel message and its claim (explicit claim delete first:
      # SQLite may run with foreign keys off, so ON DELETE CASCADE cannot be
      # relied upon).
      def delete_channel_message(message_id)
        @db.transaction do
          @db[:channel_message_claims].where(message_id: message_id).delete
          @db[:channel_messages].where(message_id: message_id).delete
        end
      end

      # True if a deliverable pending message exists for this subscription.
      # Broadcast: any message after the cursor. Competing: not hidden by a
      # fresh claim of a different live instance.
      def pending_channel_message?(instance_id:, channel:, mode:)
        case mode
        when ChannelMode::BROADCAST
          sub = get_subscription(instance_id: instance_id, channel: channel)
          cursor = sub&.dig(:cursor_message_id) || 0
          !@db[:channel_messages]
            .where(channel: channel)
            .where { id > cursor }
            .empty?
        else # competing (+ direct, which resolves to a private channel)
          stale_before = Time.now.utc - CHANNEL_CLAIM_STALE_SECONDS
          terminal_owners = @db[:workflow_instances]
                            .where(status: %w[completed failed cancelled])
                            .select(:instance_id)
          hidden_claims = @db[:channel_message_claims]
                          .exclude(instance_id: instance_id)
                          .where { claimed_at >= stale_before }
                          .exclude(instance_id: terminal_owners)
                          .select(:message_id)
          !@db[:channel_messages]
            .where(channel: channel)
            .exclude(message_id: hidden_claims)
            .empty?
        end
      end

      # In-transaction variant of claim_message used by
      # deliver_channel_message (same takeover rules).
      def claim_message_in_transaction(message_id:, instance_id:)
        now = current_timestamp
        stale_before = now - CHANNEL_CLAIM_STALE_SECONDS
        terminal_owners = @db[:workflow_instances]
                          .where(status: %w[completed failed cancelled])
                          .select(:instance_id)

        taken = @db[:channel_message_claims]
                .where(message_id: message_id)
                .where(
                  Sequel.|(
                    { instance_id: instance_id },
                    Sequel.lit('claimed_at < ?', stale_before),
                    Sequel.lit('instance_id IN ?', terminal_owners)
                  )
                )
                .update(instance_id: instance_id, claimed_at: now)
        return true if taken.positive?

        @db[:channel_message_claims].insert(
          message_id: message_id,
          instance_id: instance_id,
          claimed_at: now
        )
        true
      rescue Sequel::UniqueConstraintViolation
        false
      end
    end
  end
end
