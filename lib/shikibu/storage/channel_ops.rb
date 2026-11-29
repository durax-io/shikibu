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
        claim_message_in_transaction(message_id: message_id, instance_id: instance_id)
      end

      def get_next_message(channel:, mode:, instance_id:, cursor_id: nil)
        case mode
        when ChannelMode::COMPETING
          get_next_competing_message(channel, instance_id)
        when ChannelMode::BROADCAST
          get_next_broadcast_message(channel, instance_id, cursor_id)
        end
      end

      # How many messages of a competing channel a delivery considers, the
      # oldest visible ones first
      DELIVERY_CANDIDATES = 10

      # Deliver a pending channel message to an instance waiting on channel,
      # under the instance lock (fresh epoch identity) with fenced writes.
      # Only a registered wait takes a message: the instance must be
      # waiting_for_message with the wait's activity id on the subscription;
      # anyone else leaves the message pending for its next receive.
      # The message is the oldest one the instance may receive now on the
      # subscriptions its wait is registered on (SEMANTICS §3, #next_delivery):
      # broadcast advances the cursor past it; competing/direct claims it and
      # deletes it with its claim once the history record is written.
      # message_id, the message whose publish woke the instance, plays no
      # part: the wakes of two publishes run after their commits, in either
      # order, and handing over the later message first would deliver the two
      # out of order. A message already consumed or received is not pending,
      # so a late wake delivers it no second time.
      # @param worker_id [String] Worker ID (an epoch suffix is added)
      # @return [Hash, nil] Delivery result or nil if nothing was delivered
      def deliver_channel_message(instance_id:, channel:, worker_id:, message_id: nil)
        lock_id = "#{worker_id}##{SecureRandom.hex(8)}"
        return nil unless try_acquire_lock(instance_id, lock_id)

        begin
          result = immediate_transaction do
            subscriptions = @db[:channel_subscriptions].where(instance_id: instance_id)
            activity_id = subscriptions.where(channel: channel).get(:activity_id)
            next nil unless activity_id

            # Conditional flip: only a waiting instance is resumed by delivery
            resumed = @db[:workflow_instances]
                      .where(instance_id: instance_id, locked_by: lock_id, status: Status::WAITING_FOR_MESSAGE)
                      .update(status: Status::RUNNING, updated_at: current_timestamp)
            next nil if resumed.zero?

            message, sub = next_delivery(instance_id, subscriptions.where(activity_id: activity_id).all)
            raise Sequel::Rollback unless message

            recorded = append_history(
              lock_id: lock_id,
              instance_id: instance_id,
              activity_id: activity_id,
              event_type: EventType::CHANNEL_MESSAGE_RECEIVED,
              event_data: received_record(sub[:channel], message)
            )
            # The wait already has an outcome: leave the message unconsumed
            raise Sequel::Rollback unless recorded

            consume_delivered_message(sub, message)

            { instance_id: instance_id, activity_id: activity_id }
          end

          # Send NOTIFY for workflow resumable (outside transaction for PostgreSQL)
          send_notify(Notify::Channel::WORKFLOW_RESUMABLE, { wf_id: instance_id }) if result

          result
        rescue StandardError => e
          warn "[Shikibu::Storage] Failed to deliver on #{channel} (woken by #{message_id}) to #{instance_id}: " \
               "#{e.class}: #{e.message}"
          nil
        ensure
          release_lock(instance_id, lock_id)
        end
      end

      # The history entry of a delivery. The worker delivers to the instances
      # of every runtime, and the entry says what its data is: bytes, in
      # base64, or JSON (Edda reads an entry without data_type as one that a
      # version recording only objects wrote, and replays other data as an
      # empty object).
      def received_record(channel, message)
        { channel: channel, message_id: message[:message_id], metadata: message[:metadata],
          published_at: Time.now.utc.iso8601 }.merge(MessageData.encode(message[:data]))
      end

      # A receive consumed a message on channel: clear the subscription's
      # registered wait (it is satisfied) and, for broadcast, advance the
      # cursor past the message's row id.
      def mark_channel_message_consumed(instance_id:, channel:, cursor_message_id: nil)
        if cursor_message_id
          @db[:channel_subscriptions].where(instance_id: instance_id, channel: channel)
                                     .update(cursor_message_id: cursor_message_id)
          record_broadcast_delivery_cursor(instance_id: instance_id, channel: channel, cursor_id: cursor_message_id)
        end
        end_channel_wait(instance_id: instance_id, channel: channel)
      end

      # Cleanup old channel messages older than retention_days
      # @param retention_days [Integer] Number of days to retain messages
      # @return [Integer] Number of deleted messages
      def cleanup_old_channel_messages(retention_days:)
        cutoff_time = current_timestamp - (retention_days * 24 * 60 * 60)
        @db[:channel_messages]
          .where { published_at < cutoff_time }
          .delete
      end

      def get_next_competing_message(channel, instance_id)
        deserialize_channel_message(visible_competing_messages(channel, instance_id).order(:id).first)
      end

      def get_next_broadcast_message(channel, _instance_id, cursor_id)
        query = @db[:channel_messages].where(channel: channel)
        query = query.where { id > cursor_id } if cursor_id
        row = query.order(:id).first
        deserialize_channel_message(row)
      end

      def deserialize_channel_message(row)
        return nil unless row

        # Bytes are a String in the binary encoding (SEMANTICS §3)
        data = if row[:data_type] == DataType::BINARY
                 row[:data_binary].to_s.b
               else
                 parse_json(row[:data])
               end
        metadata = parse_json(row[:metadata])

        {
          id: row[:id],
          message_id: row[:message_id],
          channel: row[:channel],
          data_type: row[:data_type],
          data: data,
          metadata: metadata,
          published_at: row[:published_at]
        }
      end

      # Data that is bytes (a String in the binary encoding) is stored as a
      # binary message, which every runtime receives as bytes (SEMANTICS §3);
      # other data as JSON.
      def publish_message(channel:, data:, metadata: nil, data_type: DataType::JSON)
        message_id = SecureRandom.uuid
        data_type = DataType::BINARY if MessageData.bytes?(data)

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
            # No data is JSON null: a JSON message always has its data.
            data: JSON.generate(data),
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
      # also_channels are further [channel, mode] pairs the same receive
      # waits on (wait_event also waits on the instance's own direct
      # channel): a message pending on any of them keeps the instance
      # running; otherwise the wait is registered on each, its timeout on
      # channel only.
      #
      # @return [Boolean] true if the wait was registered, false if a pending
      #   message was found (workflow left running, lock released)
      # @raise [LockLostError] unless worker_id still holds the lock
      # @raise [InstanceTerminatedError] if the instance already terminated
      def register_channel_wait(instance_id:, worker_id:, channel:, mode:, activity_id:, timeout_at: nil,
                                also_channels: [])
        waits = [[channel, mode], *also_channels].uniq(&:first)
        immediate_transaction do
          # A broadcast subscription this registration creates takes its
          # cursor before the re-check. Taken after it, under READ COMMITTED
          # the cursor could pass a message committed in between that the
          # re-check missed, and the requeue backstop would never see it.
          waits.each do |wait_channel, wait_mode|
            if wait_mode == ChannelMode::BROADCAST && get_subscription(instance_id: instance_id,
                                                                       channel: wait_channel).nil?
              subscribe_to_channel(instance_id: instance_id, channel: wait_channel, mode: wait_mode)
            end
          end

          # Re-check pending inside the tx
          pending = waits.any? do |wait_channel, wait_mode|
            pending_channel_message?(instance_id: instance_id, channel: wait_channel, mode: wait_mode)
          end
          if pending
            # Release the lock only (fenced); keep status='running' so the
            # resumable sweep replays into the pending message.
            raise LockLostError, instance_id if release_lock(instance_id, worker_id).zero?

            next false
          end

          # Suspend and release first, fenced on the lock (terminal statuses
          # are absorbing); only then register the wait on the subscription.
          suspended = @db[:workflow_instances]
                      .where(instance_id: instance_id, locked_by: worker_id)
                      .exclude(status: Status::TERMINAL)
                      .update(status: Status::WAITING_FOR_MESSAGE, current_activity_id: activity_id,
                              locked_by: nil, locked_at: nil, lock_expires_at: nil, lock_timeout_seconds: nil,
                              updated_at: current_timestamp)
          raise_status_write_refused(instance_id, worker_id) if suspended.zero?

          waits.each_with_index do |(wait_channel, wait_mode), index|
            subscribe_to_channel(
              instance_id: instance_id,
              channel: wait_channel,
              mode: wait_mode,
              activity_id: activity_id,
              timeout_at: index.zero? ? timeout_at : nil
            )
          end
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

          requeued += 1 if requeue_waiting_instance(sub[:instance_id])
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
          cursor = broadcast_delivery_cursor(instance_id: instance_id, channel: channel) ||
                   sub&.dig(:cursor_message_id) || 0
          !@db[:channel_messages]
            .where(channel: channel)
            .where { id > cursor }
            .empty?
        else # competing (+ direct, which resolves to a private channel)
          !visible_competing_messages(channel, instance_id).empty?
        end
      end

      # In-transaction variant of claim_message used by
      # deliver_channel_message (same takeover rules).
      def claim_message_in_transaction(message_id:, instance_id:)
        # Lock the message row first (SQLite transactions are serialized
        # already). Every claimer does, so competing claims of one message
        # queue up here: inside a transaction the loser waits for the winner
        # to commit and then finds the message consumed, instead of racing
        # it into a deadlock (MySQL) or a claims FK violation over the claim
        # and the message rows. A consumed message is not claimed.
        message = @db[:channel_messages].where(message_id: message_id)
        message = message.for_update unless @db.database_type == :sqlite
        return false unless message.get(:message_id)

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

        # Savepoint: losing the insert race must not abort an enclosing
        # transaction on PostgreSQL.
        @db.transaction(savepoint: true) do
          @db[:channel_message_claims].insert(
            message_id: message_id,
            instance_id: instance_id,
            claimed_at: now
          )
        end
        true
      rescue Sequel::UniqueConstraintViolation, Sequel::ForeignKeyConstraintViolation
        # Lost the claim race, or the message was consumed meanwhile
        false
      end

      private

      # Flip one waiting, unlocked instance back to running and clear its
      # wait in the same transaction: it replays into its receive, so the
      # registered activity id and deadline are void (a later timeout must
      # not fire for them). Conditional: a concurrent cancel/delivery since
      # the scan wins. Per id, so MySQL never updates workflow_instances
      # while reading it in a subquery (error 1093).
      def requeue_waiting_instance(instance_id)
        @db.transaction do
          changed = @db[:workflow_instances]
                    .where(instance_id: instance_id, status: Status::WAITING_FOR_MESSAGE, locked_by: nil)
                    .update(status: Status::RUNNING, updated_at: current_timestamp)
          next false if changed.zero?

          @db[:channel_subscriptions].where(instance_id: instance_id).update(activity_id: nil, timeout_at: nil)
          true
        end
      end

      # The messages of a competing channel that instance_id may claim, as a
      # dataset. A message is hidden only while a *different live* instance
      # holds a fresh claim on it: the instance's own claims stay visible
      # (replay drain), and stale or terminal-owner claims are taken over by
      # claim_message.
      def visible_competing_messages(channel, instance_id)
        stale_before = Time.now.utc - CHANNEL_CLAIM_STALE_SECONDS
        terminal_owners = @db[:workflow_instances].where(status: Status::TERMINAL).select(:instance_id)
        hidden_claims = @db[:channel_message_claims]
                        .exclude(instance_id: instance_id)
                        .where { claimed_at >= stale_before }
                        .exclude(instance_id: terminal_owners)
                        .select(:message_id)
        @db[:channel_messages].where(channel: channel).exclude(message_id: hidden_claims)
      end

      # The message a delivery hands instance_id, whose wait is registered on
      # subs, with the subscription it comes from ([message, sub]; nil when
      # there is none): the oldest message the instance may receive now, as
      # its receive would take them (SEMANTICS §3). On a broadcast
      # subscription that is the first message after its cursor; on a
      # competing one (a direct channel is one), the first message it can
      # claim, which is claimed here. Across the subscriptions of one wait
      # (wait_event waits on the event type and the instance's direct
      # channel) the smaller row id comes first.
      def next_delivery(instance_id, subs)
        candidates = subs.flat_map { |sub| delivery_candidates(sub).map { |message| [message, sub] } }
        candidates.sort_by { |message, _| message[:id] }.find do |message, sub|
          sub[:mode] == ChannelMode::BROADCAST ||
            claim_message_in_transaction(message_id: message[:message_id], instance_id: instance_id)
        end
      end

      # The pending messages of sub a delivery may hand over, oldest first
      def delivery_candidates(sub)
        if sub[:mode] == ChannelMode::BROADCAST
          cursor = broadcast_delivery_cursor(instance_id: sub[:instance_id], channel: sub[:channel]) ||
                   sub[:cursor_message_id]
          return [get_next_broadcast_message(sub[:channel], sub[:instance_id], cursor)].compact
        end

        visible_competing_messages(sub[:channel], sub[:instance_id])
          .order(:id).limit(DELIVERY_CANDIDATES).all
          .map { |row| deserialize_channel_message(row) }
      end

      # Consume a delivered message and clear the wait, on every
      # subscription it is registered on
      def consume_delivered_message(sub, message)
        if sub[:mode] == ChannelMode::BROADCAST
          @db[:channel_subscriptions].where(instance_id: sub[:instance_id], channel: sub[:channel])
                                     .update(cursor_message_id: message[:id])
          record_broadcast_delivery_cursor(instance_id: sub[:instance_id], channel: sub[:channel],
                                           cursor_id: message[:id])
        else
          delete_channel_message(message[:message_id])
        end
        end_channel_wait(instance_id: sub[:instance_id], channel: sub[:channel])
      end
    end
  end
end
