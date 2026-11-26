# frozen_string_literal: true

module Shikibu
  # Channel-based messaging for workflow communication
  # Supports three modes:
  #   - broadcast: All subscribers receive all messages
  #   - competing: Each message goes to exactly one subscriber
  #   - direct: Point-to-point messaging to specific instance
  #
  # @example Broadcast (pub/sub)
  #   # Workflow A
  #   subscribe 'notifications', mode: :broadcast
  #   message = receive 'notifications', timeout: 60
  #
  #   # Workflow B
  #   publish 'notifications', { type: 'alert', text: 'Hello!' }
  #
  # @example Competing consumers (work queue)
  #   # Worker workflows (multiple instances)
  #   subscribe 'tasks', mode: :competing
  #   task = receive 'tasks'
  #   process(task)
  #
  #   # Producer
  #   publish 'tasks', { job_id: 123, action: 'process' }
  #
  # @example Direct messaging (point-to-point)
  #   # Parent workflow
  #   child_id = start_workflow(ChildWorkflow, parent_id: instance_id)
  #   subscribe 'results', mode: :direct
  #   result = receive 'results', timeout: 300
  #
  #   # Child workflow
  #   send_to parent_id, 'results', { status: 'done', data: result }
  #
  module Channels
    # Message wrapper with metadata
    class Message
      attr_reader :id, :channel, :data, :metadata, :published_at

      def initialize(id:, channel:, data:, metadata: nil, published_at: nil)
        @id = id
        @channel = channel
        @data = data
        @metadata = metadata || {}
        @published_at = published_at
      end

      def [](key)
        @data[key]
      end

      def to_h
        {
          id: @id,
          channel: @channel,
          data: @data,
          metadata: @metadata,
          published_at: @published_at
        }
      end
    end

    # Subscription info
    class Subscription
      attr_reader :channel, :mode, :subscribed_at

      def initialize(channel:, mode:, subscribed_at: nil)
        @channel = channel
        @mode = mode.to_s
        @subscribed_at = subscribed_at || Time.now
      end

      def broadcast?
        @mode == ChannelMode::BROADCAST
      end

      def competing?
        @mode == ChannelMode::COMPETING
      end

      def direct?
        @mode == ChannelMode::DIRECT
      end
    end

    module_function

    # Sealed-channel semantics: while no grants of kind exist for the
    # channel it is open to everyone; once the first grant is issued the
    # operation requires a valid capability token.
    def enforce_channel_capability(ctx, kind, channel, token)
      return unless ctx.storage.capability_grants?(kind, channel)

      raise ChannelPermissionError, "channel '#{channel}' is sealed for #{kind}" if token.nil? || token.empty?

      secret = token.start_with?('cap:') ? token.split(':').last : token
      return if ctx.storage.check_capability(kind, channel, Digest::SHA256.hexdigest(secret))

      raise ChannelPermissionError, "invalid capability for channel '#{channel}'"
    end

    # Subscribe to a channel
    # @param ctx [WorkflowContext] Workflow context
    # @param channel [String] Channel name
    # @param mode [Symbol, String] Subscription mode (:broadcast, :competing, :direct)
    # @raise [ChannelModeConflictError] If channel is already configured with a different mode
    def subscribe(ctx, channel, mode: :broadcast)
      mode_str = mode.to_s
      validate_mode!(mode_str)

      # For direct mode, use instance-specific channel
      actual_channel = if mode_str == ChannelMode::DIRECT
                         "#{channel}:#{ctx.instance_id}"
                       else
                         channel
                       end

      # Determine actual mode (direct maps to competing)
      actual_mode = mode_str == ChannelMode::DIRECT ? ChannelMode::COMPETING : mode_str

      # Check for mode conflict
      existing_mode = ctx.storage.get_channel_mode(actual_channel)
      if existing_mode && existing_mode != actual_mode
        raise ChannelModeConflictError.new(channel, existing_mode, mode_str)
      end

      ctx.storage.subscribe_to_channel(
        instance_id: ctx.instance_id,
        channel: actual_channel,
        mode: actual_mode
      )

      Subscription.new(channel: actual_channel, mode: mode_str)
    end

    # Unsubscribe from a channel
    # @param ctx [WorkflowContext] Workflow context
    # @param channel [String] Channel name
    def unsubscribe(ctx, channel)
      ctx.storage.unsubscribe_from_channel(
        instance_id: ctx.instance_id,
        channel: channel
      )
    end

    # Receive a message from a channel (blocks workflow until message arrives)
    # @param ctx [WorkflowContext] Workflow context
    # @param channel [String] Channel name
    # @param timeout [Numeric, nil] Timeout in seconds (nil = no timeout)
    # @param mode [Symbol, String] Subscription mode
    # @return [Message] Received message
    # @raise [MessageTimeoutError] If timeout expires
    def receive(ctx, channel, timeout: nil, mode: :broadcast, capability_token: nil)
      mode_str = mode.to_s
      activity_id = ctx.generate_activity_id("receive:#{channel}")

      # For direct mode, use instance-specific channel
      actual_channel = if mode_str == ChannelMode::DIRECT
                         "#{channel}:#{ctx.instance_id}"
                       else
                         channel
                       end

      # Check cache during replay
      if ctx.replaying? && ctx.cached_result?(activity_id)
        cached = ctx.get_cached_result(activity_id)
        return build_message_from_cached(cached) if cached[:event_type] == EventType::CHANNEL_MESSAGE_RECEIVED

        # Timeout was recorded
        raise MessageTimeoutError.new(channel, timeout)
      end

      # Enforcement after the replay cache lookup: replays never re-check.
      enforce_channel_capability(ctx, 'channel_sub', channel, capability_token)

      # Try to get pending message immediately
      message, claimed = try_receive_immediate(ctx, actual_channel, mode_str)
      if message
        # Call hook
        ctx.hooks&.on_event_received&.call(ctx.instance_id, actual_channel, message.data)

        record_message_received(ctx, activity_id, actual_channel, message)

        # Competing/direct mode consumes the message: delete it (with the
        # claim) once history is durable so it cannot be delivered again.
        ctx.storage.delete_channel_message(message.id) if claimed

        return message
      end

      # No message available, suspend workflow
      timeout_at = timeout ? Time.now + timeout : nil

      raise WaitForChannelSignal.new(
        channel: actual_channel,
        mode: mode_str == ChannelMode::DIRECT ? ChannelMode::COMPETING : mode_str,
        timeout_at: timeout_at,
        activity_id: activity_id
      )
    end

    # Publish a message to a channel
    # @param ctx [WorkflowContext] Workflow context
    # @param channel [String] Channel name
    # @param data [Object] Message data
    # @param metadata [Hash, nil] Optional metadata
    # @return [String] Message ID
    def publish(ctx, channel, data, metadata: nil, capability_token: nil)
      full_metadata = (metadata || {}).merge(
        source_instance_id: ctx.instance_id,
        source_workflow: ctx.workflow_name,
        published_at: Time.now.iso8601
      )

      enforce_channel_capability(ctx, 'channel_pub', channel, capability_token)

      result = ctx.storage.publish_message(
        channel: channel,
        data: data,
        metadata: full_metadata
      )

      wake_waiting_subscribers(
        ctx.storage,
        channel,
        result,
        data,
        full_metadata,
        worker_id: ctx.worker_id
      )

      # Call hook
      ctx.hooks&.on_event_sent&.call(channel, ctx.workflow_name, data)

      result
    end

    # Send a message directly to a specific workflow instance
    # @param ctx [WorkflowContext] Workflow context
    # @param target_instance_id [String] Target workflow instance ID
    # @param channel [String] Channel name
    # @param data [Object] Message data
    # @param metadata [Hash, nil] Optional metadata
    # @return [String] Message ID
    def send_to(ctx, target_instance_id, channel, data, metadata: nil, capability_token: nil)
      direct_channel = "#{channel}:#{target_instance_id}"

      full_metadata = (metadata || {}).merge(
        source_instance_id: ctx.instance_id,
        source_workflow: ctx.workflow_name,
        target_instance_id: target_instance_id,
        published_at: Time.now.iso8601
      )

      enforce_channel_capability(ctx, 'channel_pub', channel, capability_token)

      message_id = ctx.storage.publish_message(
        channel: direct_channel,
        data: data,
        metadata: full_metadata
      )

      wake_waiting_subscribers(
        ctx.storage,
        direct_channel,
        message_id,
        data,
        full_metadata,
        target_instance_id: target_instance_id,
        worker_id: ctx.worker_id
      )

      message_id
    end

    # Receive without blocking (returns nil if no message)
    # @param ctx [WorkflowContext] Workflow context
    # @param channel [String] Channel name
    # @param mode [Symbol, String] Subscription mode
    # @return [Message, nil] Message or nil
    def try_receive(ctx, channel, mode: :broadcast)
      mode_str = mode.to_s
      actual_channel = if mode_str == ChannelMode::DIRECT
                         "#{channel}:#{ctx.instance_id}"
                       else
                         channel
                       end

      try_receive_immediate(ctx, actual_channel, mode_str).first
    end

    # List active subscriptions for an instance
    # @param ctx [WorkflowContext] Workflow context
    # @return [Array<Subscription>]
    def subscriptions(ctx)
      subs = ctx.storage.db[:channel_subscriptions]
                .where(instance_id: ctx.instance_id)
                .all

      subs.map do |row|
        Subscription.new(
          channel: row[:channel],
          mode: row[:mode],
          subscribed_at: row[:subscribed_at]
        )
      end
    end

    class << self
      private

      def wake_waiting_subscribers(storage, channel, message_id, data, metadata, worker_id:, target_instance_id: nil)
        if target_instance_id
          storage.deliver_channel_message(
            instance_id: target_instance_id,
            channel: channel,
            message_id: message_id,
            data: data,
            metadata: metadata,
            worker_id: worker_id
          )
          return
        end

        storage.find_waiting_subscriptions(channel: channel).each do |sub|
          delivered = storage.deliver_channel_message(
            instance_id: sub[:instance_id],
            channel: channel,
            message_id: message_id,
            data: data,
            metadata: metadata,
            worker_id: worker_id
          )
          break if delivered && sub[:mode] == ChannelMode::COMPETING
        end
      end

      def validate_mode!(mode)
        return if ChannelMode::ALL.include?(mode)

        raise ArgumentError, "Invalid channel mode: #{mode}. Must be one of: #{ChannelMode::ALL.join(', ')}"
      end

      def try_receive_immediate(ctx, channel, mode)
        sub = ctx.storage.get_subscription(instance_id: ctx.instance_id, channel: channel)

        # Get cursor for broadcast mode
        cursor_id = sub&.dig(:cursor_message_id)

        row = ctx.storage.get_next_message(
          channel: channel,
          mode: mode == ChannelMode::DIRECT ? ChannelMode::COMPETING : mode,
          instance_id: ctx.instance_id,
          cursor_id: cursor_id
        )

        return [nil, false] unless row

        # Competing and direct (private channel) both claim the message
        claimed = false
        if [ChannelMode::COMPETING, ChannelMode::DIRECT].include?(mode)
          claimed = ctx.storage.claim_message(
            message_id: row[:message_id],
            instance_id: ctx.instance_id
          )
          return [nil, false] unless claimed
        end

        # Update cursor for broadcast mode
        update_broadcast_cursor(ctx, channel, row[:id]) if mode == ChannelMode::BROADCAST

        [build_message(row), claimed]
      end

      def update_broadcast_cursor(ctx, channel, message_id)
        ctx.storage.db[:channel_subscriptions]
           .where(instance_id: ctx.instance_id, channel: channel)
           .update(cursor_message_id: message_id)
      end

      def build_message(row)
        data = if row[:data_type] == DataType::BINARY
                 row[:data_binary]
               else
                 raw_data = row[:data]
                 raw_data.is_a?(String) ? JSON.parse(raw_data, symbolize_names: true) : raw_data
               end

        metadata = row[:metadata]
        metadata = JSON.parse(metadata, symbolize_names: true) if metadata.is_a?(String)

        Message.new(
          id: row[:message_id],
          channel: row[:channel],
          data: data,
          metadata: metadata,
          published_at: row[:published_at]
        )
      end

      def build_message_from_cached(cached)
        # The cached structure is { event_type: ..., data: { message_id:, channel:, data:, metadata: } }
        msg_data = cached[:data] || {}
        Message.new(
          id: msg_data[:message_id] || SecureRandom.uuid,
          channel: msg_data[:channel] || 'unknown',
          data: msg_data[:data],
          metadata: msg_data[:metadata] || {},
          published_at: msg_data[:published_at]
        )
      end

      def record_message_received(ctx, activity_id, channel, message)
        ctx.storage.append_history(
          lock_id: ctx.lock_id,
          instance_id: ctx.instance_id,
          activity_id: activity_id,
          event_type: EventType::CHANNEL_MESSAGE_RECEIVED,
          event_data: {
            channel: channel,
            message_id: message.id,
            data: message.data,
            metadata: message.metadata
          }
        )

        ctx.cache_result(activity_id, {
                           event_type: EventType::CHANNEL_MESSAGE_RECEIVED,
                           data: message.to_h
                         })
      end
    end
  end
end
