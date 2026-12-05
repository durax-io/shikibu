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

      # The CloudEvents attributes of an event that a CloudEvents endpoint
      # stored (SEMANTICS §3c): :specversion, :id, :source and :type, those of
      # :time, :datacontenttype, :dataschema and :subject that the event has,
      # and :extensions. nil for a message without them, such as one published
      # from workflow code. Earlier versions of Shikibu stored the attributes
      # under their own names, and such messages read too.
      def cloudevent
        if @metadata.key?(:ce_type)
          attributes_from(->(name) { @metadata[:"ce_#{name}"] }, @metadata[:ce_extensions] || {})
        elsif @metadata[:specversion].is_a?(String) && @metadata[:type].is_a?(String)
          attributes_from(->(name) { @metadata[name] },
                          @metadata.except(*CLOUDEVENT_ATTRIBUTES, *SHIKIBU_EVENT_METADATA))
        end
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

      # The message as a step records it: bytes in base64 (SEMANTICS §3).
      def to_record
        to_h.merge(MessageData.encode(@data))
      end

      # The message that a record of to_record holds.
      def self.from_record(record)
        new(id: record[:id], channel: record[:channel], data: MessageData.decode(record),
            metadata: record[:metadata], published_at: record[:published_at])
      end

      CLOUDEVENT_ATTRIBUTES = %i[specversion id source type time datacontenttype dataschema subject].freeze
      # What else the metadata of an event that an earlier version stored had.
      SHIKIBU_EVENT_METADATA = %i[data data_base64 source_service published_at].freeze

      private

      def attributes_from(read, extensions)
        attributes = CLOUDEVENT_ATTRIBUTES.each_with_object({}) do |name, found|
          value = read.call(name)
          found[name] = value unless value.nil?
        end
        attributes.merge(extensions: extensions)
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
    #
    # A seal on L also covers every physical name "L:..." (the direct
    # channel of instance X for L is "L:X"), so naming the physical channel
    # cannot bypass the seal send_to and receive enforce on L.
    def enforce_channel_capability(ctx, kind, channel, token)
      enforce_capability(ctx.storage, kind, channel, token)
    end

    # enforce_channel_capability for callers holding only the storage
    # (the CloudEvents ingress).
    def enforce_capability(storage, kind, channel, token)
      channel_seal_scopes(channel).each do |scope|
        next unless storage.capability_grants?(kind, scope)

        raise ChannelPermissionError, "channel '#{scope}' is sealed for #{kind}" if token.nil? || token.empty?

        secret = token.start_with?('cap:') ? token.split(':').last : token
        next if storage.check_capability(kind, scope, Digest::SHA256.hexdigest(secret))

        raise ChannelPermissionError, "invalid capability for channel '#{scope}'"
      end
    end

    # A direct channel "L:X" belongs to instance X: another existing
    # instance may not subscribe to, receive from or read it, sealed or not
    # (sending to it stays allowed). Instance IDs may contain ':', so every
    # split point is a candidate X.
    def enforce_direct_privacy(ctx, channel)
      owners = (1...channel.length).select { |i| channel[i] == ':' }.map { |i| channel[(i + 1)..] }
      owners.each do |owner|
        next if owner == ctx.instance_id || ctx.storage.get_instance(owner).nil?

        raise ChannelPermissionError, "channel '#{channel}' is the direct channel of #{owner}"
      end
    end

    # Subscribe to a channel
    # @param ctx [WorkflowContext] Workflow context
    # @param channel [String] Channel name
    # @param mode [Symbol, String] Subscription mode (:broadcast, :competing, :direct)
    # @raise [ChannelModeConflictError] If channel is already configured with a different mode
    def subscribe(ctx, channel, mode: :broadcast)
      ctx.raise_if_run_aborted! if ctx.respond_to?(:raise_if_run_aborted!)
      mode_str = mode.to_s
      validate_mode!(mode_str)
      guard_direct_channel(ctx, channel) unless mode_str == ChannelMode::DIRECT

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
    # targeted_events (wait_event) also reads the instance's own direct
    # channel "{channel}:{instance_id}", where the CloudEvents targeted at it
    # are stored, and takes the oldest pending message of the two.
    def receive(ctx, channel, timeout: nil, mode: :broadcast, capability_token: nil, targeted_events: false,
                deadline: nil)
      ctx.raise_if_run_aborted!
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
        ctx.note_replayed_activity(activity_id)
        return build_message_from_cached(cached) if cached[:event_type] == EventType::CHANNEL_MESSAGE_RECEIVED
        raise ChannelPermissionError, cached[:error_message] if cached[:event_type] == EventType::ACTIVITY_FAILED

        # Timeout was recorded
        raise MessageTimeoutError.new(channel, timeout)
      end

      # Enforcement after the replay cache lookup: replays never re-check.
      # A refusal is itself the receive's recorded outcome.
      begin
        # A direct receive reads this instance's own channel by construction.
        enforce_direct_privacy(ctx, channel) unless mode_str == ChannelMode::DIRECT
        enforce_channel_capability(ctx, 'channel_sub', channel, capability_token)
      rescue ChannelPermissionError => e
        record_receive_refusal(ctx, activity_id, e)
        raise
      end
      mode_str = subscribed_mode(ctx, actual_channel, mode_str)

      sources = TargetedReceive.sources(ctx, channel, actual_channel, mode_str, targeted_events)

      # Try to get pending message immediately (consumed atomically with
      # its history record)
      message = take_pending_message(ctx, sources) do |msg|
        record_message_received(ctx, activity_id, msg.channel, msg)
      end
      if message
        # Call hook
        ctx.hooks&.on_event_received&.call(ctx.instance_id, message.channel, message.data)

        return message
      end

      # No message available, suspend workflow
      timeout_at = Shikibu.receive_timeout_deadline(timeout, deadline)

      raise WaitForChannelSignal.new(
        channel: actual_channel,
        mode: mode_str == ChannelMode::DIRECT ? ChannelMode::COMPETING : mode_str,
        timeout_at: timeout_at,
        activity_id: activity_id,
        also_channels: TargetedReceive.also_channels(sources, actual_channel)
      )
    end

    # Publish a message to a channel
    # @param ctx [WorkflowContext] Workflow context
    # @param channel [String] Channel name
    # @param data [Object] Message data
    # @param metadata [Hash, nil] Optional metadata
    # @return [String] Message ID
    def publish(ctx, channel, data, metadata: nil, capability_token: nil)
      # Deterministic step: a replay returns the recorded message ID
      # instead of publishing again.
      Shikibu.deterministic_step(ctx, "publish:#{channel}") do
        full_metadata = (metadata || {}).merge(
          source_instance_id: ctx.instance_id,
          source_workflow: ctx.workflow_name,
          published_at: Time.now.iso8601
        )

        enforce_channel_capability(ctx, 'channel_pub', channel, capability_token)

        message_id = ctx.storage.publish_message(
          channel: channel,
          data: data,
          metadata: full_metadata
        )

        # Waiting subscribers are woken only after the publish commits
        ctx.storage.after_commit do
          delivered = wake_waiting_subscribers(ctx.storage, channel, message_id, worker_id: ctx.worker_id)
          ctx.app&.wake_resumption if delivered
        end

        # Call hook
        ctx.hooks&.on_event_sent&.call(channel, ctx.workflow_name, data)

        message_id
      end
    end

    # Send a message directly to a specific workflow instance
    # @param ctx [WorkflowContext] Workflow context
    # @param target_instance_id [String] Target workflow instance ID
    # @param channel [String] Channel name
    # @param data [Object] Message data
    # @param metadata [Hash, nil] Optional metadata
    # @return [String] Message ID
    def send_to(ctx, target_instance_id, channel, data, metadata: nil, capability_token: nil)
      Shikibu.deterministic_step(ctx, "send_to:#{channel}") do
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

        ctx.storage.after_commit do
          delivered = wake_waiting_subscribers(ctx.storage, direct_channel, message_id,
                                               worker_id: ctx.worker_id, target_instance_id: target_instance_id)
          ctx.app&.wake_resumption if delivered
        end

        message_id
      end
    end

    # Receive without blocking (returns nil if no message)
    # @param ctx [WorkflowContext] Workflow context
    # @param channel [String] Channel name
    # @param mode [Symbol, String] Subscription mode
    # @return [Message, nil] Message or nil
    def try_receive(ctx, channel, mode: :broadcast, capability_token: nil)
      mode_str = mode.to_s
      actual_channel = if mode_str == ChannelMode::DIRECT
                         "#{channel}:#{ctx.instance_id}"
                       else
                         channel
                       end

      # Deterministic step: the outcome (message or nil) is recorded and
      # replayed; sealing is enforced like receive, before any read.
      message = Shikibu.deterministic_step(ctx, "try_receive:#{channel}") do
        enforce_direct_privacy(ctx, channel) unless mode_str == ChannelMode::DIRECT
        enforce_channel_capability(ctx, 'channel_sub', channel, capability_token)
        take_pending_message(ctx, [[actual_channel, subscribed_mode(ctx, actual_channel, mode_str)]])&.to_record
      end
      message && Message.from_record(message)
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

      # Truthy when an instance was delivered to: the caller wakes the
      # resumption loop, which otherwise takes it at its next poll.
      def wake_waiting_subscribers(storage, channel, message_id, worker_id:, target_instance_id: nil)
        if target_instance_id
          return storage.deliver_channel_message(instance_id: target_instance_id, channel: channel,
                                                 message_id: message_id, worker_id: worker_id)
        end

        delivered_any = false
        storage.find_waiting_subscriptions(channel: channel).each do |sub|
          delivered = storage.deliver_channel_message(
            instance_id: sub[:instance_id],
            channel: channel,
            message_id: message_id,
            worker_id: worker_id
          )
          delivered_any ||= delivered
          break if delivered && sub[:mode] == ChannelMode::COMPETING
        end
        delivered_any
      rescue StandardError => e
        # Best-effort wake-up after commit: the worker's delivery poll and
        # the requeue sweep still pick the message up.
        warn "[Shikibu::Channels] Wake-up on #{channel} failed: #{e.class}: #{e.message}"
      end

      # channel followed by each of its prefixes that ends before a ':' —
      # the channels whose seal applies to it.
      def channel_seal_scopes(channel)
        [channel] + (channel.length - 1).downto(1).select { |i| channel[i] == ':' }.map { |i| channel[0...i] }
      end

      # subscribe is no step of its own; a channel that can be someone's
      # direct channel gets a recorded privacy check, so a refusal replays.
      # The check is part of registering a wait, so it still runs once
      # shutdown has begun.
      def guard_direct_channel(ctx, channel)
        return unless channel.include?(':')

        Shikibu.wait_registration_step(ctx, "subscribe:#{channel}") do
          enforce_direct_privacy(ctx, channel)
          nil
        end
      end

      def validate_mode!(mode)
        return if ChannelMode::ALL.include?(mode)

        raise InvalidArgumentError, "Invalid channel mode: #{mode}. Must be one of: #{ChannelMode::ALL.join(', ')}"
      end

      # Take the next pending message for this instance, from the first of
      # sources ([channel, mode] pairs) that has one, and consume it in one
      # transaction with the caller's history record (the block):
      # competing/direct deletes the message and its claim, broadcast
      # advances the cursor; a wait still registered on the subscription
      # (requeued instance) is satisfied and cleared.
      def take_pending_message(ctx, sources)
        ctx.storage.transaction do
          # Lock proof first: a run that lost its lease consumes nothing
          ctx.storage.assert_lock_held!(ctx.instance_id, ctx.lock_id) if ctx.lock_id
          message, claimed, row_id = sources.lazy.map { |source| try_receive_immediate(ctx, *source) }.find(&:first)
          next nil unless message

          yield message if block_given?
          ctx.storage.delete_channel_message(message.id) if claimed
          ctx.storage.mark_channel_message_consumed(instance_id: ctx.instance_id, channel: message.channel,
                                                    cursor_message_id: claimed ? nil : row_id)
          message
        end
      end

      # An existing subscription decides the delivery mode (subscribe
      # 'jobs', mode: :competing, then receive 'jobs'); the mode argument
      # selects the direct channel and shapes an implicit subscription.
      def subscribed_mode(ctx, channel, mode)
        return mode if mode == ChannelMode::DIRECT

        ctx.storage.get_subscription(instance_id: ctx.instance_id, channel: channel)&.dig(:mode) || mode
      end

      def try_receive_immediate(ctx, channel, mode)
        sub = ctx.storage.get_subscription(instance_id: ctx.instance_id, channel: channel)
        if sub.nil? && mode == ChannelMode::BROADCAST
          # Implicit subscription: like an explicit one, it only sees
          # messages published from now on.
          ctx.storage.subscribe_to_channel(instance_id: ctx.instance_id, channel: channel, mode: mode)
          return [nil, false, nil]
        end

        # Get cursor for broadcast mode (the durable cursor survives recur)
        cursor_id = ctx.storage.broadcast_delivery_cursor(instance_id: ctx.instance_id, channel: channel) ||
                    sub&.dig(:cursor_message_id)

        row = ctx.storage.get_next_message(
          channel: channel,
          mode: mode == ChannelMode::DIRECT ? ChannelMode::COMPETING : mode,
          instance_id: ctx.instance_id,
          cursor_id: cursor_id
        )

        return [nil, false, nil] unless row

        # Competing and direct (private channel) both claim the message
        claimed = false
        if [ChannelMode::COMPETING, ChannelMode::DIRECT].include?(mode)
          claimed = ctx.storage.claim_message(
            message_id: row[:message_id],
            instance_id: ctx.instance_id
          )
          return [nil, false, nil] unless claimed
        end

        [build_message(row), claimed, row[:id]]
      end

      # row is a message from storage.get_next_message, already decoded:
      # decoding its data again breaks string payloads ("hello" fails to
      # parse, "42" turns into 42) and binary ones.
      def build_message(row)
        Message.new(
          id: row[:message_id],
          channel: row[:channel],
          data: row[:data],
          metadata: row[:metadata],
          published_at: row[:published_at]
        )
      end

      # The message that a receive record holds. The record is Shikibu's, or
      # that of the runtime that delivered the message: Edda names the id
      # id, and Romancy names the channel channel_name and the time
      # created_at. Bytes are in base64 (data_type binary).
      def build_message_from_cached(cached)
        # The cached structure is { event_type: ..., data: { message_id:, channel:, data:, metadata: } }
        msg_data = cached[:data] || {}
        Message.new(
          id: msg_data[:message_id] || msg_data[:id] || SecureRandom.uuid,
          channel: msg_data[:channel] || msg_data[:channel_name] || 'unknown',
          data: MessageData.decode(msg_data),
          metadata: msg_data[:metadata] || {},
          published_at: msg_data[:published_at] || msg_data[:created_at]
        )
      end

      def record_receive_refusal(ctx, activity_id, error)
        code = WorkflowContext::KERNEL_STEP_ERROR_CODES[error.class]
        event_data = { error_type: error.class.name, error_message: error.message, code: code }
        begin
          ctx.storage.append_history(
            lock_id: ctx.lock_id,
            instance_id: ctx.instance_id,
            activity_id: activity_id,
            event_type: EventType::ACTIVITY_FAILED,
            event_data: event_data
          )
        rescue LockLostError => e
          ctx.poison_run!(e)
          raise e
        rescue StandardError => e
          ctx.abort_run!(e)
        end
        ctx.cache_result(activity_id, {
                           event_type: EventType::ACTIVITY_FAILED,
                           error_type: error.class.name,
                           error_message: error.message,
                           code: code
                         })
      end

      def record_message_received(ctx, activity_id, channel, message)
        record = { channel: channel, message_id: message.id, metadata: message.metadata }
                 .merge(MessageData.encode(message.data))
        ctx.storage.append_history(
          lock_id: ctx.lock_id,
          instance_id: ctx.instance_id,
          activity_id: activity_id,
          event_type: EventType::CHANNEL_MESSAGE_RECEIVED,
          event_data: record
        )

        ctx.cache_result(activity_id, {
                           event_type: EventType::CHANNEL_MESSAGE_RECEIVED,
                           data: record
                         })
      end
    end
  end
end
