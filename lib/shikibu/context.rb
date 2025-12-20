# frozen_string_literal: true

module Shikibu
  # Context object passed to workflow execution
  # Provides access to workflow state, history, and operations
  class WorkflowContext
    attr_reader :instance_id, :workflow_name, :worker_id, :storage, :hooks
    attr_accessor :current_activity_id

    def initialize(
      instance_id:,
      workflow_name:,
      worker_id:,
      storage:,
      hooks: nil,
      history_cache: {},
      replaying: false
    )
      @instance_id = instance_id
      @workflow_name = workflow_name
      @worker_id = worker_id
      @storage = storage
      @hooks = hooks
      @history_cache = history_cache
      @replaying = replaying
      @activity_counters = Hash.new(0)
      @compensations = []
      @direct_subscriptions = Set.new
    end

    # Check if currently replaying from history
    def replaying?
      @replaying
    end

    # Generate a unique activity ID for deterministic replay
    # @param name [String] Activity name
    # @return [String] Activity ID in format "name:counter"
    def generate_activity_id(name)
      @activity_counters[name] += 1
      "#{name}:#{@activity_counters[name]}"
    end

    # Get cached result for an activity (during replay)
    # @param activity_id [String] Activity ID
    # @return [Object, nil] Cached result or nil
    def get_cached_result(activity_id)
      return nil unless @history_cache.key?(activity_id)

      @history_cache[activity_id]
    end

    # Check if activity has cached result
    # @param activity_id [String] Activity ID
    # @return [Boolean]
    def has_cached_result?(activity_id)
      @history_cache.key?(activity_id)
    end

    # Cache an activity result
    # @param activity_id [String] Activity ID
    # @param result [Object] Result to cache
    def cache_result(activity_id, result)
      @history_cache[activity_id] = result
    end

    # Register a compensation action
    # @param activity_name [String] Compensation function name
    # @param args [Hash] Arguments for compensation
    def register_compensation(activity_name, args = {})
      @compensations << { activity_name: activity_name, args: args }

      # Also persist to storage
      @storage.push_compensation(
        instance_id: @instance_id,
        activity_id: @current_activity_id || 'unknown',
        activity_name: activity_name,
        args: args
      )
    end

    # Get registered compensations (LIFO order)
    def compensations
      @compensations.reverse
    end

    # Access database session (within the same transaction)
    def session
      @storage.db
    end

    # Execute a block within a transaction
    def transaction(&block)
      @storage.transaction(&block)
    end

    # Check if currently in a transaction
    def in_transaction?
      @storage.in_transaction?
    end

    # Subscribe to a channel
    # @param channel [String] Channel name
    # @param mode [String] Subscription mode (broadcast, competing, direct)
    def subscribe(channel, mode: ChannelMode::BROADCAST)
      if mode == ChannelMode::DIRECT
        @direct_subscriptions.add(channel)
      end

      @storage.subscribe_to_channel(
        instance_id: @instance_id,
        channel: channel,
        mode: mode
      )
    end

    # Unsubscribe from a channel
    # @param channel [String] Channel name
    def unsubscribe(channel)
      @direct_subscriptions.delete(channel)
      @storage.unsubscribe_from_channel(
        instance_id: @instance_id,
        channel: channel
      )
    end

    # Get list of direct subscriptions
    def direct_subscriptions
      @direct_subscriptions.to_a
    end

    # Restart workflow with new input (tail recursion pattern)
    # @param new_input [Hash] New input for the workflow
    def recur(**new_input)
      raise RecurSignal.new(new_input)
    end

    # Wait for a timer to expire
    # @param seconds [Numeric] Seconds to wait
    # @param timer_id [String, nil] Optional timer ID
    def sleep(seconds, timer_id: nil)
      sleep_until(Time.now + seconds, timer_id: timer_id)
    end

    # Wait until a specific time
    # @param until_time [Time] Time to wait until
    # @param timer_id [String, nil] Optional timer ID
    def sleep_until(until_time, timer_id: nil)
      timer_id ||= generate_activity_id('timer')

      # Check if already expired in history
      if replaying? && has_cached_result?(timer_id)
        return get_cached_result(timer_id)
      end

      # Register timer and suspend
      raise WaitForTimerSignal.new(
        timer_id: timer_id,
        expires_at: until_time,
        activity_id: timer_id
      )
    end

    # Wait for a message on a channel
    # @param channel [String] Channel name
    # @param timeout [Numeric, nil] Timeout in seconds
    # @param mode [String] Subscription mode
    def receive(channel, timeout: nil, mode: ChannelMode::BROADCAST)
      activity_id = generate_activity_id("receive:#{channel}")

      # Check if already received in history
      if replaying? && has_cached_result?(activity_id)
        return get_cached_result(activity_id)
      end

      timeout_at = timeout ? Time.now + timeout : nil

      raise WaitForChannelSignal.new(
        channel: channel,
        mode: mode,
        timeout_at: timeout_at,
        activity_id: activity_id
      )
    end

    # Publish a message to a channel
    # @param channel [String] Channel name
    # @param data [Object] Message data
    # @param metadata [Hash, nil] Optional metadata
    def publish(channel, data, metadata: nil)
      @storage.publish_message(
        channel: channel,
        data: data,
        metadata: metadata
      )
    end

    # Send a message directly to another workflow instance
    # @param target_instance_id [String] Target workflow instance ID
    # @param channel [String] Channel name
    # @param data [Object] Message data
    def send_to(target_instance_id, channel, data)
      # Use direct channel format: "channel:instance_id"
      direct_channel = "#{channel}:#{target_instance_id}"
      @storage.publish_message(
        channel: direct_channel,
        data: data,
        metadata: { source_instance_id: @instance_id }
      )
    end
  end
end
