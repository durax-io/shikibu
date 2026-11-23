# frozen_string_literal: true

module Shikibu
  # Context object passed to workflow execution
  # Provides access to workflow state, history, and operations
  class WorkflowContext
    attr_reader :instance_id, :workflow_name, :worker_id, :lock_id, :storage, :hooks, :last_activity_id
    attr_accessor :current_activity_id

    def initialize(
      instance_id:,
      workflow_name:,
      worker_id:,
      storage:, lock_id: nil,
      hooks: nil,
      history_cache: {},
      replaying: false
    )
      @instance_id = instance_id
      @workflow_name = workflow_name
      @worker_id = worker_id
      # Epoch-bearing lock identity; fenced storage writes use this when set.
      # nil means unfenced (e.g. standalone/test contexts holding no lock).
      @lock_id = lock_id
      @storage = storage
      @hooks = hooks
      @history_cache = history_cache
      @replaying = replaying
      @activity_counters = Hash.new(0)
      @compensations = []
      @direct_subscriptions = Set.new
      @last_activity_id = nil
    end

    # Record the last completed activity ID (for on_failure to reference)
    def record_last_activity_id(activity_id)
      @last_activity_id = activity_id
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
    def cached_result?(activity_id)
      @history_cache.key?(activity_id)
    end

    # Cache an activity result
    # @param activity_id [String] Activity ID
    # @param result [Object] Result to cache
    def cache_result(activity_id, result)
      @history_cache[activity_id] = result
    end

    # Register a compensation action (Romancy/Edda compatible)
    # @param activity_id [String] Activity ID that this compensation is for
    # @param compensation_name [String] Compensation function name (from registry)
    # @param args [Hash] Arguments for compensation
    def register_compensation(activity_id:, compensation_name:, args:)
      @compensations << {
        activity_id: activity_id,
        compensation_name: compensation_name,
        args: args
      }

      # Also persist to storage
      @storage.push_compensation(
        instance_id: @instance_id,
        activity_id: activity_id,
        activity_name: compensation_name,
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
    def transaction(&)
      @storage.transaction(&)
    end

    # Check if currently in a transaction
    def in_transaction?
      @storage.in_transaction?
    end

    # Subscribe to a channel
    # @param channel [String] Channel name
    # @param mode [Symbol, String] Subscription mode (:broadcast, :competing, :direct)
    # @return [Channels::Subscription]
    def subscribe(channel, mode: :broadcast)
      mode_str = mode.to_s
      @direct_subscriptions.add(channel) if mode_str == ChannelMode::DIRECT

      Channels.subscribe(self, channel, mode: mode)
    end

    # Unsubscribe from a channel
    # @param channel [String] Channel name
    def unsubscribe(channel)
      @direct_subscriptions.delete(channel)
      Channels.unsubscribe(self, channel)
    end

    # Get list of direct subscriptions
    def direct_subscriptions
      @direct_subscriptions.to_a
    end

    # List all active subscriptions
    # @return [Array<Channels::Subscription>]
    def subscriptions
      Channels.subscriptions(self)
    end

    # Restart workflow with new input (tail recursion pattern)
    # @param new_input [Hash] New input for the workflow
    def recur(**new_input)
      raise RecurSignal, new_input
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
      return get_cached_result(timer_id) if replaying? && cached_result?(timer_id)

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
    # @param mode [Symbol, String] Subscription mode
    # @return [Channels::Message]
    def receive(channel, timeout: nil, mode: :broadcast)
      Channels.receive(self, channel, timeout: timeout, mode: mode)
    end

    # Try to receive without blocking (returns nil if no message)
    # @param channel [String] Channel name
    # @param mode [Symbol, String] Subscription mode
    # @return [Channels::Message, nil]
    def try_receive(channel, mode: :broadcast)
      Channels.try_receive(self, channel, mode: mode)
    end

    # Publish a message to a channel
    # @param channel [String] Channel name
    # @param data [Object] Message data
    # @param metadata [Hash, nil] Optional metadata
    # @return [String] Message ID
    def publish(channel, data, metadata: nil)
      Channels.publish(self, channel, data, metadata: metadata)
    end

    # Send a message directly to another workflow instance
    # @param target_instance_id [String] Target workflow instance ID
    # @param channel [String] Channel name
    # @param data [Object] Message data
    # @param metadata [Hash, nil] Optional metadata
    # @return [String] Message ID
    def send_to(target_instance_id, channel, data, metadata: nil)
      Channels.send_to(self, target_instance_id, channel, data, metadata: metadata)
    end
  end
end
