# frozen_string_literal: true

require 'digest'

module Shikibu
  # Base class for workflow definitions
  # Subclass this to create durable workflows
  #
  # @example
  #   # Register compensation at startup
  #   Shikibu.register_compensation(:refund_payment) do |_ctx, order_id:|
  #     PaymentService.refund(order_id)
  #   end
  #
  #   class OrderWorkflow < Shikibu::Workflow
  #     workflow_name 'order_processing'
  #     event_handler true
  #
  #     def execute(order_id:, amount:)
  #       result = activity :process_payment do
  #         PaymentService.charge(order_id, amount)
  #       end
  #
  #       on_failure :refund_payment, order_id: order_id
  #
  #       { status: 'completed', payment: result }
  #     end
  #   end
  #
  class Workflow
    class << self
      # Set the workflow name
      # @param name [String, nil] The workflow name (defaults to class name)
      def workflow_name(name = nil)
        if name
          @workflow_name = name.to_s
        else
          @workflow_name || name.to_s.gsub(/([a-z])([A-Z])/, '\1_\2').downcase
        end
      end

      # Set whether this workflow handles events
      # @param value [Boolean]
      def event_handler(value = nil)
        if value.nil?
          @event_handler || false
        else
          @event_handler = value
        end
      end

      # Set the lock timeout for this workflow
      # @param seconds [Integer]
      def lock_timeout(seconds = nil)
        if seconds
          @lock_timeout = seconds
        else
          @lock_timeout || 300
        end
      end

      # Set the input type for this workflow
      # @param type_class [Class, nil] A Dry::Struct, Data, or duck-typed class
      # @example
      #   class OrderSaga < Shikibu::Workflow
      #     input OrderInput
      #     output OrderResult
      #   end
      def input(type_class = nil)
        if type_class
          unless TypedPayload.typed_class?(type_class)
            raise ArgumentError, "#{type_class} must be a Dry::Struct, Data, or respond to .new and #to_h"
          end

          @input_type = type_class
        else
          @input_type
        end
      end

      # Set the output type for this workflow (optional)
      # @param type_class [Class, nil] A Dry::Struct, Data, or duck-typed class
      def output(type_class = nil)
        if type_class
          unless TypedPayload.typed_class?(type_class)
            raise ArgumentError, "#{type_class} must be a Dry::Struct, Data, or respond to .new and #to_h"
          end

          @output_type = type_class
        else
          @output_type
        end
      end

      # Check if this workflow has typed input
      # @return [Boolean]
      def typed_input?
        !@input_type.nil?
      end

      # Check if this workflow has typed output
      # @return [Boolean]
      def typed_output?
        !@output_type.nil?
      end

      # Serialize input for storage
      # @param input_value [Object] Input to serialize
      # @return [Hash] Serialized hash
      def serialize_input(input_value)
        TypedPayload.to_h(input_value)
      end

      # Deserialize input from storage
      # @param data [Hash] Stored data
      # @return [Object] Typed input or hash
      def deserialize_input(data)
        return data unless typed_input?
        return data unless data.is_a?(Hash)

        TypedPayload.from_h(data, @input_type)
      end

      # Serialize output for storage
      # @param output_value [Object] Output to serialize
      # @return [Hash, Object] Serialized output
      def serialize_output(output_value)
        TypedPayload.to_h(output_value)
      end

      # Deserialize output from storage
      # @param data [Object] Stored data
      # @return [Object] Typed output or original data
      def deserialize_output(data)
        return data unless typed_output?
        return data unless data.is_a?(Hash)

        TypedPayload.from_h(data, @output_type)
      end

      # Get the source hash for this workflow
      def source_hash
        @source_hash ||= begin
          source = source_code
          Digest::SHA256.hexdigest(source)[0, 16]
        end
      end

      # Get the source code of this workflow
      def source_code
        # Try to get source from file
        file, = instance_method(:execute).source_location
        return '' unless file && File.exist?(file)

        File.read(file)
      rescue StandardError
        ''
      end

      # Register this workflow with Shikibu
      def register!
        Shikibu.register_workflow(self)
      end

      # Create and start a new workflow instance
      # @param app [App] The Shikibu app
      # @param input [Hash] Input parameters
      # @param instance_id [String, nil] Optional custom instance ID
      # @return [String] The instance ID
      def start(app, instance_id: nil, sandboxed: false, **input)
        app.start_workflow(self, instance_id: instance_id, sandboxed: sandboxed, **input)
      end

      # Run workflow using global Shikibu.app
      # @example
      #   OrderSaga.run(order_id: '123')
      def run(**input)
        Shikibu.run(self, **input)
      end
    end

    attr_reader :ctx, :input

    # Initialize with context (internal) or input (for Shikibu.run with instance)
    def initialize(context_or_input = nil, **input)
      if context_or_input.is_a?(WorkflowContext)
        @ctx = context_or_input
        @input = {}
      else
        # Called as OrderSaga.new(order_id: '123')
        @ctx = nil
        @input = context_or_input.is_a?(Hash) ? context_or_input : input
      end
      @pending_compensations = []
    end

    # Set context (called by ReplayEngine)
    def context=(context)
      @ctx = context
    end

    # Override this method to implement workflow logic
    # @param input [Hash] Input parameters (keyword arguments)
    # @return [Object] Workflow result
    def execute(**input)
      raise NotImplementedError, 'Subclasses must implement #execute'
    end

    # Execute an activity with automatic retry and history tracking
    # @param name [Symbol, String] Activity name
    # @param retry_policy [RetryPolicy] Retry policy
    # @param returns [Class, nil] Return type class for type restoration during replay
    # @param block [Proc] Activity logic
    # @return [Object] Activity result
    # @raise [ArgumentError] If returns is not a valid typed class
    def activity(name, retry_policy: nil, returns: nil, transactional: true, &)
      ctx.raise_if_run_aborted!
      if returns && !TypedPayload.typed_class?(returns)
        raise ArgumentError, "returns: must be a typed class (Dry::Struct, Data, or duck-typed), got #{returns.inspect}"
      end

      # SEMANTICS §2: inside an activity body or compensation the call is
      # part of the enclosing attempt: no id, history, hooks or retry policy.
      return yield if ctx.current_activity_id

      activity_id = ctx.generate_activity_id(name.to_s)

      # Check for cached result during replay
      if ctx.replaying? && ctx.cached_result?(activity_id)
        cached = ctx.get_cached_result(activity_id)
        ctx.note_replayed_activity(activity_id)
        handle_cached_result(activity_id, cached)
        ctx.record_last_activity_id(activity_id)

        if cached[:event_type] == EventType::ACTIVITY_COMPLETED
          result = cached[:result]

          # Restore type if specified
          if returns && TypedPayload.typed_class?(returns) && result.is_a?(Hash)
            result = TypedPayload.from_h(result, returns)
          end

          return result
        end

        # Re-raise cached error
        raise reconstruct_error(cached)
      end

      # A stopping worker finishes the activity already in progress, but an
      # activity call history cannot answer does not start.
      ctx.raise_if_stopping_new_work!

      # Execute the activity
      result = execute_activity(activity_id, name.to_s, retry_policy || RetryPolicy.default,
                                transactional: transactional, &)
      ctx.record_last_activity_id(activity_id)
      result
    end

    # Register a compensation action to run on failure (Romancy/Edda compatible)
    #
    # @example
    #   # First register the compensation function
    #   Shikibu.register_compensation(:refund_payment) do |ctx, payment_id:|
    #     PaymentService.refund(payment_id)
    #   end
    #
    #   # Then use it in workflow
    #   result = activity :charge_payment do
    #     PaymentService.charge(order_id, amount)
    #   end
    #   on_failure :refund_payment, payment_id: result[:id]
    #
    # @param name [Symbol, String] Compensation function name (registered via Shikibu.register_compensation)
    # @param args [Hash] Arguments to pass to the compensation function
    def on_failure(name, **args)
      # Use last_activity_id since current_activity_id is cleared after activity completes
      activity_id = ctx.last_activity_id
      compensation_name = name.to_s

      # Get the compensation function from registry
      compensation_fn = Shikibu.get_compensation(compensation_name)
      raise ArgumentError, "Compensation '#{compensation_name}' not registered" if compensation_fn.nil?

      compensation = {
        activity_id: activity_id,
        compensation_name: compensation_name,
        args: args,
        block: proc { compensation_fn.call(ctx, **args) }
      }
      @pending_compensations << compensation

      compensation_id = ctx.register_compensation(
        activity_id: activity_id,
        compensation_name: compensation_name,
        args: args
      )
      compensation[:id] = compensation_id
      compensation_id
    end

    # Convenience methods delegated to context

    def sleep(seconds, timer_id: nil)
      ctx.sleep(seconds, timer_id: timer_id)
    end

    def sleep_until(until_time, timer_id: nil)
      ctx.sleep_until(until_time, timer_id: timer_id)
    end

    def subscribe(channel, mode: ChannelMode::BROADCAST)
      ctx.subscribe(channel, mode: mode)
    end

    def unsubscribe(channel)
      ctx.unsubscribe(channel)
    end

    def receive(channel, timeout: nil, mode: ChannelMode::BROADCAST, capability_token: nil)
      ctx.receive(channel, timeout: timeout, mode: mode, capability_token: capability_token)
    end

    def try_receive(channel, mode: ChannelMode::BROADCAST, capability_token: nil)
      ctx.try_receive(channel, mode: mode, capability_token: capability_token)
    end

    def publish(channel, data, metadata: nil, capability_token: nil)
      ctx.publish(channel, data, metadata: metadata, capability_token: capability_token)
    end

    def send_to(target_instance_id, channel, data, metadata: nil, capability_token: nil)
      ctx.send_to(target_instance_id, channel, data, metadata: metadata, capability_token: capability_token)
    end

    def recur(**new_input)
      ctx.recur(**new_input)
    end

    # Also receives the events targeted at this instance (shikibuinstanceid),
    # which are stored on its own direct channel "{event_type}:{instance_id}"
    # so that no other instance sees them; the oldest pending event of the
    # two channels comes first, and a targeted event that arrived before the
    # wait is not lost.
    def wait_event(event_type, timeout: nil)
      Channels.receive(ctx, event_type, timeout: timeout, mode: ChannelMode::BROADCAST, targeted_events: true)
    end

    # Whether this instance takes the branch introduced with patch_id
    # (SEMANTICS §2b). See WorkflowContext#patched?.
    def patched?(patch_id)
      ctx.patched?(patch_id)
    end

    # Start a workflow as a child of this instance. Unless detached: true,
    # the child is cancelled when this parent ends before it does.
    # @return [Shikibu::ChildWorkflow]
    def start_child(workflow_class_or_name, input = nil, instance_id: nil, detached: false)
      ctx.raise_if_run_aborted!
      Children.start(ctx, workflow_class_or_name, input, instance_id: instance_id, detached: detached)
    end

    # Start a child and wait for its result.
    def execute_child(workflow_class_or_name, input = nil, instance_id: nil, detached: false)
      ctx.raise_if_run_aborted!
      Children.execute(ctx, workflow_class_or_name, input, instance_id: instance_id, detached: detached)
    end

    # Receive the next request sent to this instance under name.
    # @return [Requests::IncomingRequest]
    def receive_request(name, timeout: nil, type: nil)
      ctx.receive_request(name, timeout: timeout, type: type)
    end

    # Publish a durable value for readers outside the workflow.
    def set_value(key, value)
      ctx.set_value(key, value)
    end

    # Row count and stored bytes of the current iteration history.
    # @return [HistoryStats]
    def history_stats
      ctx.history_stats
    end

    def instance_id
      ctx.instance_id
    end

    # Execute registered compensations in reverse order (LIFO)
    # Called by ReplayEngine on workflow failure
    # Implements Romancy/Edda compatible idempotency checking
    def run_compensations
      # Get compensations from DB to have table IDs (for Romancy/Edda compatibility)
      db_compensations = ctx.storage.get_compensations(ctx.instance_id)

      # Get already executed compensation IDs from history (idempotency check)
      executed_ids = executed_compensation_ids

      # Build a lookup from activity_id to DB compensation record
      db_lookup = db_compensations.each_with_object({}) do |comp, hash|
        hash[comp[:activity_id]] = comp
      end

      # Execute compensations in reverse order (LIFO)
      @pending_compensations.reverse.each do |comp|
        db_comp = db_lookup[comp[:activity_id]]
        compensation_id = comp[:id] || db_comp&.dig(:id)

        # Skip if already executed (idempotency)
        next if compensation_id && executed_ids.include?(compensation_id)

        execute_single_compensation(comp, compensation_id)
      end
    end

    private

    def executed_compensation_ids
      history = ctx.storage.get_history(ctx.instance_id)
      history
        .select { |e| e[:event_type] == EventType::COMPENSATION_EXECUTED }
        .map { |e| e[:data]&.dig(:compensation_id) }
        .compact
        .to_set
    end

    def execute_single_compensation(comp, compensation_id)
      # Execute compensation and record result atomically in a transaction
      ctx.storage.transaction do
        # Mark as in-activity so FS ops are allowed inside compensations,
        # and expose the compensated call's info to the compensation body.
        compensation_activity_id = "compensation:#{compensation_id || comp[:activity_id]}"
        ctx.with_activity_execution(
          activity_id: comp[:activity_id],
          attempt: 1,
          compensation: true,
          compensation_id: compensation_id,
          current_activity_id: compensation_activity_id
        ) do
          comp[:block].call
        end

        # Record successful compensation (Romancy/Edda compatible format)
        ctx.storage.append_history(
          lock_id: ctx.lock_id,
          instance_id: ctx.instance_id,
          activity_id: "compensation:#{compensation_id || comp[:activity_id]}",
          event_type: EventType::COMPENSATION_EXECUTED,
          event_data: {
            compensation_id: compensation_id,
            activity_id: comp[:activity_id],
            activity_name: comp[:compensation_name]
          }
        )
      end
    rescue StandardError => e
      # Record failed compensation but continue with others (outside transaction)
      ctx.storage.append_history(
        lock_id: ctx.lock_id,
        instance_id: ctx.instance_id,
        activity_id: "compensation:#{compensation_id || comp[:activity_id]}",
        event_type: EventType::COMPENSATION_FAILED,
        event_data: {
          compensation_id: compensation_id,
          activity_id: comp[:activity_id],
          activity_name: comp[:compensation_name],
          error_type: e.class.name,
          error_message: e.message
        }
      )
    end

    # Record a completed activity in history, fenced by the lock epoch
    def record_activity_completed(ctx, activity_id, event_data:)
      ctx.storage.append_history(
        lock_id: ctx.lock_id,
        instance_id: ctx.instance_id,
        activity_id: activity_id,
        event_type: EventType::ACTIVITY_COMPLETED,
        event_data: event_data
      )
    end

    # rubocop:disable Metrics/MethodLength, Metrics/BlockLength
    def execute_activity(activity_id, name, retry_policy, transactional: true, &block)
      attempt = 0
      started_at = Time.now
      last_error = nil

      loop do
        attempt += 1
        # Only an error from the body is the activity's outcome. One while
        # beginning, recording or committing the attempt is a storage error:
        # the run ends instead and a later run executes the activity again.
        phase = :body # a hook error stays an activity failure

        begin
          # Call hooks
          ctx.hooks&.on_activity_start&.call(ctx.instance_id, activity_id, name, attempt)

          # Execute activity and record result atomically in a transaction.
          # current_activity_id marks the executing body (FS gate, direct
          # kernel calls).
          phase = :begin
          result = if transactional
                     ctx.storage.attempt_transaction do
                       phase = :body
                       res = with_activity_body(activity_id, attempt, &block)
                       phase = :record

                       # Record successful result (atomic with activity execution)
                       record_activity_completed(
                         ctx, activity_id,
                         event_data: { result: res }
                       )

                       res
                     end
                   else
                     # A non-transactional activity's effects are its own;
                     # only the outcome record is transactional. If that
                     # record cannot commit, a retry may execute the effects
                     # again, which is the meaning of non-transactional.
                     phase = :body
                     res = with_activity_body(activity_id, attempt, &block)
                     phase = :record
                     ctx.storage.attempt_transaction do
                       record_activity_completed(
                         ctx, activity_id,
                         event_data: { result: res }
                       )
                     end
                     res
                   end

          # Cache for replay (outside transaction)
          ctx.cache_result(activity_id, {
                             event_type: EventType::ACTIVITY_COMPLETED,
                             result: result
                           })

          # Call hooks (outside transaction)
          ctx.hooks&.on_activity_complete&.call(ctx.instance_id, activity_id, name, result, false)

          return result
        rescue LockLostError => e
          # Lease lost: abort the run without retrying or further writes
          ctx.poison_run!(e)
          raise
        rescue WorkflowCancelledError
          # Cancellation ends the run; it is never an activity failure.
          raise
        rescue StandardError => e
          # This matters only for an attempt running inside a transaction it
          # did not begin: that transaction's owner handles the conflict. A
          # nested activity has no attempt of its own; a conflict in its body
          # is an error of the outer attempt, which restarts.
          raise if ctx.storage.nested_write_conflict?(e)

          ctx.abort_run!(e) unless phase == :body
          last_error = e

          # Check if retryable
          unless retry_policy.retryable?(e) && retry_policy.should_retry?(attempt, started_at)
            record_activity_failure(activity_id, name, e, attempt)
            raise
          end

          # Call retry hook
          delay = retry_policy.delay_for(attempt)
          ctx.hooks&.on_activity_retry&.call(ctx.instance_id, activity_id, name, e, attempt, delay)

          # Wait before retry
          Kernel.sleep(delay)
        end
      end
    end

    # rubocop:enable Metrics/MethodLength, Metrics/BlockLength

    # Record the failure the activity gave up with. Failing to record it is
    # a storage error, not an outcome: the run ends (lock loss included).
    def record_activity_failure(activity_id, name, error, attempt)
      begin
        ctx.storage.append_history(
          lock_id: ctx.lock_id,
          instance_id: ctx.instance_id,
          activity_id: activity_id,
          event_type: EventType::ACTIVITY_FAILED,
          event_data: {
            error_type: error.class.name,
            error_message: error.message,
            attempts: attempt
          }
        )
      rescue LockLostError => e
        ctx.poison_run!(e)
        raise
      rescue StandardError => e
        ctx.abort_run!(e)
      end
      ctx.cache_result(activity_id, {
                         event_type: EventType::ACTIVITY_FAILED,
                         error_type: error.class.name,
                         error_message: error.message
                       })
      ctx.hooks&.on_activity_failed&.call(ctx.instance_id, activity_id, name, error, attempt)
    end

    def with_activity_body(activity_id, attempt, &)
      ctx.with_activity_execution(activity_id: activity_id, attempt: attempt, &)
    end

    def handle_cached_result(activity_id, cached)
      name = activity_id.split(':').first
      ctx.hooks&.on_activity_complete&.call(ctx.instance_id, activity_id, name, cached[:result], true)
    end

    # Rebuild a recorded activity failure as its error class; a name that is
    # not a StandardError class (or cannot take just a message) replays as a
    # StandardError with the recorded message.
    def reconstruct_error(cached)
      error_class = begin
        Object.const_get(cached[:error_type].to_s)
      rescue NameError
        nil
      end
      error_class = StandardError unless error_class.is_a?(Class) && error_class <= StandardError
      begin
        error_class.new(cached[:error_message])
      rescue ArgumentError
        StandardError.new(cached[:error_message])
      end
    end
  end
end
