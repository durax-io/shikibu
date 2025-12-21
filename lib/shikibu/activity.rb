# frozen_string_literal: true

module Shikibu
  # Standalone activity definition
  # Use this for reusable activities that can be shared across workflows
  #
  # @example
  #   ProcessPayment = Shikibu::Activity.new(:process_payment) do |ctx, order_id:, amount:|
  #     PaymentService.charge(order_id, amount)
  #   end
  #
  #   # In a workflow:
  #   result = ProcessPayment.call(ctx, order_id: '123', amount: 99.99)
  #
  class Activity
    attr_reader :name, :retry_policy

    # Create a new activity
    # @param name [Symbol, String] Activity name
    # @param retry_policy [RetryPolicy] Retry policy
    # @param block [Proc] Activity logic (receives context and kwargs)
    def initialize(name, retry_policy: nil, &block)
      @name = name.to_s
      @retry_policy = retry_policy || RetryPolicy.default
      @block = block
    end

    # Execute the activity within a workflow context
    # @param ctx [WorkflowContext] Workflow context
    # @param kwargs [Hash] Activity arguments
    # @return [Object] Activity result
    def call(ctx, **kwargs)
      activity_id = ctx.generate_activity_id(@name)
      ctx.current_activity_id = activity_id

      # Check for cached result during replay
      if ctx.replaying? && ctx.has_cached_result?(activity_id)
        cached = ctx.get_cached_result(activity_id)
        return cached[:result] if cached[:event_type] == EventType::ACTIVITY_COMPLETED

        # Re-raise cached error
        raise reconstruct_error(cached)
      end

      # Execute with retry
      execute_with_retry(ctx, activity_id, kwargs)
    ensure
      ctx.current_activity_id = nil
    end

    private

    def execute_with_retry(ctx, activity_id, kwargs)
      attempt = 0
      started_at = Time.now
      last_error = nil

      loop do
        attempt += 1

        begin
          # Call hooks
          ctx.hooks&.on_activity_start&.call(ctx.instance_id, activity_id, @name, attempt)

          result = @block.call(ctx, **kwargs)

          # Record successful result
          ctx.storage.append_history(
            instance_id: ctx.instance_id,
            activity_id: activity_id,
            event_type: EventType::ACTIVITY_COMPLETED,
            event_data: { result: result }
          )

          # Cache for replay
          ctx.cache_result(activity_id, {
                             event_type: EventType::ACTIVITY_COMPLETED,
                             result: result
                           })

          # Call hooks
          ctx.hooks&.on_activity_complete&.call(ctx.instance_id, activity_id, @name, result, false)

          return result
        rescue StandardError => e
          last_error = e

          # Check if retryable
          unless @retry_policy.retryable?(e) && @retry_policy.should_retry?(attempt, started_at)
            # Record failure
            ctx.storage.append_history(
              instance_id: ctx.instance_id,
              activity_id: activity_id,
              event_type: EventType::ACTIVITY_FAILED,
              event_data: {
                error_type: e.class.name,
                error_message: e.message,
                attempts: attempt
              }
            )

            # Cache for replay
            ctx.cache_result(activity_id, {
                               event_type: EventType::ACTIVITY_FAILED,
                               error_type: e.class.name,
                               error_message: e.message
                             })

            # Call hooks
            ctx.hooks&.on_activity_failed&.call(ctx.instance_id, activity_id, @name, e, attempt)

            raise
          end

          # Call retry hook
          delay = @retry_policy.delay_for(attempt)
          ctx.hooks&.on_activity_retry&.call(ctx.instance_id, activity_id, @name, e, attempt, delay)

          # Wait before retry
          Kernel.sleep(delay)
        end
      end
    end

    def reconstruct_error(cached)
      error_class = begin
        Object.const_get(cached[:error_type])
      rescue StandardError
        StandardError
      end

      error_class.new(cached[:error_message])
    end
  end
end
