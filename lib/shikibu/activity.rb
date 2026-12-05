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
      ctx.raise_if_run_aborted!
      # SEMANTICS §2: inside an activity body or compensation the call is
      # part of the enclosing attempt: no id, history, hooks or retry policy.
      return @block.call(ctx, **kwargs) if ctx.current_activity_id

      activity_id = ctx.generate_activity_id(@name)

      # Check for cached result during replay
      if ctx.replaying? && ctx.cached_result?(activity_id)
        cached = ctx.get_cached_result(activity_id)
        ctx.note_replayed_activity(activity_id)
        return cached[:result] if cached[:event_type] == EventType::ACTIVITY_COMPLETED

        # Re-raise cached error
        raise reconstruct_error(cached)
      end

      # A stopping worker finishes the activity already in progress, but an
      # activity call history cannot answer does not start.
      ctx.raise_if_stopping_new_work!

      # Execute with retry
      execute_with_retry(ctx, activity_id, kwargs)
    end

    private

    # The attempt loop of Workflow#activity, for a standalone activity: only
    # an error from the body is the activity's outcome. One while beginning,
    # recording or committing the attempt is a storage error and ends the run
    # (a later run executes the activity again). If the attempt runs inside a
    # transaction it did not begin, a write conflict is left to that
    # transaction's owner. A nested activity no longer has attempts of its
    # own: a write conflict in its body is an error of the outer attempt,
    # which restarts.
    def execute_with_retry(ctx, activity_id, kwargs)
      attempt = 0
      started_at = Time.now

      loop do
        attempt += 1
        phase = :body # a hook error stays an activity failure

        begin
          ctx.hooks&.on_activity_start&.call(ctx.instance_id, activity_id, @name, attempt)

          phase = :begin
          result = run_and_record(ctx, activity_id, kwargs, attempt) { |reached| phase = reached }

          # Cache for replay
          ctx.cache_result(activity_id, {
                             event_type: EventType::ACTIVITY_COMPLETED,
                             result: result
                           })
          ctx.hooks&.on_activity_complete&.call(ctx.instance_id, activity_id, @name, result, false)

          return result
        rescue LockLostError => e
          # Lease lost: abort without retrying or further writes
          ctx.poison_run!(e)
          raise
        rescue WorkflowCancelledError
          # Cancellation ends the run; it is never an activity failure.
          raise
        rescue StandardError => e
          raise if ctx.storage.nested_write_conflict?(e)

          ctx.abort_run!(e) unless phase == :body

          unless @retry_policy.retryable?(e) && @retry_policy.should_retry?(attempt, started_at)
            record_failure(ctx, activity_id, e, attempt)
            raise
          end

          delay = @retry_policy.delay_for(attempt)
          ctx.hooks&.on_activity_retry&.call(ctx.instance_id, activity_id, @name, e, attempt, delay)
          Kernel.sleep(delay)
        end
      end
    end

    # Record the failure the activity gave up with. Failing to record it is
    # a storage error, not an outcome: the run ends (lock loss included).
    def record_failure(ctx, activity_id, error, attempt)
      begin
        ctx.storage.append_history(
          lock_id: ctx.lock_id,
          instance_id: ctx.instance_id,
          activity_id: activity_id,
          event_type: EventType::ACTIVITY_FAILED,
          event_data: { error_type: error.class.name, error_message: error.message, attempts: attempt }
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
      ctx.hooks&.on_activity_failed&.call(ctx.instance_id, activity_id, @name, error, attempt)
    end

    # Execute and record the result atomically, fenced by the lock epoch
    # (as Workflow#activity does); yields each phase it reaches.
    def run_and_record(ctx, activity_id, kwargs, attempt)
      ctx.storage.attempt_transaction do
        yield :body
        res = run_body(ctx, activity_id, kwargs, attempt)
        yield :record
        ctx.storage.append_history(
          lock_id: ctx.lock_id,
          instance_id: ctx.instance_id,
          activity_id: activity_id,
          event_type: EventType::ACTIVITY_COMPLETED,
          event_data: { result: res }
        )
        res
      end
    end

    # Run the activity body with current_activity_id and its activity info
    # marking it.
    def run_body(ctx, activity_id, kwargs, attempt)
      ctx.with_activity_execution(activity_id: activity_id, attempt: attempt) do
        @block.call(ctx, **kwargs)
      end
    end

    # Rebuild a recorded failure as its error class (as Workflow does); a name
    # that is not a StandardError class, or one that cannot take just a
    # message, replays as a StandardError with the recorded message.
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
