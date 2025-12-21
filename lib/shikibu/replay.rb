# frozen_string_literal: true

module Shikibu
  # Orchestrates workflow execution with deterministic replay
  class ReplayEngine
    attr_reader :storage, :worker_id, :hooks

    def initialize(storage:, worker_id:, hooks: nil)
      @storage = storage
      @worker_id = worker_id
      @hooks = hooks
    end

    # Start a new workflow instance
    # @param workflow_class [Class] Workflow class
    # @param instance_id [String] Instance ID
    # @param input [Hash] Input parameters
    # @return [Object, nil] Workflow result or nil if suspended
    def start_workflow(workflow_class, instance_id:, **input)
      # Save workflow definition
      storage.save_workflow_definition(
        workflow_name: workflow_class.workflow_name,
        source_hash: workflow_class.source_hash,
        source_code: workflow_class.source_code
      )

      # Create instance record
      storage.create_instance(
        instance_id: instance_id,
        workflow_name: workflow_class.workflow_name,
        source_hash: workflow_class.source_hash,
        owner_service: 'default',
        input_data: input,
        status: Status::RUNNING
      )

      # Execute the workflow
      execute_workflow(instance_id, workflow_class, input, replaying: false)
    end

    # Resume a workflow from its current state
    # @param instance_id [String] Instance ID
    # @return [Object, nil] Workflow result or nil if suspended
    def resume_workflow(instance_id)
      instance = storage.get_instance(instance_id)
      raise WorkflowNotFoundError, instance_id unless instance

      workflow_class = Shikibu.get_workflow(instance[:workflow_name])
      raise WorkflowNotRegisteredError, instance[:workflow_name] unless workflow_class

      # Load history and build cache
      history = storage.get_history(instance_id)
      history_cache = build_history_cache(history)

      execute_workflow(
        instance_id,
        workflow_class,
        instance[:input_data],
        replaying: true,
        history_cache: history_cache
      )
    end

    private

    def execute_workflow(instance_id, workflow_class, input, replaying:, history_cache: {})
      # Acquire lock
      lock_timeout = workflow_class.lock_timeout
      unless storage.try_acquire_lock(instance_id, worker_id, timeout: lock_timeout)
        raise LockNotAcquiredError, instance_id
      end

      begin
        # Create context
        ctx = WorkflowContext.new(
          instance_id: instance_id,
          workflow_name: workflow_class.workflow_name,
          worker_id: worker_id,
          storage: storage,
          hooks: hooks,
          history_cache: history_cache,
          replaying: replaying
        )

        # Call hooks
        hooks&.on_workflow_start&.call(instance_id, workflow_class.workflow_name, input)

        # Create and execute workflow
        workflow = workflow_class.allocate
        workflow.instance_variable_set(:@pending_compensations, [])
        workflow.context = ctx

        # Symbolize input keys
        symbolized_input = symbolize_keys(input)
        result = workflow.execute(**symbolized_input)

        # Mark completed
        storage.update_instance_status(instance_id, Status::COMPLETED, output_data: result)
        storage.clear_compensations(instance_id)

        # Cleanup direct subscriptions
        cleanup_subscriptions(ctx)

        # Call hooks
        hooks&.on_workflow_complete&.call(instance_id, workflow_class.workflow_name, result)

        result
      rescue WaitForTimerSignal => e
        handle_timer_suspend(instance_id, e)
        nil
      rescue WaitForChannelSignal => e
        handle_channel_suspend(instance_id, e)
        nil
      rescue RecurSignal => e
        handle_recur(instance_id, workflow_class, e)
        nil
      rescue WorkflowCancelledError => e
        storage.update_instance_status(instance_id, Status::CANCELLED)
        hooks&.on_workflow_cancelled&.call(instance_id, workflow_class.workflow_name)
        raise
      rescue StandardError => e
        handle_failure(instance_id, workflow_class, e)
        raise
      ensure
        storage.release_lock(instance_id, worker_id)
      end
    end

    def handle_timer_suspend(instance_id, signal)
      # Update status
      storage.update_instance_status(
        instance_id,
        Status::WAITING_FOR_TIMER,
        current_activity_id: signal.activity_id
      )

      # Register timer
      storage.register_timer(
        instance_id: instance_id,
        timer_id: signal.timer_id,
        expires_at: signal.expires_at,
        activity_id: signal.activity_id
      )
    end

    def handle_channel_suspend(instance_id, signal)
      # Update status
      storage.update_instance_status(
        instance_id,
        Status::WAITING_FOR_MESSAGE,
        current_activity_id: signal.activity_id
      )

      # Update subscription with activity_id and timeout
      storage.subscribe_to_channel(
        instance_id: instance_id,
        channel: signal.channel,
        mode: signal.mode,
        activity_id: signal.activity_id,
        timeout_at: signal.timeout_at
      )
    end

    def handle_recur(instance_id, workflow_class, signal)
      # Archive history
      storage.archive_history(instance_id)

      # Update instance with new input and reset status
      storage.update_instance_status(instance_id, Status::RECURRED)

      # Create new instance with continued_from link
      new_instance_id = SecureRandom.uuid
      storage.create_instance(
        instance_id: new_instance_id,
        workflow_name: workflow_class.workflow_name,
        source_hash: workflow_class.source_hash,
        owner_service: 'default',
        input_data: signal.new_input,
        status: Status::RUNNING
      )

      # The new instance will be picked up by the worker
    end

    def handle_failure(instance_id, workflow_class, error)
      # Record failure in history
      storage.append_history(
        instance_id: instance_id,
        activity_id: 'workflow_failed',
        event_type: EventType::WORKFLOW_FAILED,
        event_data: {
          error_type: error.class.name,
          error_message: error.message
        }
      )

      # Update status to compensating
      storage.update_instance_status(instance_id, Status::COMPENSATING)

      # Execute compensations
      execute_compensations(instance_id)

      # Update final status
      storage.update_instance_status(instance_id, Status::FAILED)

      # Call hooks
      hooks&.on_workflow_failed&.call(instance_id, workflow_class.workflow_name, error)
    end

    def execute_compensations(instance_id)
      compensations = storage.get_compensations(instance_id)

      compensations.each do |comp|
        begin
          # Look up compensation handler
          # In real implementation, this would call the registered compensation
          # For now, we just record that it was executed

          storage.append_history(
            instance_id: instance_id,
            activity_id: "compensation:#{comp[:activity_id]}",
            event_type: EventType::COMPENSATION_EXECUTED,
            event_data: { activity_name: comp[:activity_name], args: comp[:args] }
          )
        rescue StandardError => e
          storage.append_history(
            instance_id: instance_id,
            activity_id: "compensation:#{comp[:activity_id]}",
            event_type: EventType::COMPENSATION_FAILED,
            event_data: {
              activity_name: comp[:activity_name],
              error_type: e.class.name,
              error_message: e.message
            }
          )
        end
      end

      storage.clear_compensations(instance_id)
    end

    def cleanup_subscriptions(ctx)
      ctx.direct_subscriptions.each do |channel|
        storage.unsubscribe_from_channel(
          instance_id: ctx.instance_id,
          channel: channel
        )
      end
    end

    def build_history_cache(history)
      cache = {}
      history.each do |event|
        cache[event[:activity_id]] = {
          event_type: event[:event_type],
          result: event[:data]&.dig(:result),
          error_type: event[:data]&.dig(:error_type),
          error_message: event[:data]&.dig(:error_message)
        }
      end
      cache
    end

    def symbolize_keys(hash)
      return hash unless hash.is_a?(Hash)

      hash.transform_keys do |key|
        key.is_a?(String) ? key.to_sym : key
      end
    end
  end
end
