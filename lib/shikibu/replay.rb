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
    # @param input [Hash, Object] Input parameters (Hash for untyped, typed object for typed workflows)
    # @return [Object, nil] Workflow result or nil if suspended
    def start_workflow(workflow_class, instance_id:, sandboxed: false, parent_instance_id: nil, **input)
      # Serialize input for storage (handles typed inputs)
      serialized_input = workflow_class.serialize_input(input)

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
        input_data: serialized_input,
        status: Status::RUNNING,
        sandboxed: sandboxed,
        parent_instance_id: parent_instance_id
      )

      # Execute the workflow
      execute_workflow(instance_id, workflow_class, serialized_input, replaying: false)
    end

    # Resume a workflow from its current state
    # @param instance_id [String] Instance ID
    # @return [Object, nil] Workflow result or nil if suspended
    def resume_workflow(instance_id)
      instance = storage.get_instance(instance_id)
      raise WorkflowNotFoundError, instance_id unless instance

      # Handle crash recovery for compensating workflows (Romancy/Edda compatible)
      return resume_compensating_workflow(instance_id) if instance[:status] == Status::COMPENSATING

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

    # Resume a workflow that was in compensating state when it crashed
    # This executes remaining compensations from DB using the global registry
    # @param instance_id [String] Instance ID
    # @return [nil]
    def resume_compensating_workflow(instance_id)
      # Acquire lock
      lock_id = new_lock_identity(worker_id)
      raise LockNotAcquiredError, instance_id unless storage.try_acquire_lock(instance_id, lock_id, timeout: 300)

      begin
        execute_compensations_from_db(instance_id, lock_id)

        # Clear compensations and update status
        storage.clear_compensations(instance_id)
        storage.update_instance_status(instance_id, Status::FAILED, lock_id: lock_id)

        nil
      ensure
        storage.release_lock(instance_id, lock_id)
      end
    end

    # Execute compensations from DB (for crash recovery)
    # Uses global registry to find compensation functions
    # @param instance_id [String] Instance ID
    def execute_compensations_from_db(instance_id, _lock_id = nil)
      compensations = storage.get_compensations(instance_id)

      # Get already executed compensation IDs from history (idempotency)
      history = storage.get_history(instance_id)
      executed_ids = history
                     .select { |e| e[:event_type] == EventType::COMPENSATION_EXECUTED }
                     .map { |e| e[:data]&.dig(:compensation_id) }
                     .compact
                     .to_set

      # Execute each compensation in order (already LIFO from DB)
      compensations.each do |comp|
        next if executed_ids.include?(comp[:id])

        execute_compensation_from_registry(instance_id, comp)
      end
    end

    # Execute a single compensation from registry
    # @param instance_id [String] Instance ID
    # @param comp [Hash] Compensation record from DB
    def execute_compensation_from_registry(instance_id, comp)
      compensation_fn = Shikibu.get_compensation(comp[:activity_name])

      if compensation_fn.nil?
        # Inline block or unregistered compensation - cannot recover, skip with warning
        record_compensation_skipped(instance_id, comp)
        return
      end

      # Execute the compensation
      args = comp[:args] || {}
      symbolized_args = args.transform_keys(&:to_sym)
      compensation_fn.call(nil, **symbolized_args)

      # Record success
      storage.append_history(
        lock_id: lock_id,
        instance_id: instance_id,
        activity_id: "compensation:#{comp[:id]}",
        event_type: EventType::COMPENSATION_EXECUTED,
        event_data: {
          compensation_id: comp[:id],
          activity_id: comp[:activity_id],
          activity_name: comp[:activity_name]
        }
      )
    rescue StandardError => e
      # Record failure but continue
      storage.append_history(
        lock_id: lock_id,
        instance_id: instance_id,
        activity_id: "compensation:#{comp[:id]}",
        event_type: EventType::COMPENSATION_FAILED,
        event_data: {
          compensation_id: comp[:id],
          activity_id: comp[:activity_id],
          activity_name: comp[:activity_name],
          error_type: e.class.name,
          error_message: e.message
        }
      )
    end

    # Record that a compensation was skipped (inline or unregistered)
    def record_compensation_skipped(instance_id, comp)
      storage.append_history(
        lock_id: lock_id,
        instance_id: instance_id,
        activity_id: "compensation:#{comp[:id]}",
        event_type: EventType::COMPENSATION_FAILED,
        event_data: {
          compensation_id: comp[:id],
          activity_id: comp[:activity_id],
          activity_name: comp[:activity_name],
          error_type: 'CompensationNotFound',
          error_message: "Compensation '#{comp[:activity_name]}' not found in registry " \
                         '(inline blocks cannot be recovered after crash)'
        }
      )
    end

    private

    def with_current_workflow_context(ctx)
      previous_workflow_context = Thread.current[:shikibu_workflow_context]
      Thread.current[:shikibu_workflow_context] = ctx
      yield
    ensure
      Thread.current[:shikibu_workflow_context] = previous_workflow_context
    end

    def execute_workflow(instance_id, workflow_class, input, replaying:, history_cache: {})
      lock_id = acquire_epoch_lock(instance_id, workflow_class.lock_timeout)
      # Heartbeat interrupts the run if the lease is lost (see below).
      heartbeat = start_lock_heartbeat(
        instance_id, lock_id, workflow_class.lock_timeout, Thread.current
      )

      begin
        ctx = build_context(instance_id, workflow_class, lock_id, history_cache, replaying)

        # Call hooks
        hooks&.on_workflow_start&.call(instance_id, workflow_class.workflow_name, input)

        # Create and execute workflow
        workflow = workflow_class.allocate
        workflow.instance_variable_set(:@pending_compensations, [])
        workflow.context = ctx

        # Handle typed vs untyped input. The thread-local context identifies
        # nested workflow starts as children of this workflow.
        result = with_current_workflow_context(ctx) do
          if workflow_class.typed_input?
            # Typed workflow: deserialize and pass single object
            typed_input = workflow_class.deserialize_input(input)
            workflow.execute(typed_input)
          else
            # Legacy: symbolize and spread as keyword args
            symbolized_input = symbolize_keys(input)
            workflow.execute(**symbolized_input)
          end
        end

        # Serialize output
        serialized_output = workflow_class.serialize_output(result)

        # Mark completed
        storage.update_instance_status(instance_id, Status::COMPLETED, output_data: serialized_output,
                                                                       lock_id: lock_id)
        storage.clear_compensations(instance_id)

        # Cleanup direct subscriptions
        cleanup_subscriptions(ctx)

        # Call hooks
        hooks&.on_workflow_complete&.call(instance_id, workflow_class.workflow_name, result)

        result
      rescue WaitForTimerSignal => e
        handle_timer_suspend(instance_id, e, lock_id)
        nil
      rescue WaitForChannelSignal => e
        handle_channel_suspend(instance_id, e, lock_id)
        nil
      rescue RecurSignal => e
        handle_recur(instance_id, workflow_class, e, lock_id)
        nil
      rescue WorkflowCancelledError
        storage.update_instance_status(instance_id, Status::CANCELLED, lock_id: lock_id)
        hooks&.on_workflow_cancelled&.call(instance_id, workflow_class.workflow_name)
        raise
      rescue LockLostError
        handle_lock_lost(instance_id)
        nil
      rescue StandardError => e
        handle_failure(instance_id, workflow_class, workflow, e, lock_id)
        raise
      ensure
        heartbeat.kill
        storage.release_lock(instance_id, lock_id)
      end
    end

    def handle_timer_suspend(instance_id, signal, lock_id)
      # Update status
      storage.update_instance_status(
        instance_id,
        Status::WAITING_FOR_TIMER,
        current_activity_id: signal.activity_id,
        lock_id: lock_id
      )

      # Register timer
      storage.register_timer(
        instance_id: instance_id,
        timer_id: signal.timer_id,
        expires_at: signal.expires_at,
        activity_id: signal.activity_id
      )
    end

    def handle_channel_suspend(instance_id, signal, lock_id)
      # Atomically register the wait and release the lock (single tx).
      # If a pending message is found inside the tx the wait is skipped and
      # the instance stays 'running' — the resumable sweep replays it into
      # the pending message (missed-wakeup closure).
      storage.register_channel_wait(
        instance_id: instance_id,
        worker_id: lock_id,
        channel: signal.channel,
        mode: signal.mode,
        activity_id: signal.activity_id,
        timeout_at: signal.timeout_at
      )
    end

    def handle_recur(instance_id, workflow_class, signal, lock_id)
      # Archive history
      storage.archive_history(instance_id)

      # Update instance with new input and reset status
      storage.update_instance_status(instance_id, Status::RECURRED, lock_id: lock_id)

      # Create new instance with continued_from link
      new_instance_id = SecureRandom.uuid
      storage.create_instance(
        instance_id: new_instance_id,
        workflow_name: workflow_class.workflow_name,
        source_hash: workflow_class.source_hash,
        owner_service: 'default',
        input_data: signal.new_input,
        status: Status::RUNNING,
        continued_from: instance_id
      )

      # The new instance will be picked up by the worker
    end

    def handle_failure(instance_id, workflow_class, workflow, error, lock_id)
      # Record failure in history
      storage.append_history(
        lock_id: lock_id,
        instance_id: instance_id,
        activity_id: 'workflow_failed',
        event_type: EventType::WORKFLOW_FAILED,
        event_data: {
          error_type: error.class.name,
          error_message: error.message
        }
      )

      # Update status to compensating
      storage.update_instance_status(instance_id, Status::COMPENSATING, lock_id: lock_id)

      # Execute compensations via workflow instance (LIFO order)
      workflow.run_compensations

      # Clear compensation records from database
      storage.clear_compensations(instance_id)

      # Update final status
      storage.update_instance_status(instance_id, Status::FAILED, lock_id: lock_id)

      # Call hooks
      hooks&.on_workflow_failed&.call(instance_id, workflow_class.workflow_name, error)
    end

    # Generate an epoch-bearing lock-holder identity (worker_id#<random>).
    # A lease lost and re-acquired by the same worker is a different holder;
    # locked_by equality checks then act as fencing tokens.
    def new_lock_identity(worker_id)
      "#{worker_id}##{SecureRandom.hex(8)}"
    end

    # Lease lost mid-run: the new owner continues; do not attempt stale
    # failure handling (fenced writes would fail anyway).
    def handle_lock_lost(instance_id)
      warn "[Shikibu::ReplayEngine] Lock lost for #{instance_id}; new owner continues"
    end

    # Spawn a lock-heartbeat thread: refreshes the lease and raises
    # LockLostError into the owner thread if the lock is lost.
    def start_lock_heartbeat(instance_id, lock_id, timeout, owner)
      interval = [timeout / 3, 60].min
      Thread.new do
        loop do
          sleep interval
          unless storage.refresh_lock(instance_id, lock_id, timeout: timeout)
            owner.raise(LockLostError, instance_id)
            break
          end
        end
      end
    end

    def build_context(instance_id, workflow_class, lock_id, history_cache, replaying)
      WorkflowContext.new(
        instance_id: instance_id,
        workflow_name: workflow_class.workflow_name,
        worker_id: worker_id,
        lock_id: lock_id,
        storage: storage,
        hooks: hooks,
        history_cache: history_cache,
        replaying: replaying
      )
    end

    # Acquire the instance lock under a fresh epoch identity
    def acquire_epoch_lock(instance_id, timeout)
      lock_id = new_lock_identity(worker_id)
      raise LockNotAcquiredError, instance_id unless storage.try_acquire_lock(instance_id, lock_id, timeout: timeout)

      lock_id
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
        event_type = event[:event_type]
        data = event[:data]

        cache[event[:activity_id]] = case event_type
                                     when EventType::CHANNEL_MESSAGE_RECEIVED, EventType::MESSAGE_TIMEOUT,
                                          EventType::TIMER_EXPIRED
                                       # For channel messages and timer events, preserve the full data structure
                                       { event_type: event_type, data: data }
                                     else
                                       # For activity completed/failed
                                       {
                                         event_type: event_type,
                                         result: data&.dig(:result),
                                         error_type: data&.dig(:error_type),
                                         error_message: data&.dig(:error_message)
                                       }
                                     end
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
