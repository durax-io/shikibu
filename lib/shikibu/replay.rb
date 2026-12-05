# frozen_string_literal: true

module Shikibu
  # Orchestrates workflow execution with deterministic replay
  class ReplayEngine
    attr_reader :storage, :worker_id, :hooks, :capability_key, :app

    def initialize(storage:, worker_id:, hooks: nil, capability_key: nil, app: nil)
      @storage = storage
      @worker_id = worker_id
      @hooks = hooks
      @capability_key = capability_key
      @app = app
    end

    # Start a new workflow instance
    # @param workflow_class [Class] Workflow class
    # @param instance_id [String] Instance ID
    # @param input [Hash, Object] Input parameters (Hash for untyped, typed object for typed workflows)
    # @return [Object, nil] Workflow result or nil if suspended
    def start_workflow(workflow_class, instance_id:, sandboxed: false, parent_instance_id: nil, **input)
      serialized_input = create_workflow_instance(
        workflow_class,
        instance_id: instance_id,
        sandboxed: sandboxed,
        parent_instance_id: parent_instance_id,
        **input
      )
      run_new_workflow(instance_id, workflow_class, serialized_input)
    end

    # Store a new workflow instance, running and unlocked, without running it
    # @return [Object] The serialized input, for run_new_workflow
    def create_workflow_instance(workflow_class, instance_id:, sandboxed: false, parent_instance_id: nil, **input)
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
      serialized_input
    end

    # Run the first run of an instance that create_workflow_instance stored.
    # Raises LockNotAcquiredError when a worker claimed the instance first;
    # that worker runs it.
    # @return [Object, nil] Workflow result or nil if suspended
    def run_new_workflow(instance_id, workflow_class, serialized_input)
      # iteration nil: read under the lock (see read_iteration)
      execute_workflow(instance_id, workflow_class, serialized_input, replaying: false, iteration: nil)
    end

    # Resume a workflow from its current state
    # @param instance_id [String] Instance ID
    # @param lock_id [String, nil] Lock identity the caller already holds
    #   (batch claim); the run continues that lock epoch instead of
    #   acquiring a new one (cf. romancy ResumeWorkflowWithLockID)
    # @return [Object, nil] Workflow result or nil if suspended
    def resume_workflow(instance_id, lock_id: nil)
      instance = storage.get_instance(instance_id)
      raise WorkflowNotFoundError, instance_id unless instance
      # Terminal statuses are absorbing: resuming a terminated instance is a no-op
      return nil if Status::TERMINAL.include?(instance[:status])

      # Handle crash recovery for compensating workflows (Romancy/Edda compatible)
      return resume_compensating_workflow(instance_id, lock_id: lock_id) if instance[:status] == Status::COMPENSATING

      workflow_class = Shikibu.get_workflow(instance[:workflow_name])
      raise WorkflowNotRegisteredError, instance[:workflow_name] unless workflow_class

      # Load history and build cache
      history = storage.get_history(instance_id)
      iteration = storage.max_archived_history_id(instance_id)
      history_cache, patch_history = build_history_cache(history)

      execute_workflow(
        instance_id,
        workflow_class,
        instance[:input_data],
        replaying: true,
        history_cache: history_cache,
        patch_history: patch_history,
        lock_id: lock_id,
        iteration: iteration
      )
    end

    # Resume a workflow that was in compensating state when it crashed
    # This executes remaining compensations from DB using the global registry
    # @param instance_id [String] Instance ID
    # @return [nil]
    def resume_compensating_workflow(instance_id, lock_id: nil)
      return nil unless admit_run(instance_id, lock_id)

      begin
        # Acquire lock (or continue the caller's claimed epoch)
        lock_id = run_lock(instance_id, lock_id, 300)

        begin
          execute_compensations_from_db(instance_id, lock_id)

          # Clear compensations and update status
          storage.clear_compensations(instance_id)
          storage.update_instance_status(instance_id, Status::FAILED, lock_id: lock_id)

          nil
        ensure
          storage.release_lock(instance_id, lock_id)
          notify_after_run(instance_id)
        end
      ensure
        finish_run_admission
      end
    end

    # Execute compensations from DB (for crash recovery)
    # Uses global registry to find compensation functions
    # @param instance_id [String] Instance ID
    def execute_compensations_from_db(instance_id, lock_id = nil)
      compensations = storage.get_compensations(instance_id)
      instance = storage.get_instance(instance_id)
      ctx = WorkflowContext.new(instance_id: instance_id, workflow_name: instance&.dig(:workflow_name),
                                worker_id: worker_id, lock_id: lock_id, storage: storage, hooks: hooks,
                                app: app)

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

        # The instance context identifies children spawned by the
        # compensation (sandbox inheritance).
        with_current_workflow_context(ctx) { execute_compensation_from_registry(ctx, comp) }
      end
    end

    # Execute a single compensation from registry
    # @param instance_id [String] Instance ID
    # @param comp [Hash] Compensation record from DB
    def execute_compensation_from_registry(ctx, comp)
      instance_id = ctx.instance_id
      lock_id = ctx.lock_id
      compensation_fn = Shikibu.get_compensation(comp[:activity_name])

      if compensation_fn.nil?
        # Inline block or unregistered compensation - cannot recover, skip with warning
        record_compensation_skipped(instance_id, comp, lock_id)
        return
      end

      # Execute the compensation (as an activity body, like the in-run path)
      args = comp[:args] || {}
      symbolized_args = args.transform_keys(&:to_sym)
      ctx.with_activity_execution(
        activity_id: comp[:activity_id],
        attempt: 1,
        compensation: true,
        compensation_id: comp[:id],
        current_activity_id: "compensation:#{comp[:id]}"
      ) do
        compensation_fn.call(ctx, **symbolized_args)
      end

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
    rescue LockLostError
      raise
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
    def record_compensation_skipped(instance_id, comp, lock_id)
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

    # Run block, and report whether a run of instance_id in this thread ended
    # in an abort: no outcome recorded, the instance left running and
    # unlocked. The worker holds such an instance back for a poll interval.
    def self.run_aborted?(instance_id)
      previous = Thread.current[:shikibu_aborted_run]
      Thread.current[:shikibu_aborted_run] = nil
      yield
      Thread.current[:shikibu_aborted_run] == instance_id
    ensure
      Thread.current[:shikibu_aborted_run] = previous
    end

    private

    def with_current_workflow_context(ctx)
      previous_workflow_context = Thread.current[:shikibu_workflow_context]
      Thread.current[:shikibu_workflow_context] = ctx
      yield
    ensure
      Thread.current[:shikibu_workflow_context] = previous_workflow_context
    end

    # Admit one run under the app's shutdown gate. A caller-held claim is
    # handed back when the run cannot start; releasing by identity is a no-op
    # when the caller already did so.
    def admit_run(instance_id, lock_id = nil)
      return true unless app
      return true if app.admit_run

      storage.release_lock(instance_id, lock_id) if lock_id
      false
    end

    def finish_run_admission
      app&.finish_run
    end

    # Run admission wraps the whole execution, including post-run handling:
    # the drain does not return between the outcome commit and its DOWNs,
    # linked-child cancellations or immediate schedule restart.
    def execute_workflow(instance_id, workflow_class, input, replaying:, history_cache: {}, patch_history: nil,
                         lock_id: nil, iteration: 0)
      return nil unless admit_run(instance_id, lock_id)

      begin
        execute_workflow_admitted(
          instance_id, workflow_class, input,
          replaying: replaying,
          history_cache: history_cache,
          patch_history: patch_history,
          lock_id: lock_id,
          iteration: iteration
        )
      ensure
        finish_run_admission
      end
    end

    # Run (or replay) the workflow under the instance lock. A resumed
    # instance is set running again first; one that terminated meanwhile
    # (e.g. was cancelled) refuses that write and the run ends at once.
    def execute_workflow_admitted(instance_id, workflow_class, input, replaying:, history_cache: {}, patch_history: nil,
                                  lock_id: nil, iteration: 0)
      lock_id = run_lock(instance_id, lock_id, workflow_class.lock_timeout)
      iteration = read_iteration(instance_id, lock_id) if iteration.nil?
      # Heartbeat interrupts the run if the lease is lost (see below).
      heartbeat = start_lock_heartbeat(instance_id, lock_id, workflow_class.lock_timeout, Thread.current)

      begin
        storage.update_instance_status(instance_id, Status::RUNNING, lock_id: lock_id) if replaying
        ctx = build_context(instance_id, workflow_class, lock_id, history_cache, replaying, patch_history, iteration)

        # Call hooks
        hooks&.on_workflow_start&.call(instance_id, workflow_class.workflow_name, input)

        # Create and execute workflow
        workflow = workflow_class.allocate
        workflow.instance_variable_set(:@pending_compensations, [])
        workflow.context = ctx

        result = invoke_workflow(workflow, workflow_class, input, ctx)

        # Even if workflow code rescued the abort error and returned, a
        # poisoned run never completes: its recorded history ends here and a
        # later resume re-executes the failed primitive.
        raise ctx.run_abort_error if ctx.run_aborted?

        complete_workflow(instance_id, workflow_class, ctx, result, lock_id)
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
        raise # no failure handling: handled below without further writes
      rescue RunAbortedError => e
        # A fenced step often poisons the run with LockLostError before the
        # workflow has a chance to return it. Keep the same diagnostic the
        # direct lock-loss path emits.
        lock_error = lock_loss_in_cause(e)
        lock_error ? handle_lock_lost(instance_id, lock_error) : note_aborted_run(instance_id)
        nil # infrastructure abort: no completion, failure status, or compensations
      rescue StandardError => e
        if ctx&.run_aborted?
          note_aborted_run(instance_id)
          nil # workflow code rescued/reshaped the abort; still no failure handling
        else
          handle_failure(instance_id, workflow_class, workflow, e, lock_id)
          raise
        end
      ensure
        finish_run(heartbeat, instance_id, lock_id)
        notify_after_run(instance_id)
      end
    rescue LockLostError => e
      # From a fenced write or the heartbeat, also while a handler above was
      # running: the new owner continues (or the instance terminated).
      handle_lock_lost(instance_id, e)
      nil
    end

    # Tell run_aborted? (in this thread) that the run of instance_id aborted.
    def note_aborted_run(instance_id)
      Thread.current[:shikibu_aborted_run] = instance_id
    end

    # A first run reads its iteration once it holds the lock: a query between
    # storing the instance and taking the lock widens the window in which a
    # worker claims the instance first. On a storage error the run hands the
    # lock back and the error reaches the caller, as before the lock.
    def read_iteration(instance_id, lock_id)
      storage.max_archived_history_id(instance_id)
    rescue StandardError
      storage.release_lock(instance_id, lock_id)
      raise
    end

    # Invoke the workflow body with its input in the thread-local actor
    # context. The context identifies nested starts as children.
    def invoke_workflow(workflow, workflow_class, input, ctx)
      with_current_workflow_context(ctx) do
        if workflow_class.typed_input?
          workflow.execute(workflow_class.deserialize_input(input))
        else
          workflow.execute(**symbolize_keys(input))
        end
      end
    end

    def complete_workflow(instance_id, workflow_class, ctx, result, lock_id)
      serialized_output = workflow_class.serialize_output(result)
      storage.update_instance_status(instance_id, Status::COMPLETED, output_data: serialized_output, lock_id: lock_id)
      storage.clear_compensations(instance_id)
      cleanup_subscriptions(ctx)
      hooks&.on_workflow_complete&.call(instance_id, workflow_class.workflow_name, result)
      result
    end

    # Stop the heartbeat before releasing the lock; a LockLostError it
    # already queued is delivered after this block (see execute_workflow).
    def finish_run(heartbeat, instance_id, lock_id)
      Thread.handle_interrupt(LockLostError => :never) do
        heartbeat.kill
        heartbeat.join
        storage.release_lock(instance_id, lock_id)
      end
    end

    def handle_timer_suspend(instance_id, signal, lock_id)
      # Register the timer (fenced), then suspend: a cancel that landed
      # during this run refuses the status write, and the timer just
      # registered is dropped again.
      storage.register_timer(
        instance_id: instance_id,
        timer_id: signal.timer_id,
        expires_at: signal.expires_at,
        activity_id: signal.activity_id,
        lock_id: lock_id
      )
      storage.update_instance_status(
        instance_id,
        Status::WAITING_FOR_TIMER,
        current_activity_id: signal.activity_id,
        lock_id: lock_id
      )
    rescue InstanceTerminatedError
      storage.remove_timer(instance_id: instance_id, timer_id: signal.timer_id)
      raise
    end

    def handle_channel_suspend(instance_id, signal, lock_id)
      # Atomically register the wait and release the lock (single tx).
      # If a pending message is found inside the tx the wait is skipped and
      # the instance stays 'running' — the resumable sweep replays it into
      # the pending message (missed-wakeup closure).
      registered = storage.register_channel_wait(
        instance_id: instance_id,
        worker_id: lock_id,
        channel: signal.channel,
        mode: signal.mode,
        activity_id: signal.activity_id,
        timeout_at: signal.timeout_at,
        also_channels: signal.also_channels
      )
      # Wake the resumption loop now instead of leaving the instance to its
      # next poll, which backs off to a minute on an idle worker.
      app&.wake_resumption unless registered
      registered
    end

    def handle_recur(instance_id, _workflow_class, signal, lock_id)
      # One fenced transaction: archive this iteration, discard its
      # subscriptions/timers/compensations, replace the input, and mark the
      # same instance recurred. A failure leaves it running with its history
      # intact, so a later resume simply recurs again.
      storage.prepare_recur(instance_id: instance_id, input_data: signal.new_input, lock_id: lock_id)

      # The same instance will be picked up by the worker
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

      # Execute compensations via workflow instance (LIFO order). The
      # workflow context stays current so children spawned by a
      # compensation inherit this instance as parent (sandboxing).
      with_current_workflow_context(workflow.ctx) { workflow.run_compensations }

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

    def lock_loss_in_cause(error)
      current = error
      while current
        return current if current.is_a?(LockLostError)

        current = current.cause
      end
      nil
    end

    # Lease lost mid-run: the new owner continues; do not attempt stale
    # failure handling (fenced writes would fail anyway). An instance that
    # terminated during the run (e.g. was cancelled) has nothing left to do.
    def handle_lock_lost(instance_id, error)
      return if error.is_a?(InstanceTerminatedError)

      warn "[Shikibu::ReplayEngine] Lock lost for #{instance_id}; new owner continues"
    end

    # Tell the app a run committed its outcome. The callback itself absorbs
    # errors: post-run notifications must never fail the run.
    def notify_after_run(instance_id)
      app&.after_instance_run(instance_id)
    rescue StandardError => e
      warn "[Shikibu::ReplayEngine] Post-run handling for #{instance_id} failed: #{e.class}: #{e.message}"
    end

    # Spawn a lock-heartbeat thread: refreshes the lease and raises
    # LockLostError into the owner thread if the lock is lost.
    def start_lock_heartbeat(instance_id, lock_id, timeout, owner)
      interval = [timeout / 3, 60].min
      Thread.new do
        loop do
          sleep interval
          begin
            held = storage.refresh_lock(instance_id, lock_id, timeout: timeout)
          rescue StandardError => e
            # Transient (busy database, dropped connection): retry on the
            # next tick, well within the lease; only a lost lock stops.
            warn "[Shikibu::ReplayEngine] Lock heartbeat for #{instance_id} failed: #{e.class}: #{e.message}"
            next
          end
          next if held

          owner.raise(LockLostError, instance_id)
          break
        end
      end
    end

    def build_context(instance_id, workflow_class, lock_id, history_cache, replaying, patch_history = nil,
                      iteration = 0)
      WorkflowContext.new(
        instance_id: instance_id,
        workflow_name: workflow_class.workflow_name,
        worker_id: worker_id,
        lock_id: lock_id,
        storage: storage,
        hooks: hooks,
        history_cache: history_cache,
        replaying: replaying,
        capability_key: capability_key,
        patch_decider: Patching::PatchDecider.new(patch_history),
        app: app,
        iteration: iteration
      )
    end

    # Lock for a run: continue the caller's claimed epoch — its lease must
    # still be held (another worker may have taken an expired claim), and is
    # extended — or acquire a fresh one.
    def run_lock(instance_id, lock_id, timeout)
      return acquire_epoch_lock(instance_id, timeout) unless lock_id
      raise LockNotAcquiredError, instance_id unless storage.refresh_lock(instance_id, lock_id, timeout: timeout)

      lock_id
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

    # Build the replay cache and the patch history of the current
    # iteration. Only entries a replay can hand back in place of running
    # code count for patching; markers, compensations and workflow-level
    # records are not entries, and a marker is not an activity result.
    def build_history_cache(history)
      cache = {}
      patch_history = Patching::PatchHistory.new
      history.each do |event|
        event_type = event[:event_type]
        data = event[:data]

        if event_type == EventType::PATCH_MARKER
          patch_history.note_marker(event)
          next
        end
        next unless replayable_history_entry?(event_type)

        patch_history.note_recorded(event[:activity_id], event[:id])
        cache[event[:activity_id]] = case event_type
                                     when EventType::CHANNEL_MESSAGE_RECEIVED, EventType::MESSAGE_TIMEOUT,
                                          EventType::TIMER_EXPIRED
                                       # For channel messages and timer events, preserve the full data structure
                                       { event_type: event_type, data: data }
                                     else
                                       # For activity completed/failed and event outcomes
                                       {
                                         event_type: event_type,
                                         result: data&.dig(:result),
                                         error_type: data&.dig(:error_type),
                                         error_message: data&.dig(:error_message),
                                         code: data&.dig(:code)
                                       }
                                     end
      end
      [cache, patch_history]
    end

    def replayable_history_entry?(event_type)
      [EventType::ACTIVITY_COMPLETED, EventType::ACTIVITY_FAILED,
       EventType::CHANNEL_MESSAGE_RECEIVED, EventType::MESSAGE_TIMEOUT,
       EventType::TIMER_EXPIRED, EventType::EVENT_RECEIVED].include?(event_type)
    end

    def symbolize_keys(hash)
      return hash unless hash.is_a?(Hash)

      hash.transform_keys do |key|
        key.is_a?(String) ? key.to_sym : key
      end
    end
  end
end
