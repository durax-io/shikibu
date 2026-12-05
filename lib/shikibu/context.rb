# frozen_string_literal: true

# Workflow context (replay state, lock epoch) and the deterministic-step
# helper the kernel calls use with any context.
module Shikibu
  # Context object passed to workflow execution
  # Provides access to workflow state, history, and operations
  class WorkflowContext
    KERNEL_STEP_ERROR_CODES = {
      TaskConflictError => 'task_conflict',
      TaskNotFoundError => 'task_not_found',
      ActorNameTakenError => 'actor_name_taken',
      FSConflictError => 'fs_conflict',
      SandboxedError => 'sandboxed',
      ChannelPermissionError => 'channel_forbidden',
      NotOwnerError => 'not_owner',
      CursorNotFoundError => 'cursor_not_found',
      InvalidArgumentError => 'invalid_argument',
      InstanceExistsError => 'instance_exists'
    }.freeze
    KERNEL_STEP_ERRORS_BY_CODE = KERNEL_STEP_ERROR_CODES.invert.freeze
    KERNEL_STEP_ERRORS_BY_NAME = KERNEL_STEP_ERROR_CODES.keys.to_h { |klass| [klass.name, klass] }.freeze

    attr_reader :instance_id, :workflow_name, :worker_id, :lock_id, :storage, :hooks, :last_activity_id,
                :run_abort_error, :capability_key, :app, :activity_info, :iteration
    attr_accessor :current_activity_id

    def initialize(
      instance_id:,
      workflow_name:,
      worker_id:,
      storage:, lock_id: nil,
      hooks: nil,
      history_cache: {},
      replaying: false,
      capability_key: nil,
      patch_decider: nil,
      app: nil,
      iteration: 0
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
      @run_abort_error = nil
      @capability_key = capability_key
      @patch_decider = patch_decider
      @app = app
      @iteration = iteration
      @activity_info = nil
      @compensation_registrations = Hash.new(0)
      @durable_wait_registration = false
    end

    # True once an infrastructure error has aborted this run.
    def run_aborted?
      !@run_abort_error.nil?
    end

    # True once the app that admitted this run has begun shutting down.
    # Activity bodies may use this to finish their current unit of work.
    # Workflow code must not branch on it: a replay is not shutting down and
    # would take another path, breaking deterministic replay.
    def stop_requested?
      !!@app&.stopping?
    end

    # Abort the run when shutdown began and this is not a step belonging to
    # durable-wait registration.
    def raise_if_stopping_new_work!
      return unless stop_requested?
      return if @durable_wait_registration

      abort_run!(WorkerStoppingError.new('worker is stopping'))
    end

    # Marks the deterministic steps a durable wait runs while deciding and
    # registering itself (used by task waits). Internal kernel API.
    def with_durable_wait_registration
      previous = @durable_wait_registration
      @durable_wait_registration = true
      yield
    ensure
      @durable_wait_registration = previous
    end

    # Raise the run's abort error again. Every primitive starts here so a
    # poisoned run stops at once, even if workflow code rescued the first raise.
    def raise_if_run_aborted!
      raise @run_abort_error if @run_abort_error
    end

    # Mark the run aborted with cause as the original infrastructure error.
    # The first abort wins: later failures are consequences of the same run ending.
    def poison_run!(cause)
      return @run_abort_error if @run_abort_error

      @run_abort_error = build_run_abort_error(cause)
    end

    # Poison the context and raise its abort error.
    def abort_run!(cause)
      poison_run!(cause)
      raise @run_abort_error
    end

    # Record the last completed activity ID (for on_failure to reference)
    def record_last_activity_id(activity_id)
      @last_activity_id = activity_id
    end

    # Advance this run's replay position when a record loaded at run start
    # is handed back instead of running code (SEMANTICS §2b).
    def note_replayed_activity(activity_id)
      @patch_decider&.note_cache_hit(activity_id)
    end

    # Whether this instance runs the code introduced with patch_id
    # (SEMANTICS §2b). The answer is memoized for the run. Inside an
    # activity body or compensation it is always true: that code always runs
    # in the current version. Without an engine (a bare context) it is true.
    def patched?(patch_id)
      return true if current_activity_id || @patch_decider.nil?

      validate_patch_id!(patch_id)
      if run_aborted?
        answer = @patch_decider.memoized_answer(patch_id)
        return answer unless answer.equal?(Patching::PatchDecider::NO_MEMOIZED_ANSWER)

        return false
      end

      answer, write_marker = @patch_decider.decide(patch_id)
      write_patch_marker(patch_id) if write_marker
      answer
    end

    # Receive the next request sent to this instance under name
    # (SEMANTICS §3f).
    # @return [Requests::IncomingRequest]
    def receive_request(name, timeout: nil, type: nil)
      raise_if_run_aborted!
      Requests.receive(self, name, timeout: timeout, type: type)
    end

    # Publish a durable value for readers outside the workflow (SEMANTICS §8).
    def set_value(key, value)
      raise_if_run_aborted!
      Values.set(self, key, value)
    end

    # The number of rows and stored data bytes of the instance's current
    # iteration history. A recorded read step from workflow code; live
    # inside an activity body, which records nothing.
    # @return [HistoryStats]
    def history_stats
      stats = step('shikibu.history_stats') do
        events, bytes = storage.get_history_stats(instance_id)
        { events: events, bytes: bytes }
      end
      HistoryStats.new(stats[:events], stats[:bytes])
    end

    # Check if currently replaying from history
    def replaying?
      @replaying
    end

    # Run a storage-touching kernel call (publish, registry, capability and
    # task operations, ...) as a deterministic step (SEMANTICS §2).
    # From workflow code the outcome — result or raised error — is recorded
    # once in history, fenced by the lock epoch, and a replay returns the
    # recording without touching storage. Inside an executing activity body
    # (or on a context holding no lock, i.e. standalone/test use) the call
    # runs directly: the enclosing activity is the unit of caching.
    # Results are JSON-normalized so fresh runs and replays see equal values.
    def step(name, &)
      raise_if_run_aborted!
      return yield if current_activity_id || lock_id.nil?

      step_id = generate_activity_id(name)
      if cached_result?(step_id)
        note_replayed_activity(step_id)
        return replay_step(get_cached_result(step_id))
      end

      raise_if_stopping_new_work!
      record_step(step_id, &)
    end

    # Run the block as the body of one activity call or compensation.
    # The execution marker and the info are restored together, also when the
    # body raises, so a nested call observes the enclosing call unchanged.
    def with_activity_execution(activity_id:, attempt:, compensation: false, compensation_id: nil,
                                current_activity_id: activity_id)
      info = if compensation
               ActivityInfo.for_compensation(
                 instance_id: instance_id,
                 workflow_name: workflow_name,
                 activity_id: activity_id,
                 compensation_id: compensation_id
               )
             else
               ActivityInfo.for_activity(
                 instance_id: instance_id,
                 workflow_name: workflow_name,
                 activity_id: activity_id,
                 attempt: attempt,
                 iteration: iteration
               )
             end

      previous_activity_id = @current_activity_id
      previous_activity_info = @activity_info
      @current_activity_id = current_activity_id
      @activity_info = info
      begin
        yield
      ensure
        @current_activity_id = previous_activity_id
        @activity_info = previous_activity_info
      end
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
      compensation = {
        activity_id: activity_id,
        compensation_name: compensation_name,
        args: args
      }
      @compensations << compensation

      # The row id is the compensation entry's durable identity.
      compensation_id = stored_compensation_id(activity_id, compensation_name) ||
                        @storage.push_compensation(
                          instance_id: @instance_id,
                          activity_id: activity_id,
                          activity_name: compensation_name,
                          args: args
                        )
      compensation[:id] = compensation_id
      compensation_id
    end

    # A replay reaches the registrations of earlier runs again. The n-th
    # registration of an (activity id, compensation name) pair in a run is
    # the n-th entry stored with that pair; when it is stored already, its id
    # is returned and nothing is written. Otherwise every replay before a
    # failure or a cancel would add an entry, and the compensation would run
    # once per entry.
    def stored_compensation_id(activity_id, compensation_name)
      pair = [activity_id, compensation_name]
      @compensation_registrations[pair] += 1
      stored = @storage.get_compensations(@instance_id)
                       .select { |entry| pair == [entry[:activity_id], entry[:activity_name]] }
                       .sort_by { |entry| entry[:id] }
      stored[@compensation_registrations[pair] - 1]&.dig(:id)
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

    # End this iteration and run the next one on this same instance with
    # new input (tail recursion pattern).
    # @param new_input [Hash] New input for the workflow
    def recur(**new_input)
      raise_if_run_aborted!
      raise RecurSignal, new_input
    end

    # Wait for a timer to expire
    # @param seconds [Numeric] Seconds to wait
    # @param timer_id [String, nil] Optional timer ID
    def sleep(seconds, timer_id: nil)
      sleep_until(Time.now.utc + seconds, timer_id: timer_id)
    end

    # Wait until a specific time
    # @param until_time [Time] Time to wait until
    # @param timer_id [String, nil] Optional timer ID
    def sleep_until(until_time, timer_id: nil)
      raise_if_run_aborted!
      timer_id ||= generate_activity_id('timer')

      # Check if already expired in history
      if replaying? && cached_result?(timer_id)
        note_replayed_activity(timer_id)
        return get_cached_result(timer_id)
      end

      # Register timer and suspend
      raise WaitForTimerSignal.new(
        timer_id: timer_id,
        expires_at: until_time.respond_to?(:getutc) ? Shikibu.round_up_deadline(until_time) : until_time,
        activity_id: timer_id
      )
    end

    # Wait for a message on a channel
    # @param channel [String] Channel name
    # @param timeout [Numeric, nil] Timeout in seconds
    # @param mode [Symbol, String] Subscription mode
    # @param capability_token [String, nil] channel_sub token for a sealed channel
    # @return [Channels::Message]
    def receive(channel, timeout: nil, mode: :broadcast, capability_token: nil)
      raise_if_run_aborted!
      Channels.receive(self, channel, timeout: timeout, mode: mode, capability_token: capability_token)
    end

    # Try to receive without blocking (returns nil if no message)
    # @param channel [String] Channel name
    # @param mode [Symbol, String] Subscription mode
    # @param capability_token [String, nil] channel_sub token for a sealed channel
    # @return [Channels::Message, nil]
    def try_receive(channel, mode: :broadcast, capability_token: nil)
      Channels.try_receive(self, channel, mode: mode, capability_token: capability_token)
    end

    # Publish a message to a channel
    # @param channel [String] Channel name
    # @param data [Object] Message data
    # @param metadata [Hash, nil] Optional metadata
    # @param capability_token [String, nil] channel_pub token for a sealed channel
    # @return [String] Message ID
    def publish(channel, data, metadata: nil, capability_token: nil)
      Channels.publish(self, channel, data, metadata: metadata, capability_token: capability_token)
    end

    # Send a message directly to another workflow instance
    # @param target_instance_id [String] Target workflow instance ID
    # @param channel [String] Channel name
    # @param data [Object] Message data
    # @param metadata [Hash, nil] Optional metadata
    # @param capability_token [String, nil] channel_pub token for a sealed channel
    # @return [String] Message ID
    def send_to(target_instance_id, channel, data, metadata: nil, capability_token: nil)
      Channels.send_to(self, target_instance_id, channel, data, metadata: metadata,
                                                                capability_token: capability_token)
    end

    private

    def validate_patch_id!(patch_id)
      valid = patch_id.is_a?(String) && patch_id.bytesize.between?(1, Patching::MAX_PATCH_ID_BYTES)
      return if valid

      size = patch_id.is_a?(String) ? patch_id.bytesize : 0
      raise InvalidArgumentError,
            "patch ID must be non-empty and at most #{Patching::MAX_PATCH_ID_BYTES} bytes (got #{size} bytes)"
    end

    # Append the marker in the run's fenced history write. If the write
    # fails the run is poisoned but this call still returns the memoized
    # answer; the engine discards the run when workflow code unwinds.
    def write_patch_marker(patch_id)
      storage.append_history(
        lock_id: lock_id,
        instance_id: instance_id,
        activity_id: "#{Patching::MARKER_ACTIVITY_PREFIX}#{patch_id}",
        event_type: EventType::PATCH_MARKER,
        event_data: { patch_id: patch_id }
      )
    rescue StandardError => e
      poison_run!(e)
    end

    def record_step(step_id)
      result = storage.transaction do
        # Lock proof first: a run that lost its lease applies no effect, and
        # the instance row is locked before the effect's rows (the order a
        # cancel or a delivery takes them in), so neither deadlocks the step.
        storage.assert_lock_held!(instance_id, lock_id)
        value = normalize_step_result(yield)
        storage.append_history(
          lock_id: lock_id, instance_id: instance_id, activity_id: step_id,
          event_type: EventType::ACTIVITY_COMPLETED, event_data: { result: value }
        )
        value
      end
      cache_result(step_id, { event_type: EventType::ACTIVITY_COMPLETED, result: result })
      result
    rescue LockLostError => e
      poison_run!(e)
      raise
    rescue StandardError => e
      # SQLite's Sequel adapter wraps every ArgumentError in DatabaseError
      # (ArgumentError is also its driver-error class). Kernel validation
      # errors must keep their own class and code despite that wrapping.
      error = e.is_a?(Sequel::DatabaseError) && KERNEL_STEP_ERROR_CODES[e.cause.class] ? e.cause : e
      error = InvalidArgumentError.new("invalid JSON payload: #{e.message}") if e.is_a?(JSON::GeneratorError)
      code = KERNEL_STEP_ERROR_CODES[error.class]
      abort_run!(error) unless code

      record_kernel_step_error(step_id, error, code)
      raise error
    end

    def normalize_step_result(value)
      JSON.parse(JSON.generate(value), symbolize_names: true)
    rescue JSON::GeneratorError, TypeError => e
      raise InvalidArgumentError, "step result is not JSON-serializable: #{e.message}"
    end

    def record_kernel_step_error(step_id, error, code)
      event_data = { error_type: error.class.name, error_message: error.message, code: code }
      begin
        storage.append_history(
          lock_id: lock_id, instance_id: instance_id, activity_id: step_id,
          event_type: EventType::ACTIVITY_FAILED, event_data: event_data
        )
      rescue LockLostError => e
        poison_run!(e)
        raise
      rescue StandardError => e
        abort_run!(e)
      end
      cache_result(step_id, { event_type: EventType::ACTIVITY_FAILED,
                              error_type: error.class.name, error_message: error.message, code: code })
    end

    def replay_step(cached)
      return cached[:result] if cached[:event_type] == EventType::ACTIVITY_COMPLETED

      error_class = replayable_step_error_class(cached)
      error = error_class ? error_class.new(cached[:error_message]) : StandardError.new(cached[:error_message])
      raise error
    end

    def replayable_step_error_class(cached)
      by_code = cached[:code] && KERNEL_STEP_ERRORS_BY_CODE[cached[:code].to_s]
      by_code || KERNEL_STEP_ERRORS_BY_NAME[cached[:error_type].to_s]
    end

    def build_run_abort_error(cause)
      raise RunAbortedError.new("workflow run aborted after #{cause.class}: #{cause.message}"), cause: cause
    rescue RunAbortedError => e
      e
    end
  end

  # Run block as a deterministic step of ctx (see WorkflowContext#step);
  # other context objects (activity helpers, tests) run it directly.
  def self.deterministic_step(ctx, name, &)
    return yield unless ctx.is_a?(WorkflowContext)

    ctx.step(name, &)
  end

  # A deterministic step that belongs to registering a durable wait: it still
  # runs once shutdown has begun, so the run can suspend instead of aborting.
  def self.wait_registration_step(ctx, name, &)
    return yield unless ctx.is_a?(WorkflowContext)

    ctx.with_durable_wait_registration { ctx.step(name, &) }
  end

  def self.receive_timeout_deadline(timeout, deadline = nil)
    deadline_time = deadline || (Time.now.utc + timeout if timeout)
    deadline_time ? round_up_deadline(deadline_time) : nil
  end

  # A deadline that never passes early (S13): MySQL stores TIMESTAMP(0)
  # rounded to the nearest second, and the sweeps expire a deadline when
  # `deadline <= now`, so a deadline with a fraction is rounded up to a whole
  # second (UTC) before it is stored. One already past is left as it is: it
  # fires at the next sweep.
  def self.round_up_deadline(deadline, now = Time.now.utc)
    deadline = deadline.getutc
    return deadline if deadline <= now || deadline.subsec.zero?

    Time.at(deadline.to_i + 1).utc
  end
end
