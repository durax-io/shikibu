# frozen_string_literal: true

require 'securerandom'

module Shikibu
  # Main application class for Shikibu
  # Manages configuration, lifecycle, and workflow execution
  #
  # @example
  #   app = Shikibu::App.new(
  #     database_url: 'sqlite://shikibu.db',
  #     service_name: 'my-service',
  #     auto_migrate: true
  #   )
  #
  #   app.register OrderWorkflow
  #   app.start
  #
  #   instance_id = app.start_workflow(OrderWorkflow, order_id: '123', amount: 99.99)
  #   result = app.get_result(instance_id)
  #
  #   app.shutdown
  #
  class App
    attr_reader :storage, :worker_id, :service_name, :hooks, :message_retention_days,
                :outbox_enabled, :broker_url, :outbox_poll_interval, :outbox_max_retries, :outbox_max_age_hours,
                :capability_key, :workflow_poll_interval, :max_workflow_poll_interval, :message_check_interval,
                :timer_check_interval, :stale_lock_interval, :shutdown_drain_timeout, :exclusive_worker_id

    # Create a new Shikibu application
    # @param database_url [String] Database connection URL
    # @param service_name [String] Service name for worker identification
    # @param auto_migrate [Boolean] Whether to auto-apply migrations
    # @param hooks [Object] Optional hooks for observability
    # @param use_listen_notify [Boolean, nil] Enable PostgreSQL LISTEN/NOTIFY (nil=auto)
    # @param message_retention_days [Integer] Days to retain channel messages (default: 7)
    # @param outbox_enabled [Boolean] Enable outbox relayer (default: false)
    # @param broker_url [String, nil] Message broker URL for outbox events
    # @param outbox_poll_interval [Float] Outbox polling interval in seconds (default: 1.0)
    # @param outbox_max_retries [Integer] Max retries for outbox events (default: 3)
    # @param outbox_max_age_hours [Float, nil] Max age for outbox events in hours (default: nil)
    # @param max_workflow_poll_interval [Float, nil] Ceiling of the idle workflow poll wait in seconds
    #   (default: nil, which keeps a ceiling of [32 * workflow_poll_interval, 60].min)
    # @param shutdown_drain_timeout [Numeric] Seconds shutdown waits for admitted runs to end (default: 0)
    # @param exclusive_worker_id [String, nil] Worker ID exclusively owned by this running app (default: nil)
    # rubocop:disable Metrics/ParameterLists
    # @param capability_key [String, nil] Key deriving capability secrets (HMAC-SHA256), so issued
    #   tokens stay out of workflow history. Falls back to a non-empty ENV['DURAX_CAPABILITY_KEY'].
    #   Keep it the same on every worker while instances that issued capabilities are alive.
    def initialize(database_url:, service_name: 'shikibu', auto_migrate: false, hooks: nil,
                   use_listen_notify: nil, message_retention_days: 7,
                   outbox_enabled: false, broker_url: nil, outbox_poll_interval: 1.0,
                   outbox_max_retries: 3, outbox_max_age_hours: nil, capability_key: nil,
                   workflow_poll_interval: Worker::WORKFLOW_POLL_INTERVAL,
                   max_workflow_poll_interval: nil,
                   message_check_interval: Worker::MESSAGE_CHECK_INTERVAL,
                   timer_check_interval: Worker::TIMER_CHECK_INTERVAL,
                   stale_lock_interval: Worker::STALE_LOCK_INTERVAL,
                   shutdown_drain_timeout: 0, exclusive_worker_id: nil)
      validate_exclusive_worker_id!(exclusive_worker_id)

      @database_url = database_url
      @service_name = service_name
      @auto_migrate = auto_migrate
      @hooks = hooks
      @use_listen_notify = use_listen_notify
      @message_retention_days = message_retention_days
      @outbox_enabled = outbox_enabled
      @broker_url = broker_url
      @outbox_poll_interval = outbox_poll_interval
      @outbox_max_retries = outbox_max_retries
      @outbox_max_age_hours = outbox_max_age_hours
      @capability_key = [capability_key, ENV.fetch('DURAX_CAPABILITY_KEY', nil)].find { |key| !key.to_s.empty? }
      @workflow_poll_interval = workflow_poll_interval
      @max_workflow_poll_interval = max_workflow_poll_interval
      @message_check_interval = message_check_interval
      @timer_check_interval = timer_check_interval
      @stale_lock_interval = stale_lock_interval
      @shutdown_drain_timeout = shutdown_drain_timeout
      @exclusive_worker_id = exclusive_worker_id
      @worker_id = exclusive_worker_id || Locking.generate_worker_id(service_name)
      @registered_workflows = {}
      @running = false
      @stopping = false
      @run_admission_mutex = Mutex.new
      @runs_in_progress = 0
      @runs_empty = ConditionVariable.new
      @worker = nil
      @notify_listener = nil
      @linked_cancel_shutdown = false
      @linked_cancel_threads = []
      @linked_cancel_retry_ids = Set.new
      @linked_cancel_threads_mutex = Mutex.new

      # Validate outbox configuration
      raise ArgumentError, 'broker_url is required when outbox_enabled is true' if @outbox_enabled && @broker_url.nil?

      # Initialize storage
      @storage = Storage::SequelStorage.new(database_url, auto_migrate: auto_migrate)

      # Initialize notify listener for PostgreSQL
      setup_notify_listener if should_enable_listen_notify?

      # Initialize replay engine
      @replay_engine = ReplayEngine.new(
        storage: @storage,
        worker_id: @worker_id,
        hooks: @hooks,
        capability_key: @capability_key,
        app: self
      )
      # The built-in schedule workflow is available on every app, including
      # after test or application code cleared the process-wide registry.
      Schedules.register_workflow!(self)
    end
    # rubocop:enable Metrics/ParameterLists

    # Check if outbox relayer is enabled
    def outbox_enabled?
      @outbox_enabled
    end

    # Register a workflow class
    # @param workflow_class [Class] Workflow class to register
    def register(workflow_class)
      name = workflow_class.workflow_name
      @registered_workflows[name] = workflow_class
      Shikibu.register_workflow(workflow_class)
    end

    # Start the background worker
    def start
      return if @running

      @run_admission_mutex.synchronize { @stopping = false }
      release_exclusive_worker_locks if @exclusive_worker_id

      @running = true

      @worker = Worker.new(self)

      # Register the notification handlers before the listener connects: it
      # LISTENs on them while connecting, before its thread owns the
      # connection (a libpq connection must not be used from two threads).
      register_notify_handlers if @notify_listener
      @notify_listener&.start

      @worker.start
    end

    # Gracefully shutdown the application. Shutdown is also meaningful for
    # an app that never started its worker: first runs admitted in web
    # request threads count here too.
    def shutdown
      @run_admission_mutex.synchronize { @stopping = true }

      wait_for_runs_to_finish(@shutdown_drain_timeout) if @shutdown_drain_timeout.positive?

      # Runs that end in the drain keep their ordinary post-run work,
      # including linked-child cancellation retries. Only then does shutdown
      # cut those background retries off.
      @linked_cancel_shutdown = true
      @running = false
      @worker&.stop
      @notify_listener&.stop
      @storage.close
    end

    # Access the worker
    attr_reader :worker

    # Check if app is running
    def running?
      @running
    end

    # True once shutdown has begun. This is independent of running?: a
    # web-only process never started its worker but is not stopping until
    # shutdown is called.
    def stopping?
      @run_admission_mutex.synchronize { @stopping }
    end

    # Admit one run and count it until finish_run. The flag and the counter
    # are updated under one mutex: once shutdown sets the flag, no admission
    # can slip past it, and every admission ordered before it is in the count
    # the drain waits on. Internal; used by ReplayEngine.
    def admit_run
      @run_admission_mutex.synchronize do
        return false if @stopping

        @runs_in_progress += 1
        true
      end
    end

    # End one admitted run. Internal; used by ReplayEngine.
    def finish_run
      @run_admission_mutex.synchronize do
        @runs_in_progress -= 1
        @runs_empty.broadcast if @runs_in_progress.zero?
      end
    end

    # Start a new workflow
    # @param workflow_class [Class] Workflow class
    # @param instance_id [String, nil] Optional custom instance ID
    # @param input [Hash] Input parameters
    # @return [String] Instance ID
    def start_workflow(workflow_class, instance_id: nil, sandboxed: false, **input)
      instance_id, first_run = create_workflow(workflow_class, instance_id: instance_id, sandboxed: sandboxed, **input)
      first_run.call
      instance_id
    rescue WaitForTimerSignal, WaitForChannelSignal
      # Workflow suspended, return instance_id
      instance_id
    end

    # Store a new instance of a workflow without running it. Until its first
    # run takes the lock, the instance is running and unlocked, and a worker
    # may claim it and run it instead.
    # @return [Array(String, Proc)] Instance ID, and a proc that runs the first
    #   run. The proc raises LockNotAcquiredError when a worker claimed the
    #   instance first.
    def create_workflow(workflow_class, instance_id: nil, sandboxed: false, **input)
      instance_id ||= SecureRandom.uuid
      parent_ctx = Thread.current[:shikibu_workflow_context]
      parent_instance_id = parent_ctx&.instance_id
      if sandboxed && parent_instance_id
        parent = @storage.get_instance(parent_instance_id)
        if parent && parent[:sandboxed]
          raise SandboxedError, 'sandboxed workflows cannot use the sandboxed spawn option'
        end
      end

      serialized_input = @replay_engine.create_workflow_instance(
        workflow_class,
        instance_id: instance_id,
        sandboxed: sandboxed,
        parent_instance_id: parent_instance_id,
        **input
      )
      [instance_id, -> { @replay_engine.run_new_workflow(instance_id, workflow_class, serialized_input) }]
    end

    # Resume a workflow
    # @param instance_id [String] Instance ID
    # @param lock_id [String, nil] Lock identity already held via a batch claim
    def resume_workflow(instance_id, lock_id: nil)
      @replay_engine.resume_workflow(instance_id, lock_id: lock_id)
    rescue WaitForTimerSignal, WaitForChannelSignal
      # Workflow still suspended
      nil
    end

    # Get workflow result
    # @param instance_id [String] Instance ID
    # @return [Hash] Status and output
    def get_result(instance_id)
      instance = @storage.get_instance(instance_id)
      raise WorkflowNotFoundError, instance_id unless instance

      {
        status: instance[:status],
        output: instance[:output_data],
        error: instance[:status] == Status::FAILED ? 'Workflow failed' : nil
      }
    end

    # Get workflow result with typed output deserialization
    # @param instance_id [String] Instance ID
    # @param workflow_class [Class] Workflow class with output type definition
    # @return [Object, nil] Typed output or nil if no output
    # @raise [WorkflowNotFoundError] If instance not found
    def get_typed_result(instance_id, workflow_class)
      result = get_result(instance_id)
      return nil unless result[:output]

      workflow_class.deserialize_output(result[:output])
    end

    # Get workflow status
    # @param instance_id [String] Instance ID
    # @return [String] Status
    def get_status(instance_id)
      instance = @storage.get_instance(instance_id)
      raise WorkflowNotFoundError, instance_id unless instance

      instance[:status]
    end

    # Cancel a workflow. The app-level cancel is synchronous: while the
    # instance is unlocked it takes the run lock, runs its registered
    # compensations, and only then commits the terminal cancellation. A run
    # holding the lock cannot be cancelled yet.
    # @param instance_id [String] Instance ID
    # @param reason [String, nil] Cancellation reason
    # @return [Boolean] true when this call cancelled the instance
    def cancel_workflow(instance_id, reason: nil) # rubocop:disable Lint/UnusedMethodArgument
      instance = @storage.get_instance(instance_id)
      raise WorkflowNotFoundError, instance_id unless instance
      return false if Status::TERMINAL.include?(instance[:status])
      raise WorkflowNotCancellableError.new(instance_id, instance[:status]) if instance[:status] == Status::COMPENSATING
      unless Status::CANCELLABLE.include?(instance[:status])
        raise WorkflowNotCancellableError.new(instance_id, instance[:status])
      end

      lock_id = "#{@worker_id}#cancel-#{SecureRandom.hex(8)}"
      raise WorkflowLockedError, instance_id unless @storage.try_acquire_lock(instance_id, lock_id)

      cancelled = false
      begin
        # CANCELLABLE includes recurred. A recurred iteration has no
        # compensation rows, so this is normally just the terminal write.
        @replay_engine.execute_compensations_from_db(instance_id, lock_id)
        @storage.clear_compensations(instance_id)
        cancelled = @storage.cancel_instance(instance_id)
      ensure
        @storage.release_lock(instance_id, lock_id)
      end
      after_instance_run(instance_id) if cancelled
      cancelled
    end

    # List workflow instances
    # @param limit [Integer] Maximum number of results
    # @param offset [Integer] Offset for pagination
    # @param status [String, nil] Filter by status
    # @param workflow_name [String, nil] Filter by workflow name
    # @return [Array<Hash>] List of instances
    def list_workflows(limit: 100, offset: 0, status: nil, workflow_name: nil)
      @storage.list_instances(
        limit: limit,
        offset: offset,
        status_filter: status,
        workflow_name: workflow_name
      )
    end

    # Send an event to waiting workflows
    # @param event_type [String] Event type (channel name)
    # @param data [Object] Event data
    # @param metadata [Hash, nil] Optional metadata
    # @param target_instance_id [String, nil] If set, the event is for this instance only (Point-to-Point):
    #   it is stored on the instance's direct channel "{type}:{instance}", where wait_event in that
    #   instance (or a direct receive) reads it
    # Raises when the message cannot be stored. A delivery that fails after
    # that is logged, not raised: the message stays pending on its channel,
    # and the worker delivers it.
    def send_event(event_type, data, metadata: nil, target_instance_id: nil)
      full_metadata = (metadata || {}).merge(
        source_service: @service_name,
        published_at: Time.now.iso8601
      )

      # Publish message to channel for persistence. An event for one
      # instance is stored on that instance's direct channel
      # "{type}:{instance}" (SEMANTICS §3c): no other instance receives it,
      # and wait_event in the target reads it.
      channel = target_instance_id ? "#{event_type}:#{target_instance_id}" : event_type
      message_id = @storage.publish_message(
        channel: channel,
        data: data,
        metadata: full_metadata
      )

      # Deliver to subscribers. Broadcast: the CHANNEL_MESSAGE NOTIFY sent by
      # publish_message wakes the worker's delivery loop.
      # Point-to-Point: deliver only to specific instance
      deliver_to_instance(target_instance_id, event_type, channel, message_id) if target_instance_id

      # Call hook
      hooks&.on_event_sent&.call(event_type, @service_name, data)
    end

    # Send a message to an instance's direct channel from outside workflow
    # code (SEMANTICS §3e). Returns once the message is stored.
    # @return [String] Message ID
    def send_to_workflow(instance_id, channel, data, metadata: nil, capability_token: nil)
      ExternalMessages.send_to_workflow(self, instance_id, channel, data,
                                        metadata: metadata, capability_token: capability_token)
    end

    # Publish a message on a channel from outside workflow code
    # (SEMANTICS §3e). Returns once the message is stored.
    # @return [String] Message ID
    def publish_to_channel(channel, data, metadata: nil, capability_token: nil)
      ExternalMessages.publish_to_channel(self, channel, data,
                                          metadata: metadata, capability_token: capability_token)
    end

    # Send a request to an instance and wait for its durable answer
    # (SEMANTICS §3f).
    def request(instance_id, name, data, request_id: nil, timeout: nil)
      Requests.request(self, instance_id, name, data, request_id: request_id, timeout: timeout)
    end

    # Read a value the instance published with set_value (SEMANTICS §8).
    def get_value(instance_id, key, default = nil)
      Values.get(self, instance_id, key, default)
    end

    # Create a schedule. Raises ScheduleExistsError when its id is held by a
    # live schedule; a name left by an ended schedule is taken over.
    def create_schedule(schedule)
      Schedules.create(self, schedule)
    end

    # Replace a schedule definition. Synchronous: the answer returns after
    # the schedule recurred into the updated state.
    def update_schedule(schedule, timeout: nil)
      Schedules.update(self, schedule, timeout: timeout)
    end

    # Pause a schedule. A waiting buffered fire is dropped as skipped.
    def pause_schedule(id, note: '', timeout: nil)
      Schedules.pause(self, id, note: note, timeout: timeout)
    end

    # Resume a schedule; firing resumes from the moment of the resume.
    def resume_schedule(id, note: '', timeout: nil)
      Schedules.resume(self, id, note: note, timeout: timeout)
    end

    # Start a run now, whatever overlap or pause state the schedule has.
    def trigger_schedule(id, timeout: nil)
      Schedules.trigger(self, id, timeout: timeout)
    end

    # Delete the schedule instance. Runs it already started keep running.
    def delete_schedule(id)
      Schedules.delete(self, id)
    end

    # Describe one live schedule.
    def describe_schedule(id)
      Schedules.describe(self, id)
    end

    # List live schedules ordered by id.
    def list_schedules
      Schedules.list(self)
    end

    # Get registered workflows
    def registered_workflows
      @registered_workflows.dup
    end

    # Access the notify listener
    attr_reader :notify_listener

    # Wake this process's resumption loop after an instance was created or
    # made runnable. Harmless before start.
    def wake_resumption
      @worker&.resume_wake_event&.signal
    end

    # Wake this process's message-delivery loop after a message was stored.
    def wake_message_delivery
      @worker&.message_wake_event&.signal
    end

    # Post-run handling, outside the run lock. It restarts a recur at once,
    # emits the DOWNs of a terminated instance, wakes their watchers, and
    # cancels the linked children the ended parent still has. Errors are
    # logged: the leader sweep retries anything this pass could not do.
    def after_instance_run(instance_id)
      instance = @storage.get_instance(instance_id)
      return unless instance

      if instance[:status] == Status::RECURRED
        # Only the built-in schedule workflow must start its next iteration at
        # once, because its control answers are published at the start of that
        # iteration. Other recurrences keep being picked up by the resumable
        # sweep as before: their 'recurred' boundary stays observable until the
        # next iteration actually starts.
        restart_recurred_instance(instance_id) if instance[:workflow_name] == Schedules::WORKFLOW_NAME
        return
      end
      return unless Status::TERMINAL.include?(instance[:status])

      down_messages = @storage.emit_actor_down_for_target(instance_id)
      down_messages.each do |message|
        wake_waiting_subscribers(message[:channel], message[:message_id])
      rescue StandardError => e
        warn "[Shikibu::App] Error waking DOWN watcher of #{instance_id}: #{e.class}: #{e.message}"
      end
      cancel_linked_targets(instance_id)
    rescue StandardError => e
      warn "[Shikibu::App] Post-run handling for #{instance_id} failed: #{e.class}: #{e.message}"
    end

    # Cancel every cancellable linked child of an ended parent. A child
    # whose own run holds the lock is retried in the background; the leader
    # sweep remains the backstop.
    def cancel_linked_targets(watcher_instance_id)
      @storage.list_linked_targets(watcher_instance_id, limit: 100).each do |link|
        cancel_linked_target(link[:target_instance_id], retry_locked: true)
      end
    end

    # One linked-target cancellation, also used by the leader backstop. The
    # target disappearing or ending is success for this purpose; a
    # compensation in progress is not cancellable (SEMANTICS §1).
    def cancel_linked_target(target_instance_id, retry_locked:)
      cancel_workflow(target_instance_id)
    rescue WorkflowLockedError
      retry_linked_cancel(target_instance_id) if retry_locked
      false
    rescue WorkflowNotFoundError, WorkflowNotCancellableError
      false
    rescue StandardError => e
      warn "[Shikibu::App] Error cancelling linked child #{target_instance_id}: #{e.class}: #{e.message}"
      false
    end

    private

    def validate_exclusive_worker_id!(worker_id)
      return if worker_id.nil?
      raise ArgumentError, 'exclusive_worker_id must be a String' unless worker_id.is_a?(String)
      raise ArgumentError, 'exclusive_worker_id cannot be empty' if worker_id.empty?
      return unless worker_id.include?('#')

      raise ArgumentError, "exclusive_worker_id must not contain '#'"
    end

    def release_exclusive_worker_locks
      released = @storage.release_locks_of_worker(@worker_id, system_locks: ['shikibu_leader'])
      return unless released.positive?

      warn "[Shikibu::App] INFO: Released #{released} workflow instance lock(s) for exclusive worker #{@worker_id}"
    end

    def wait_for_runs_to_finish(timeout)
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
      @run_admission_mutex.synchronize do
        while @runs_in_progress.positive?
          remaining = deadline - Process.clock_gettime(Process::CLOCK_MONOTONIC)
          return false if remaining <= 0

          @runs_empty.wait(@run_admission_mutex, remaining)
        end
        true
      end
    end

    # A recurred iteration must start at once: schedule-control answers are
    # published at the start of that next iteration. Take a fresh lock, mark
    # the same instance running, release it, and let the resumption loop
    # claim it. The run does not recurse in place.
    def restart_recurred_instance(instance_id)
      lock_id = "#{@worker_id}#restart-#{SecureRandom.hex(8)}"
      return false unless @storage.try_acquire_lock(instance_id, lock_id)

      begin
        @storage.update_instance_status(instance_id, Status::RUNNING, lock_id: lock_id)
      ensure
        @storage.release_lock(instance_id, lock_id)
      end
      wake_resumption
      true
    end

    # retryLinkedCancel: 50ms, doubling to 1s, for at most 30s. Shutdown
    # stops the retry; the child ending or becoming uncancellable stops it too.
    def retry_linked_cancel(instance_id)
      @linked_cancel_threads_mutex.synchronize do
        return if @linked_cancel_retry_ids.include?(instance_id)

        @linked_cancel_retry_ids << instance_id
        thread = Thread.new do
          delay = 0.05
          deadline = Time.now + 30
          while !@linked_cancel_shutdown && Time.now + delay <= deadline
            sleep delay
            break if @linked_cancel_shutdown

            instance = @storage.get_instance(instance_id)
            break if instance.nil? || Status::TERMINAL.include?(instance[:status])

            begin
              break if cancel_workflow(instance_id)
            rescue WorkflowLockedError
              delay = [delay * 2, 1].min
            rescue WorkflowNotFoundError, WorkflowNotCancellableError
              break
            rescue StandardError => e
              warn "[Shikibu::App] Linked-cancel retry for #{instance_id} failed: #{e.class}: #{e.message}"
              break
            end
          end
        ensure
          @linked_cancel_threads_mutex.synchronize do
            @linked_cancel_retry_ids.delete(instance_id)
            @linked_cancel_threads.delete(Thread.current)
          end
        end
        @linked_cancel_threads << thread
        thread
      end
    end

    # Wake the subscribers waiting on a channel after an application-level
    # publish commits, as a publish from workflow code does, and this
    # process's resumption loop when one of them was delivered to (its next
    # poll can be a minute away on an idle worker; NOTIFY wakes it on
    # PostgreSQL only).
    def wake_waiting_subscribers(channel, message_id)
      delivered = Channels.send(:wake_waiting_subscribers, storage, channel, message_id, worker_id: @worker_id)
      wake_resumption if delivered
      delivered
    end

    # Deliver a targeted event on the target's direct channel. A target that
    # waits on the event type alone (a wait_event that began before targeted
    # events were stored there) is returned to running instead, and its next
    # wait_event reads the event.
    def deliver_to_instance(instance_id, event_type, channel, message_id)
      delivered = @storage.deliver_channel_message(
        instance_id: instance_id,
        channel: channel,
        message_id: message_id,
        worker_id: @worker_id
      )
      resumed = delivered || @storage.resume_wait_on_channel_alone(instance_id: instance_id, channel: event_type,
                                                                   worker_id: @worker_id)
      wake_resumption if resumed
      delivered
    rescue StandardError => e
      warn "[Shikibu::App] Error delivering message #{message_id} of #{channel} to #{instance_id}: " \
           "#{e.class}: #{e.message}"
      nil
    end

    def should_enable_listen_notify?
      return @use_listen_notify unless @use_listen_notify.nil?

      # Auto-detect: enable for PostgreSQL
      @database_url.start_with?('postgres')
    end

    def setup_notify_listener
      @notify_listener = Notify.create_listener(@database_url)
      @storage.notify_enabled = true
    end

    def register_notify_handlers
      # Handle workflow_resumable notifications
      @notify_listener.subscribe(Notify::Channel::WORKFLOW_RESUMABLE) do |_payload|
        handle_workflow_resumable_notify
      end

      # Handle channel_message notifications
      @notify_listener.subscribe(Notify::Channel::CHANNEL_MESSAGE) do |_payload|
        handle_channel_message_notify
      end

      # Handle outbox_pending notifications (only if outbox is enabled)
      return unless @outbox_enabled

      @notify_listener.subscribe(Notify::Channel::OUTBOX_PENDING) do |_payload|
        handle_outbox_pending_notify
      end
    end

    def handle_workflow_resumable_notify
      # Wake the resumption loop
      @worker&.resume_wake_event&.signal
    end

    def handle_channel_message_notify
      # Wake the message delivery loop
      @worker&.message_wake_event&.signal
    end

    def handle_outbox_pending_notify
      # Wake the outbox relayer
      @worker&.outbox_wake_event&.signal
    end
  end
end
