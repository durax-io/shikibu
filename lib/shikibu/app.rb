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
                :capability_key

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
    # @param capability_key [String, nil] Key deriving capability secrets (HMAC-SHA256), so issued
    #   tokens stay out of workflow history. Falls back to a non-empty ENV['DURAX_CAPABILITY_KEY'].
    #   Keep it the same on every worker while instances that issued capabilities are alive.
    def initialize(database_url:, service_name: 'shikibu', auto_migrate: false, hooks: nil,
                   use_listen_notify: nil, message_retention_days: 7,
                   outbox_enabled: false, broker_url: nil, outbox_poll_interval: 1.0,
                   outbox_max_retries: 3, outbox_max_age_hours: nil, capability_key: nil)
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
      @worker_id = Locking.generate_worker_id(service_name)
      @registered_workflows = {}
      @running = false
      @worker = nil
      @notify_listener = nil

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
        capability_key: @capability_key
      )
    end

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

      @running = true

      @worker = Worker.new(self)

      # Register the notification handlers before the listener connects: it
      # LISTENs on them while connecting, before its thread owns the
      # connection (a libpq connection must not be used from two threads).
      register_notify_handlers if @notify_listener
      @notify_listener&.start

      @worker.start
    end

    # Gracefully shutdown the application
    def shutdown
      return unless @running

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

    # Cancel a workflow
    # @param instance_id [String] Instance ID
    # @param reason [String, nil] Cancellation reason
    def cancel_workflow(instance_id, reason: nil) # rubocop:disable Lint/UnusedMethodArgument
      instance = @storage.get_instance(instance_id)
      raise WorkflowNotFoundError, instance_id unless instance

      # Atomically cancels only a non-terminal instance and drops its timers
      # and subscriptions so nothing can resume it afterwards.
      @storage.cancel_instance(instance_id)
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

    # Get registered workflows
    def registered_workflows
      @registered_workflows.dup
    end

    # Access the notify listener
    attr_reader :notify_listener

    private

    # Wake the subscribers waiting on a channel after an application-level
    # publish commits, as a publish from workflow code does.
    def wake_waiting_subscribers(channel, message_id)
      Channels.send(:wake_waiting_subscribers, storage, channel, message_id, worker_id: @worker_id)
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
      delivered || @storage.resume_wait_on_channel_alone(instance_id: instance_id, channel: event_type,
                                                         worker_id: @worker_id)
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
