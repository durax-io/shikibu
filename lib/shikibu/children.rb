# frozen_string_literal: true

# Shikibu namespace.
module Shikibu
  # Child workflows (SEMANTICS §7a). start_child is a recorded effect step:
  # it creates the child and the parent's monitor on it in one transaction.
  # The monitor's logical channel selects the end-of-parent behavior —
  # shikibu.link.<child> cancels the child, shikibu.watch.<child> detaches it.
  module Children
    LINK_PREFIX = 'shikibu.link.'
    WATCH_PREFIX = 'shikibu.watch.'

    # A handle returned by Workflow#start_child. It holds the workflow
    # context the way wave-1 request objects do, so result takes no argument.
    class ChildWorkflow
      attr_reader :instance_id, :channel, :workflow_class

      def initialize(ctx:, instance_id:, channel:, workflow_class: nil)
        @ctx = ctx
        @instance_id = instance_id
        @channel = channel
        @workflow_class = workflow_class
        @done = false
        @output = nil
        @error = nil
      end

      # Wait for the child, then read its outcome in a recorded step.
      # Completed returns the output; failed and cancelled raise the matching
      # ChildWorkflowError subclass. Calling result again in the same run
      # returns the first outcome without adding steps.
      def result
        if @done
          raise @error if @error

          return @output
        end

        physical_channel = "#{@channel}:#{@ctx.instance_id}"
        @ctx.subscribe(@channel, mode: :direct)
        @ctx.receive(@channel, mode: :direct)
        # Channels.subscribe(direct) stores the physical name, so the direct
        # unsubscribe must use it as well.
        @ctx.storage.unsubscribe_from_channel(instance_id: @ctx.instance_id, channel: physical_channel)
        @ctx.direct_subscriptions.delete(@channel)

        outcome = @ctx.with_durable_wait_registration do
          @ctx.step('shikibu.child_result') do
            Children.read_child_outcome(@ctx, @instance_id)
          end
        end
        @output, @error = Children.decode_child_outcome(@instance_id, outcome, @workflow_class)
        @done = true
        raise @error if @error

        @output
      end
    end

    module_function

    # Start workflow_class_or_name as a child of ctx's instance. The caller's
    # child id colliding with any existing instance is the recorded kernel
    # error instance_exists.
    def start(ctx, workflow_class_or_name, input = nil, instance_id: nil, detached: false)
      workflow_class = resolve_workflow!(workflow_class_or_name)
      prefix = detached ? WATCH_PREFIX : LINK_PREFIX
      child_id = ctx.step('shikibu.start_child') do
        start_child_effect(ctx, workflow_class, input, instance_id, detached)
      end
      ChildWorkflow.new(ctx: ctx, instance_id: child_id, channel: "#{prefix}#{child_id}",
                        workflow_class: workflow_class)
    end

    def execute(ctx, workflow_class_or_name, input = nil, instance_id: nil, detached: false)
      start(ctx, workflow_class_or_name, input, instance_id: instance_id, detached: detached).result
    end

    def resolve_workflow!(workflow_class_or_name)
      if workflow_class_or_name.is_a?(Class) && workflow_class_or_name <= Shikibu::Workflow
        return workflow_class_or_name
      end

      name = workflow_class_or_name.to_s
      workflow_class = Shikibu.get_workflow(name)
      raise WorkflowNotRegisteredError, name unless workflow_class

      workflow_class
    end

    # The effect shared by start_child and schedule.start_run. It runs inside
    # the surrounding step transaction. instance_data is a hash with the row
    # fields; parent_instance_id is semantic metadata for runtimes whose
    # schema carries it (this schema generation has no such column).
    def create_watched_instance(ctx, instance_data, down_channel)
      begin
        ctx.storage.db.transaction(savepoint: true) do
          ctx.storage.create_instance(**instance_data)
        end
      rescue Sequel::UniqueConstraintViolation
        raise InstanceExistsError, instance_data[:instance_id]
      end

      ctx.storage.monitor_actor(ctx.instance_id, instance_data[:instance_id], down_channel)
      ctx.storage.after_commit do
        ctx.app&.wake_resumption
      end
      instance_data[:instance_id]
    end

    def start_child_effect(ctx, workflow_class, input, requested_instance_id, detached)
      child_id = requested_instance_id.nil? || requested_instance_id.empty? ? SecureRandom.uuid : requested_instance_id
      raise InstanceExistsError, child_id if ctx.storage.get_instance(child_id)

      serialized_input = input.nil? ? {} : workflow_class.serialize_input(input)
      ctx.storage.save_workflow_definition(
        workflow_name: workflow_class.workflow_name,
        source_hash: workflow_class.source_hash,
        source_code: workflow_class.source_code
      )
      prefix = detached ? WATCH_PREFIX : LINK_PREFIX
      down_channel = "#{prefix}#{child_id}:#{ctx.instance_id}"
      create_watched_instance(
        ctx,
        {
          instance_id: child_id,
          workflow_name: workflow_class.workflow_name,
          source_hash: workflow_class.source_hash,
          owner_service: 'child',
          input_data: serialized_input,
          status: Status::RUNNING,
          sandboxed: false, # inherited from the parent by create_instance
          parent_instance_id: ctx.instance_id,
          framework: FRAMEWORK
        },
        down_channel
      )
    end

    # Read the ended child row for the shikibu.child_result step.
    def read_child_outcome(ctx, child_id)
      instance = ctx.storage.get_instance(child_id)
      raise InvalidArgumentError, "child instance #{child_id} not found" unless instance

      outcome = { status: instance[:status] }
      outcome[:output] = instance[:output_data] unless instance[:output_data].nil?
      outcome[:message] = workflow_error_from_history(ctx.storage, child_id) if instance[:status] == Status::FAILED
      outcome
    end

    def workflow_error_from_history(storage, child_id)
      event = storage.get_history(child_id).reverse.find { |row| row[:event_type] == EventType::WORKFLOW_FAILED }
      event&.dig(:data, :error_message).to_s
    end

    def decode_child_outcome(child_id, outcome, workflow_class = nil)
      status = (outcome[:status] || outcome['status']).to_s
      if status == Status::COMPLETED
        output = outcome.key?(:output) ? outcome[:output] : outcome['output']
        output = workflow_class.deserialize_output(output) if workflow_class&.typed_output?
        return [output, nil]
      end

      message = outcome[:message] || outcome['message']
      error_class = status == Status::CANCELLED ? ChildWorkflowCancelledError : ChildWorkflowFailedError
      [nil, error_class.new(instance_id: child_id, status: status, message: message)]
    end
  end

  # Public handle class named in the API.
  ChildWorkflow = Children::ChildWorkflow unless const_defined?(:ChildWorkflow)
end
