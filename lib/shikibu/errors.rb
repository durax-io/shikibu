# frozen_string_literal: true

module Shikibu
  # Base error class for all Shikibu errors
  class Error < StandardError; end

  # Raised when a workflow is cancelled
  class WorkflowCancelledError < Error
    attr_reader :instance_id

    def initialize(instance_id, message = nil)
      @instance_id = instance_id
      super(message || "Workflow #{instance_id} was cancelled")
    end
  end

  # Raised when an error should not be retried (terminal failure)
  class TerminalError < Error
    attr_reader :cause

    def initialize(message, cause: nil)
      @cause = cause
      super(message)
    end
  end

  # Raised when all retry attempts have been exhausted
  class RetryExhaustedError < Error
    attr_reader :attempts, :last_error

    def initialize(message, attempts:, last_error: nil)
      @attempts = attempts
      @last_error = last_error
      super(message)
    end
  end

  # Raised when waiting for an event times out
  class EventTimeoutError < Error
    attr_reader :event_type, :timeout

    def initialize(event_type, timeout)
      @event_type = event_type
      @timeout = timeout
      super("Timeout waiting for event '#{event_type}' after #{timeout} seconds")
    end
  end

  # Raised when a channel message receive times out
  class MessageTimeoutError < Error
    attr_reader :channel, :timeout

    def initialize(channel, timeout)
      @channel = channel
      @timeout = timeout
      super("Timeout waiting for message on channel '#{channel}' after #{timeout} seconds")
    end
  end

  # Raised when subscribing with a different mode than the channel's established mode
  class ChannelModeConflictError < Error
    attr_reader :channel, :existing_mode, :requested_mode

    def initialize(channel, existing_mode, requested_mode)
      @channel = channel
      @existing_mode = existing_mode
      @requested_mode = requested_mode
      super("Channel '#{channel}' is already configured as '#{existing_mode}' mode. " \
            "Cannot subscribe with '#{requested_mode}' mode.")
    end
  end

  # Raised when a sandboxed workflow attempts a forbidden operation
  class SandboxedError < Error; end

  # Raised when an infrastructure error aborts the current run. This is
  # deliberately outside StandardError so ordinary workflow rescue clauses
  # cannot swallow it.
  class RunAbortedError < Exception # rubocop:disable Lint/InheritException -- rescue StandardError must not catch it
  end

  # The worker is shutting down, so a run must not begin new work. A run
  # aborted for this reason carries this error as the RunAbortedError cause.
  class WorkerStoppingError < Error; end

  # Raised when a fenced write detects the lock epoch is no longer held
  class LockLostError < Error
    def initialize(instance_id, message = nil)
      super(message || "Lock lost for instance #{instance_id}")
    end
  end

  # Raised when a fenced status write finds the instance already terminated
  # (e.g. cancelled while this run held the lock). Terminal statuses are
  # absorbing; like a lost lock, the run stops without further writes.
  class InstanceTerminatedError < LockLostError
    def initialize(instance_id)
      super(instance_id, "Instance #{instance_id} already terminated")
    end
  end

  # Raised when a lock cannot be acquired
  class LockNotAcquiredError < Error
    attr_reader :instance_id

    def initialize(instance_id)
      @instance_id = instance_id
      super("Could not acquire lock for workflow #{instance_id}")
    end
  end

  # Raised when a workflow is not found
  class WorkflowNotFoundError < Error
    attr_reader :instance_id

    def initialize(instance_id)
      @instance_id = instance_id
      super("Workflow #{instance_id} not found")
    end
  end

  # Raised when a workflow definition is not registered
  class WorkflowNotRegisteredError < Error
    attr_reader :workflow_name

    def initialize(workflow_name)
      @workflow_name = workflow_name
      super("Workflow '#{workflow_name}' is not registered")
    end
  end

  # Internal signal for workflow suspension (waiting for timer)
  class WaitForTimerSignal < Error
    attr_reader :timer_id, :expires_at, :activity_id

    def initialize(timer_id:, expires_at:, activity_id: nil)
      @timer_id = timer_id
      @expires_at = expires_at
      @activity_id = activity_id
      super("Waiting for timer #{timer_id}")
    end
  end

  # Internal signal for workflow suspension (waiting for channel message)
  class WaitForChannelSignal < Error
    attr_reader :channel, :mode, :timeout_at, :activity_id, :also_channels

    # also_channels: further [channel, mode] pairs the same receive waits on
    # (wait_event also waits on the instance's own direct channel, where the
    # events targeted at it are stored)
    def initialize(channel:, mode:, timeout_at: nil, activity_id: nil, also_channels: [])
      @channel = channel
      @mode = mode
      @timeout_at = timeout_at
      @activity_id = activity_id
      @also_channels = also_channels
      super("Waiting for message on channel #{channel}")
    end
  end

  # Internal signal for workflow recurrence (tail recursion)
  class RecurSignal < Error
    attr_reader :new_input

    def initialize(new_input)
      @new_input = new_input
      super('Workflow recurrence requested')
    end
  end
end

module Shikibu
  # Optimistic-concurrency conflict on the shared actor filesystem.
  class FSConflictError < Error; end

  # Permission denied on the shared actor filesystem.
  class ChannelPermissionError < StandardError; end

  class FSForbiddenError < Error; end

  # FS operation attempted outside an activity body or during replay.
  class FSOutsideActivityError < Error; end

  # Task state transition lost the race (already claimed/completed).
  class TaskConflictError < Error; end

  # Actor name already bound to another instance.
  class ActorNameTakenError < Error; end

  # Task ID does not exist.
  class TaskNotFoundError < Error; end

  # The caller does not own the object it tried to change.
  class NotOwnerError < Error; end

  # A channel-read cursor no longer names an existing message.
  class CursorNotFoundError < Error; end

  # A direct send or request targets an instance that already completed.
  class WorkflowAlreadyCompletedError < Error
    attr_reader :instance_id

    def initialize(instance_id)
      @instance_id = instance_id
      super("Workflow #{instance_id} already completed")
    end
  end

  # A direct send or request targets an instance that already failed.
  class WorkflowAlreadyFailedError < Error
    attr_reader :instance_id

    def initialize(instance_id)
      @instance_id = instance_id
      super("Workflow #{instance_id} already failed")
    end
  end

  # A direct send or request targets an instance that was cancelled.
  class WorkflowAlreadyCancelledError < Error
    attr_reader :instance_id

    def initialize(instance_id)
      @instance_id = instance_id
      super("Workflow #{instance_id} already cancelled")
    end
  end

  # A workflow rejected a request; carries the rejection reason.
  class RequestRejectedError < Error
    attr_reader :instance_id, :name, :request_id, :reason

    def initialize(instance_id, name, request_id, reason)
      @instance_id = instance_id
      @name = name
      @request_id = request_id
      @reason = reason
      super("request #{request_id.inspect} to instance #{instance_id} under #{name.inspect} rejected: #{reason}")
    end
  end

  # The instance ended without answering a request; carries its status.
  class RequestUnansweredError < Error
    attr_reader :instance_id, :name, :request_id, :status

    def initialize(instance_id, name, request_id, status)
      @instance_id = instance_id
      @name = name
      @request_id = request_id
      @status = status
      super("request #{request_id.inspect} to instance #{instance_id} under #{name.inspect} unanswered: " \
            "instance ended with status #{status}")
    end
  end

  # An instance id that a recorded step would create exists already.
  class InstanceExistsError < Error
    attr_reader :instance_id

    def initialize(instance_id_or_message = nil)
      if instance_id_or_message.is_a?(String) && instance_id_or_message.include?(' ')
        @instance_id = nil
        super
      else
        @instance_id = instance_id_or_message
        message = if instance_id_or_message
                    "Workflow instance #{instance_id_or_message} already exists"
                  else
                    'Workflow instance already exists'
                  end
        super(message)
      end
    end
  end

  # A cancellation found the instance's run lock held.
  class WorkflowLockedError < Error
    attr_reader :instance_id

    def initialize(instance_id)
      @instance_id = instance_id
      super("Workflow #{instance_id} is locked by a running worker")
    end
  end

  # A cancellation found an instance that cannot be cancelled.
  class WorkflowNotCancellableError < Error
    attr_reader :instance_id, :status

    def initialize(instance_id, status)
      @instance_id = instance_id
      @status = status
      super("Workflow #{instance_id} is not cancellable in status #{status}")
    end
  end

  # A child workflow ended without completing.
  class ChildWorkflowError < Error
    attr_reader :instance_id, :status, :message

    def initialize(instance_id:, status:, message: nil)
      @instance_id = instance_id
      @status = status
      @message = message
      text = "child workflow #{instance_id} #{status}"
      text += ": #{message}" if message && !message.empty?
      super(text)
    end
  end

  # A child workflow failed.
  class ChildWorkflowFailedError < ChildWorkflowError; end

  # A child workflow was cancelled.
  class ChildWorkflowCancelledError < ChildWorkflowError; end

  # A schedule id belongs to a live schedule already.
  class ScheduleExistsError < Error
    attr_reader :schedule_id

    def initialize(schedule_id)
      @schedule_id = schedule_id
      super("Schedule #{schedule_id} already exists")
    end
  end

  # A schedule does not exist or its instance has ended.
  class ScheduleNotFoundError < Error
    attr_reader :schedule_id

    def initialize(schedule_id)
      @schedule_id = schedule_id
      super("Schedule #{schedule_id} not found")
    end
  end

  # Kernel argument validation failed before storage was touched.
  class InvalidArgumentError < ArgumentError; end
end
