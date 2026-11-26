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

  # Raised when a fenced write detects the lock epoch is no longer held
  class LockLostError < Error
    def initialize(instance_id)
      super("Lock lost for instance #{instance_id}")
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
    attr_reader :channel, :mode, :timeout_at, :activity_id

    def initialize(channel:, mode:, timeout_at: nil, activity_id: nil)
      @channel = channel
      @mode = mode
      @timeout_at = timeout_at
      @activity_id = activity_id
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

  # Task ID does not exist.
  class TaskNotFoundError < Error; end
end
