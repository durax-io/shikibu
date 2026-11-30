# frozen_string_literal: true

module Shikibu
  # Workflow instance status values (shared with Python/Go)
  module Status
    RUNNING = 'running'
    COMPLETED = 'completed'
    FAILED = 'failed'
    WAITING_FOR_EVENT = 'waiting_for_event'
    WAITING_FOR_TIMER = 'waiting_for_timer'
    WAITING_FOR_MESSAGE = 'waiting_for_message'
    COMPENSATING = 'compensating'
    CANCELLED = 'cancelled'
    RECURRED = 'recurred'

    ALL = [
      RUNNING,
      COMPLETED,
      FAILED,
      WAITING_FOR_EVENT,
      WAITING_FOR_TIMER,
      WAITING_FOR_MESSAGE,
      COMPENSATING,
      CANCELLED,
      RECURRED
    ].freeze

    # Final statuses: never left again (no flip back to running/waiting).
    # RECURRED is deliberately absent: it is the live boundary between iterations.
    TERMINAL = [COMPLETED, FAILED, CANCELLED].freeze

    # Statuses cancel_instance may move to cancelled. COMPENSATING is absent:
    # its compensations must run to the end.
    CANCELLABLE = [RUNNING, WAITING_FOR_EVENT, WAITING_FOR_TIMER, WAITING_FOR_MESSAGE, RECURRED].freeze
  end

  # History event types (shared with Python/Go)
  module EventType
    ACTIVITY_COMPLETED = 'ActivityCompleted'
    ACTIVITY_FAILED = 'ActivityFailed'
    EVENT_RECEIVED = 'EventReceived'
    TIMER_EXPIRED = 'TimerExpired'
    MESSAGE_TIMEOUT = 'MessageTimeout'
    CHANNEL_MESSAGE_RECEIVED = 'ChannelMessageReceived'
    COMPENSATION_EXECUTED = 'CompensationExecuted'
    COMPENSATION_FAILED = 'CompensationFailed'
    WORKFLOW_FAILED = 'WorkflowFailed'
    WORKFLOW_CANCELLED = 'WorkflowCancelled'
    PATCH_MARKER = 'PatchMarker'
  end

  # Channel subscription modes
  module ChannelMode
    BROADCAST = 'broadcast'
    COMPETING = 'competing'
    DIRECT = 'direct'

    ALL = [BROADCAST, COMPETING, DIRECT].freeze
  end

  # Data type indicators for storage
  module DataType
    JSON = 'json'
    BINARY = 'binary'
  end

  # Outbox event status
  module OutboxStatus
    PENDING = 'pending'
    PROCESSING = 'processing'
    PUBLISHED = 'published'
    FAILED = 'failed'
    INVALID = 'invalid'
    EXPIRED = 'expired'
  end

  # Framework identifier for cross-language support
  FRAMEWORK = 'ruby'
end
