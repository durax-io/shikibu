# frozen_string_literal: true

module Shikibu
  # PostgreSQL LISTEN/NOTIFY support for event-driven notifications.
  module Notify
    # Notification channel constants (shared with Python/Go frameworks)
    module Channel
      WORKFLOW_RESUMABLE = 'workflow_resumable'
      CHANNEL_MESSAGE = 'workflow_channel_message'
      OUTBOX_PENDING = 'workflow_outbox_pending'

      ALL = [WORKFLOW_RESUMABLE, CHANNEL_MESSAGE, OUTBOX_PENDING].freeze
    end

    # Base class defining the notify listener interface
    class NotifyListener
      def start; end
      def stop; end
      def subscribe(_channel, &_callback); end
      def unsubscribe(_channel); end
      def connected? = false
    end

    # No-op implementation for SQLite/MySQL
    # All methods are no-ops - polling-based updates only
    class NoopNotifyListener < NotifyListener
      def initialize
        @connected = false
      end

      def start
        @connected = true
      end

      def stop
        @connected = false
      end

      def subscribe(_channel, &_callback)
        # No-op: callbacks will never be called
      end

      def unsubscribe(_channel)
        # No-op
      end

      def connected?
        @connected
      end
    end

    class << self
      # Factory method to create appropriate listener based on database URL
      # @param database_url [String] Database connection URL
      # @return [NotifyListener] PostgresNotifyListener for PostgreSQL, NoopNotifyListener otherwise
      def create_listener(database_url)
        if database_url&.start_with?('postgres')
          require_relative 'pg_notify'
          PostgresNotifyListener.new(database_url)
        else
          NoopNotifyListener.new
        end
      end
    end
  end
end
