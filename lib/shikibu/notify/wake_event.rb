# frozen_string_literal: true

module Shikibu
  module Notify
    # Thread-safe wake event for interrupting sleep with NOTIFY signals
    # Uses ConditionVariable for efficient signaling between threads
    class WakeEvent
      def initialize
        @mutex = Mutex.new
        @condition = ConditionVariable.new
        @signaled = false
      end

      # Signal the wake event (non-blocking)
      # Wakes up any thread waiting on this event
      def signal
        @mutex.synchronize do
          @signaled = true
          @condition.signal
        end
      end

      # Wait for signal with timeout
      # @param timeout_seconds [Numeric] Maximum time to wait in seconds
      # @return [Boolean] true if signaled, false if timeout
      def wait(timeout_seconds)
        @mutex.synchronize do
          if @signaled
            @signaled = false
            return true
          end

          @condition.wait(@mutex, timeout_seconds)

          if @signaled
            @signaled = false
            true
          else
            false
          end
        end
      end

      # Clear any pending signal without waiting
      def clear
        @mutex.synchronize { @signaled = false }
      end

      # Check if there is a pending signal
      # @return [Boolean] true if signaled
      def signaled?
        @mutex.synchronize { @signaled }
      end
    end
  end
end
