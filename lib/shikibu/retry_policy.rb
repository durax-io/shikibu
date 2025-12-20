# frozen_string_literal: true

module Shikibu
  # Configuration for retry behavior on activity failures
  class RetryPolicy
    attr_reader :max_attempts, :base_delay, :max_delay, :backoff_coefficient,
                :max_duration, :retryable_errors, :non_retryable_errors

    # @param max_attempts [Integer, nil] Maximum number of attempts (nil = infinite)
    # @param base_delay [Float] Initial delay between retries in seconds
    # @param max_delay [Float] Maximum delay between retries in seconds
    # @param backoff_coefficient [Float] Multiplier for exponential backoff
    # @param max_duration [Float, nil] Maximum total duration for all retries in seconds
    # @param retryable_errors [Array<Class>] Error classes that should be retried
    # @param non_retryable_errors [Array<Class>] Error classes that should not be retried
    def initialize(
      max_attempts: 5,
      base_delay: 1.0,
      max_delay: 60.0,
      backoff_coefficient: 2.0,
      max_duration: 300.0,
      retryable_errors: [StandardError],
      non_retryable_errors: []
    )
      @max_attempts = max_attempts
      @base_delay = base_delay.to_f
      @max_delay = max_delay.to_f
      @backoff_coefficient = backoff_coefficient.to_f
      @max_duration = max_duration&.to_f
      @retryable_errors = Array(retryable_errors)
      @non_retryable_errors = Array(non_retryable_errors)
    end

    # Check if an error should be retried
    # @param error [Exception] The error to check
    # @return [Boolean]
    def retryable?(error)
      # TerminalError is never retried
      return false if error.is_a?(TerminalError)

      # Non-retryable errors take precedence
      return false if @non_retryable_errors.any? { |klass| error.is_a?(klass) }

      # Check if error matches retryable classes
      @retryable_errors.any? { |klass| error.is_a?(klass) }
    end

    # Check if we should continue retrying
    # @param attempt [Integer] Current attempt number (1-based)
    # @param started_at [Time] When retries started
    # @return [Boolean]
    def should_retry?(attempt, started_at = nil)
      return false if @max_attempts && attempt >= @max_attempts

      if @max_duration && started_at
        elapsed = Time.now - started_at
        return false if elapsed >= @max_duration
      end

      true
    end

    # Calculate delay for a given attempt
    # @param attempt [Integer] Current attempt number (1-based)
    # @return [Float] Delay in seconds
    def delay_for(attempt)
      delay = @base_delay * (@backoff_coefficient**(attempt - 1))
      [delay, @max_delay].min
    end

    # Default retry policy
    def self.default
      @default ||= new
    end

    # No retry policy (single attempt)
    def self.none
      @none ||= new(max_attempts: 1)
    end
  end
end
