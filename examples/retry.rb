# frozen_string_literal: true

# Example: Retry Policies
#
# This example shows:
# - Exponential backoff
# - Non-retryable errors
# - Custom retry policies
#
# Run with:
#   ruby examples/retry.rb

require_relative '../lib/shikibu'

# Custom error types
class RateLimitedError < StandardError; end
class BadRequestError < StandardError; end
class ServerError < StandardError; end

# Simulated flaky API
module FlakyAPI
  @attempt_count = 0

  def self.reset_attempts
    @attempt_count = 0
  end

  def self.call(endpoint)
    @attempt_count += 1
    puts "  [FlakyAPI] Calling #{endpoint} (attempt #{@attempt_count})"

    # Fail for first 2 attempts, then succeed
    if @attempt_count < 3
      puts "  [FlakyAPI] Connection timeout!"
      raise ServerError, 'connection timeout'
    end

    puts "  [FlakyAPI] Success!"
    { status: 200, data: 'OK' }
  end
end

# Simulated API that always returns bad request
module BadRequestAPI
  def self.call(endpoint)
    puts "  [BadRequestAPI] Calling #{endpoint}"
    puts "  [BadRequestAPI] Invalid parameters!"
    raise BadRequestError, 'invalid parameters'
  end
end

# Simulated rate-limited API
module RateLimitedAPI
  @call_count = 0

  def self.reset_calls
    @call_count = 0
  end

  def self.call(endpoint)
    @call_count += 1
    puts "  [RateLimitedAPI] Calling #{endpoint} (call #{@call_count})"

    # Rate limit for first 2 calls
    if @call_count < 3
      puts "  [RateLimitedAPI] Rate limited (429)!"
      raise RateLimitedError, 'too many requests'
    end

    puts "  [RateLimitedAPI] Success!"
    { status: 200, data: 'OK' }
  end
end

# Workflow with exponential backoff retry
class FlakyAPIWorkflow < Shikibu::Workflow
  workflow_name 'flaky_api_workflow'

  def execute(endpoint:)
    puts "[Workflow] Starting flaky API workflow for: #{endpoint}"

    FlakyAPI.reset_attempts

    # Exponential backoff: 0.1s, 0.2s, 0.4s, 0.8s...
    retry_policy = Shikibu::RetryPolicy.new(
      max_attempts: 5,
      base_delay: 0.1,
      max_delay: 2.0,
      backoff_coefficient: 2.0
    )

    result = activity :call_api, retry_policy: retry_policy do
      FlakyAPI.call(endpoint)
    end

    puts "[Workflow] Completed successfully!"

    {
      endpoint: endpoint,
      response: result,
      status: 'success'
    }
  end
end

# Workflow demonstrating non-retryable errors
class NonRetryableWorkflow < Shikibu::Workflow
  workflow_name 'non_retryable_workflow'

  def execute(endpoint:)
    puts "[Workflow] Starting non-retryable workflow for: #{endpoint}"

    # BadRequestError should not be retried
    retry_policy = Shikibu::RetryPolicy.new(
      max_attempts: 5,
      base_delay: 0.1,
      non_retryable_errors: [BadRequestError]
    )

    result = activity :call_api, retry_policy: retry_policy do
      BadRequestAPI.call(endpoint)
    end

    {
      endpoint: endpoint,
      response: result,
      status: 'success'
    }
  rescue BadRequestError => e
    puts "[Workflow] Failed immediately without retries (as expected)"
    {
      endpoint: endpoint,
      error: e.message,
      status: 'failed_immediately'
    }
  end
end

# Workflow with fixed interval retry (for rate limiting)
class RateLimitedWorkflow < Shikibu::Workflow
  workflow_name 'rate_limited_workflow'

  def execute(endpoint:)
    puts "[Workflow] Starting rate-limited workflow for: #{endpoint}"

    RateLimitedAPI.reset_calls

    # Fixed 1 second interval between retries
    retry_policy = Shikibu::RetryPolicy.new(
      max_attempts: 5,
      base_delay: 1.0,
      backoff_coefficient: 1.0  # No backoff = fixed interval
    )

    result = activity :call_api, retry_policy: retry_policy do
      RateLimitedAPI.call(endpoint)
    end

    puts "[Workflow] Completed successfully!"

    {
      endpoint: endpoint,
      response: result,
      status: 'success'
    }
  end
end

# Configure Shikibu
Shikibu.configure do |config|
  config.database_url = 'sqlite://examples/retry.db'
  config.auto_migrate = true
  config.service_name = 'retry-demo'
end

# Run the examples
puts '=' * 60
puts 'Retry Policy Example'
puts '=' * 60

# Example 1: Flaky API with exponential backoff
puts "\n--- Example 1: Flaky API (Exponential Backoff) ---"
begin
  instance_id = Shikibu.run(FlakyAPIWorkflow, endpoint: '/api/v1/flaky')
  result = Shikibu.result(instance_id)
  puts "Result: #{result[:output]}"
rescue StandardError => e
  puts "Error: #{e.message}"
end

# Example 2: Non-retryable error
puts "\n--- Example 2: Non-Retryable Error (Bad Request) ---"
begin
  instance_id = Shikibu.run(NonRetryableWorkflow, endpoint: '/api/v1/bad-request')
  result = Shikibu.result(instance_id)
  puts "Result: #{result[:output]}"
rescue StandardError => e
  puts "Error (expected): #{e.message}"
end

# Example 3: Rate-limited API with fixed interval
puts "\n--- Example 3: Rate-Limited API (Fixed Interval) ---"
begin
  instance_id = Shikibu.run(RateLimitedWorkflow, endpoint: '/api/v1/rate-limited')
  result = Shikibu.result(instance_id)
  puts "Result: #{result[:output]}"
rescue StandardError => e
  puts "Error: #{e.message}"
end

puts "\n" + '=' * 60
puts 'Retry Policy Examples Completed!'
puts '=' * 60
