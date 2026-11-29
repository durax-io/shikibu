# Automatic Retry

Shikibu provides configurable retry policies for activities to handle transient failures.

## Default Retry Policy

By default, activities use a simple retry policy:

```ruby
Shikibu::RetryPolicy.default
# max_attempts: 3
# initial_delay: 1.0 second
# backoff_multiplier: 2.0
# max_delay: 60.0 seconds
```

## Custom Retry Policy

Create a custom policy for specific needs:

```ruby
policy = Shikibu::RetryPolicy.new(
  max_attempts: 5,
  initial_delay: 0.5,
  max_delay: 30.0,
  backoff_multiplier: 2.0,
  max_elapsed_time: 300,  # 5 minutes total
  retryable_exceptions: [Net::HTTPError, Timeout::Error]
)

result = activity :call_api, retry_policy: policy do
  ExternalAPI.call
end
```

## Policy Options

| Option | Default | Description |
|--------|---------|-------------|
| `max_attempts` | 3 | Maximum number of retry attempts |
| `initial_delay` | 1.0 | Initial delay in seconds before first retry |
| `max_delay` | 60.0 | Maximum delay between retries |
| `backoff_multiplier` | 2.0 | Multiplier for exponential backoff |
| `max_elapsed_time` | nil | Maximum total time for all retries (seconds) |
| `retryable_exceptions` | `[StandardError]` | Exception classes to retry |

## Backoff Calculation

Delay between retries follows exponential backoff:

```
Attempt 1: fails -> wait initial_delay (1s)
Attempt 2: fails -> wait initial_delay * backoff_multiplier (2s)
Attempt 3: fails -> wait initial_delay * backoff_multiplier^2 (4s)
...
(capped at max_delay)
```

Example with default settings:

| Attempt | Delay Before |
|---------|--------------|
| 1 | - |
| 2 | 1s |
| 3 | 2s |
| 4 | 4s (if max_attempts > 3) |

## Retryable Exceptions

Specify which exceptions should trigger retries:

```ruby
# Retry only specific exceptions
policy = Shikibu::RetryPolicy.new(
  max_attempts: 5,
  retryable_exceptions: [
    Net::HTTPError,
    Timeout::Error,
    Errno::ECONNREFUSED
  ]
)

# Other exceptions will fail immediately
activity :api_call, retry_policy: policy do
  # Net::HTTPError -> retries
  # ArgumentError -> fails immediately
  ExternalAPI.call
end
```

## Time-Based Limits

Limit total retry duration:

```ruby
policy = Shikibu::RetryPolicy.new(
  max_attempts: 100,           # High limit
  max_elapsed_time: 600,       # But stop after 10 minutes total
  initial_delay: 1.0,
  backoff_multiplier: 1.5
)

activity :long_running, retry_policy: policy do
  # Will retry for up to 10 minutes
  SlowService.call
end
```

## No Retry

Disable retries for an activity:

```ruby
no_retry = Shikibu::RetryPolicy.new(max_attempts: 1)

activity :one_shot, retry_policy: no_retry do
  # Fails immediately on error, no retries
  CriticalOperation.execute
end
```

## Per-Activity Policies

Different activities can have different policies:

```ruby
def execute(order_id:)
  # Fast API - aggressive retries
  fast_policy = Shikibu::RetryPolicy.new(
    max_attempts: 5,
    initial_delay: 0.1,
    max_delay: 1.0
  )

  # Slow API - patient retries
  slow_policy = Shikibu::RetryPolicy.new(
    max_attempts: 3,
    initial_delay: 5.0,
    max_delay: 60.0
  )

  # No retry for critical operations
  no_retry = Shikibu::RetryPolicy.new(max_attempts: 1)

  result1 = activity :fast_call, retry_policy: fast_policy do
    FastAPI.call
  end

  result2 = activity :slow_call, retry_policy: slow_policy do
    SlowAPI.call
  end

  result3 = activity :critical, retry_policy: no_retry do
    BankingAPI.transfer(order_id)
  end
end
```

## Combining with Compensation

Retries work seamlessly with the Saga pattern:

```ruby
# Register compensation at startup
Shikibu.register_compensation(:refund_payment) do |_ctx, order_id:|
  PaymentService.refund(order_id)
end

# In workflow
def execute(order_id:)
  # This will retry up to 3 times
  payment = activity :charge do
    PaymentService.charge(order_id)
  end

  # Compensation only runs if all retries fail
  on_failure :refund_payment, order_id: order_id

  # If charge eventually succeeds after retries,
  # compensation is registered but won't run
end
```

## Failures and Transactions

An activity that gives up (a `Shikibu::TerminalError` or retries exhausted) is recorded as failed, also when it is transactional. A replay raises the recorded error instead of running the activity again. Each attempt runs in its own transaction, so a failed attempt leaves no writes behind. A write conflict (a SQLite busy error, a PostgreSQL or MySQL deadlock) restarts the attempt in a new transaction, up to 10 times, and does not count as a retry.

## Retry Hooks

Monitor retry behavior with hooks:

```ruby
class RetryHooks
  def on_activity_start(instance_id, activity_id, name, attempt)
    if attempt > 1
      Rails.logger.warn "Retry attempt #{attempt} for #{name}"
    end
  end

  def on_activity_failed(instance_id, activity_id, name, error, attempts)
    Rails.logger.error "Activity #{name} failed after #{attempts} attempts: #{error.message}"
  end
end

Shikibu.configure do |config|
  config.hooks = RetryHooks.new
end
```

## Best Practices

### 1. Use Idempotent Operations

```ruby
activity :create_order, retry_policy: policy do
  # Safe to retry - uses idempotency key
  OrderService.create(
    order_id,
    idempotency_key: "create-#{order_id}"
  )
end
```

### 2. Classify Exceptions

```ruby
# Transient errors - should retry
TRANSIENT_ERRORS = [
  Net::HTTPError,
  Timeout::Error,
  Errno::ECONNREFUSED,
  Errno::ECONNRESET
]

# Permanent errors - should not retry
# ArgumentError, ValidationError, etc.

policy = Shikibu::RetryPolicy.new(
  retryable_exceptions: TRANSIENT_ERRORS
)
```

### 3. Consider Circuit Breakers

For external services, combine with circuit breaker pattern:

```ruby
activity :external_call, retry_policy: policy do
  # Circuit breaker prevents cascading failures
  CircuitBreaker.call('external_service') do
    ExternalAPI.call
  end
end
```

### 4. Log Retry Attempts

```ruby
def execute(...)
  activity :api_call, retry_policy: policy do
    begin
      result = API.call
      Rails.logger.info "API call succeeded"
      result
    rescue => e
      Rails.logger.warn "API call failed: #{e.message}, will retry"
      raise
    end
  end
end
```
