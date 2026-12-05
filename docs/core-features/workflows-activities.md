# Workflows & Activities

This guide covers the core building blocks of Shikibu: workflows and activities.

## Defining Workflows

Create a workflow by inheriting from `Shikibu::Workflow`:

```ruby
class OrderWorkflow < Shikibu::Workflow
  # Set a unique workflow name (used for identification)
  workflow_name 'order_workflow'

  # Optional: enable event handling
  event_handler true

  # Optional: custom lock timeout (5 minutes by default)
  lock_timeout 600

  def execute(order_id:, amount:)
    # Workflow logic here
  end
end
```

### Class Methods

| Method | Description |
|--------|-------------|
| `workflow_name(name)` | Set the workflow identifier |
| `event_handler(bool)` | Enable CloudEvents handling |
| `lock_timeout(seconds)` | Set lock timeout (5 minutes by default) |
| `run(**input)` | Start workflow using global app |
| `start(app, **input)` | Start workflow with specific app |

## Defining Activities

Activities are defined inline using the `activity` method:

```ruby
def execute(order_id:, amount:)
  result = activity :process_payment do
    # Activity logic - this block is tracked
    PaymentService.charge(order_id, amount)
  end

  result
end
```

### Activity Naming

Activity IDs are generated from the name and execution order:

```ruby
activity :fetch_data do ... end   # ID: "fetch_data:1"
activity :process do ... end      # ID: "process:1"
activity :fetch_data do ... end   # ID: "fetch_data:2"
```

An activity called inside another activity's body takes no ID. It is part of the outer activity.

### Activity Results

Activities can return any serializable value:

```ruby
# Return a hash
result = activity :get_user do
  { id: 1, name: 'Alice' }
end

# Return a string
status = activity :check_status do
  'active'
end

# Return an array
items = activity :list_items do
  [1, 2, 3]
end
```

## Activity Info and Idempotency Keys

Inside an activity body, `ctx.activity_info` returns an immutable `Shikibu::ActivityInfo` describing the call that is running. In workflow code it is `nil`. A nested activity runs as part of the outer activity, so it sees the outer call's info unchanged. Compensations also receive activity info.

| Field | Meaning |
|-------|---------|
| `instance_id` | Workflow instance ID |
| `workflow_name` | Workflow name |
| `activity_id` | The activity call's ID, such as `"charge_payment:1"`. In a compensation, the ID of the activity call it compensates |
| `attempt` | The 1-based attempt number of this execution of the call. A retry adds one; a later run that executes the call again starts at 1 again. Always 1 in a compensation |
| `compensation` | `true` while a compensation runs |
| `idempotency_key` | A stable key suitable for an external system's idempotency support |

The idempotency key is the same for every retry of one activity call and for every execution of that call, including when a crashed or stopped run causes the body to run again on any worker. It is different for another activity call, for the same activity ID in another `recur` iteration, for another instance, and for a compensation entry. A compensation's key is stable every time that compensation entry runs.

Pass the key to systems that can deduplicate a repeated request:

```ruby
result = activity :charge_payment do
  info = ctx.activity_info
  uri = URI('https://payments.example.com/charges')
  request = Net::HTTP::Post.new(uri)
  request['Idempotency-Key'] = info.idempotency_key
  request['Content-Type'] = 'application/json'
  request.body = JSON.generate(order_id: order_id, amount: amount)

  response = Net::HTTP.start(uri.hostname, uri.port, use_ssl: true) do |http|
    http.request(request)
  end
  raise "payment failed: #{response.code}" unless response.is_a?(Net::HTTPSuccess)

  JSON.parse(response.body, symbolize_names: true)
end
```

Shikibu does not deduplicate the activity's effects itself. If a run is lost after the external call succeeds but before Shikibu records the activity result, the body runs again with the same key. The called system must honour the key (for example by supporting an `Idempotency-Key` header or a unique request ID) for the second call not to apply the effect twice.

## Cooperative Shutdown Inside Activities

When `app.shutdown` begins, an activity already running is allowed to finish and have its result recorded. Long-running activity bodies can cooperate by checking `ctx.stop_requested?` at a safe boundary:

```ruby
activity :sync_accounts do
  accounts.each do |account|
    break if ctx.stop_requested?

    sync_account(account) # one externally atomic unit
  end
  { synced: true }
end
```

Do not branch on `ctx.stop_requested?` in workflow code outside an activity. Workflow code is replayed later, when the worker is not shutting down, and a different branch would not be deterministic.

The key is a lowercase hexadecimal SHA-256 digest. For an activity it is derived from `["shikibu.activity.v1", instance_id, iteration, activity_id]`; for a compensation it is derived from `["shikibu.compensation.v1", instance_id, compensation_id]`, where `compensation_id` is the compensation row ID. `iteration` is fixed while one `recur` iteration runs and changes after a recur archives that iteration's history, so the same activity ID in two iterations produces different keys.

## Calling an Activity from Another Activity

An activity can call another activity. The nested call is not a separate activity. It runs directly as part of the outer activity. If the outer attempt has a transaction, the nested call uses it too.

The nested call takes no activity ID. It writes no history entry. Its own retry policy does not apply. No activity hooks run for it. An error it raises is an error of the outer attempt. The outer activity's retry policy handles that error. The same rule applies inside a compensation. It also applies to `Shikibu::Activity#call`.

```ruby
def execute(order_id:)
  activity :prepare_order, retry_policy: Shikibu::RetryPolicy.new(max_attempts: 2) do
    total = activity :calculate_total do
      OrderService.calculate_total(order_id)
    end

    OrderService.prepare(order_id, total)
  end
end
```

Here `calculate_total` runs inside `prepare_order`. Only `prepare_order:1` is recorded. If either part fails, the whole `prepare_order` attempt is retried.

This is a change for code that used nested calls before. The inner retry policy no longer applies. The nested call is no longer a separate history entry. History already written with nested activity records is left as it is. When you want two separately recorded and retried steps, call both activities from the workflow:

```ruby
def execute(order_id:)
  total = activity :calculate_total do
    OrderService.calculate_total(order_id)
  end

  activity :prepare_order do
    OrderService.prepare(order_id, total)
  end
end
```

## Retry Policies

Configure automatic retries for activities:

```ruby
policy = Shikibu::RetryPolicy.new(
  max_attempts: 5,
  initial_delay: 1.0,
  max_delay: 60.0,
  backoff_multiplier: 2.0,
  retryable_exceptions: [Net::HTTPError, Timeout::Error]
)

result = activity :external_api, retry_policy: policy do
  ExternalAPI.call
end
```

### RetryPolicy Options

| Option | Default | Description |
|--------|---------|-------------|
| `max_attempts` | 3 | Maximum retry attempts |
| `initial_delay` | 1.0 | Initial delay in seconds |
| `max_delay` | 60.0 | Maximum delay between retries |
| `backoff_multiplier` | 2.0 | Exponential backoff multiplier |
| `max_elapsed_time` | nil | Maximum total time for retries |
| `retryable_exceptions` | `[StandardError]` | Exceptions to retry |

## Workflow Input and Output

### Input

Workflow input is passed as keyword arguments:

```ruby
class MyWorkflow < Shikibu::Workflow
  workflow_name 'my_workflow'

  def execute(user_id:, options: {})
    # Access inputs directly
    puts user_id
    puts options[:notify]
  end
end

# Start with input
Shikibu.run(MyWorkflow, user_id: 123, options: { notify: true })
```

### Output

The return value of `execute` becomes the workflow result:

```ruby
def execute(order_id:)
  total = activity :calculate do
    OrderService.calculate_total(order_id)
  end

  # This becomes the workflow result
  {
    order_id: order_id,
    total: total,
    completed_at: Time.now.iso8601
  }
end
```

Retrieve the result:

```ruby
result = Shikibu.result(instance_id)
# => { order_id: '123', total: 99.99, completed_at: '2025-01-01T00:00:00Z' }
```

### Typed Workflows (dry-struct)

For type validation and coercion, use [dry-struct](https://dry-rb.org/gems/dry-struct/):

```ruby
require 'dry-struct'

module Types
  include Dry.Types()
end

class OrderInput < Dry::Struct
  attribute :order_id, Types::String
  attribute :amount, Types::Coercible::Decimal
  attribute :quantity, Types::Coercible::Integer.default(1)
end

class OrderResult < Dry::Struct
  attribute :order_id, Types::String
  attribute :status, Types::String
  attribute :total, Types::Coercible::Decimal
end

class TypedOrderWorkflow < Shikibu::Workflow
  workflow_name 'typed_order'
  input OrderInput    # Declare input type
  output OrderResult  # Declare output type (optional)

  def execute(order)
    # order is an OrderInput instance (not keyword args)
    total = order.amount * order.quantity

    OrderResult.new(
      order_id: order.order_id,
      status: 'completed',
      total: total
    )
  end
end
```

Start and retrieve typed results:

```ruby
# String '99.99' is coerced to BigDecimal
instance_id = app.start_workflow(TypedOrderWorkflow,
  order_id: 'ORD-123',
  amount: '99.99',
  quantity: 2
)

# Get typed result directly
output = app.get_typed_result(instance_id, TypedOrderWorkflow)
output.total  # => BigDecimal('199.98')
```

Activity results can also be typed:

```ruby
def execute(order)
  payment = activity :process_payment, returns: PaymentResult do
    PaymentResult.new(payment_id: 'PAY-123', status: 'completed')
  end

  # payment is PaymentResult even during replay
  payment.payment_id
end
```

**Note**: `dry-struct` is optional. Add `gem 'dry-struct'` to your Gemfile to use typed workflows.

## Workflow Context

Access runtime information via `ctx`:

```ruby
def execute(...)
  # Current instance ID
  puts ctx.instance_id

  # Check if replaying
  if ctx.replaying?
    puts "This is a replay"
  end

  # Access storage directly
  ctx.storage.get_workflow_status(ctx.instance_id)
end
```

## Starting Workflows

### Using Global API

```ruby
# Configure once
Shikibu.configure do |config|
  config.database_url = 'postgres://...'
  config.service_name = 'my-service'
end

# Start workflows
instance_id = Shikibu.run(OrderWorkflow, order_id: '123', amount: 99.99)

# Or use class method
instance_id = OrderWorkflow.run(order_id: '123', amount: 99.99)
```

### Using App Instance

```ruby
app = Shikibu::App.new(
  database_url: 'postgres://...',
  service_name: 'my-service'
)

instance_id = app.start_workflow(OrderWorkflow, order_id: '123', amount: 99.99)
```

### Custom Instance ID

```ruby
# Generate your own instance ID
instance_id = app.start_workflow(
  OrderWorkflow,
  instance_id: "order-#{order_id}",  # Custom ID
  order_id: order_id,
  amount: 99.99
)
```

## Workflow Status

Check workflow status:

```ruby
status = Shikibu.status(instance_id)
# => 'running', 'completed', 'failed', 'waiting_for_event', etc.
```

Status values:

| Status | Description |
|--------|-------------|
| `running` | Currently executing |
| `completed` | Successfully finished |
| `failed` | Failed with error |
| `waiting_for_event` | Waiting for external event |
| `waiting_for_timer` | Waiting for timer |
| `waiting_for_message` | Waiting for channel message |
| `compensating` | Running compensations |
| `recurred` | Between `recur` iterations (same instance id) |
| `cancelled` | Cancelled by user |

## Long-Running Loops with `recur`

`recur(...)` archives the history, clears the subscriptions, timers, group memberships and registered compensations, stores the new input and continues **on the same instance id**. The status is `recurred` between iterations, and the instance counts as alive: no DOWN message is sent and its registered name stays. Names, monitors, issued capabilities, tasks, the actor filesystem and the sandbox flag survive. A broadcast channel that is subscribed to again continues after the last delivered message. There is no `continued_from` chain.

## Cancelling

`app.cancel_workflow(instance_id)` cancels `running`, `waiting_*` and `recurred` instances. An instance in `compensating` status cannot be cancelled: the call returns `false` and the compensations run to the end.

## Standalone Activities

`Shikibu::Activity#call` follows the same rules as `activity(...)` inside a workflow: an activity that gives up is recorded as failed, a storage error aborts the run, and a write conflict (a SQLite busy error, a PostgreSQL or MySQL deadlock) restarts the attempt in a new transaction.

## Best Practices

### Keep Workflows Deterministic

```ruby
# Bad - non-deterministic
def execute(...)
  if Random.rand > 0.5  # Different on replay!
    activity :a do ... end
  end
end

# Good - put randomness in activity
def execute(...)
  should_run = activity :decide do
    Random.rand > 0.5
  end

  if should_run
    activity :a do ... end
  end
end
```

### Make Activities Idempotent

```ruby
# Good - idempotent with unique key
def execute(order_id:)
  activity :charge do
    PaymentService.charge(
      order_id,
      idempotency_key: "order-#{order_id}"  # Safe to retry
    )
  end
end
```

### Handle Timeouts Gracefully

```ruby
def execute(...)
  event = wait_event('confirmation', timeout: 3600)

  if event.nil?
    # Handle timeout case
    activity :handle_timeout do
      NotificationService.send_timeout_alert
    end
    return { status: 'timeout' }
  end

  # Continue with event
end
```
