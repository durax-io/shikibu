# Core Concepts

This guide explains the fundamental concepts behind Shikibu's durable execution model.

## What is Durable Execution?

**Durable execution** ensures that long-running workflows survive crashes, restarts, and failures. When a process crashes:

1. Traditional code loses all in-memory state
2. Durable execution **replays** the workflow from history
3. Completed activities return cached results
4. Workflow continues from where it left off

## Workflows

A **workflow** is the orchestration logic that coordinates activities. Workflows:

- Inherit from `Shikibu::Workflow`
- Define an `execute` method with keyword arguments
- Can run for seconds, hours, days, or even months
- Survive process crashes and restarts

```ruby
class OrderWorkflow < Shikibu::Workflow
  workflow_name 'order_workflow'

  def execute(order_id:, amount:)
    # Orchestration logic here
  end
end
```

### Workflow Lifecycle

```mermaid
stateDiagram-v2
    [*] --> running: start
    running --> completed: success
    running --> failed: error
    running --> waiting_for_event: wait_event()
    running --> waiting_for_timer: sleep()
    running --> waiting_for_message: receive()
    waiting_for_event --> running: event received
    waiting_for_timer --> running: timer expired
    waiting_for_message --> running: message received
    running --> compensating: failure + on_failure
    running --> recurred: recur()
    recurred --> running: next iteration (same instance id)
    compensating --> failed: compensation done
```

## Activities

An **activity** is a unit of work with side effects. Activities:

- Are tracked in workflow history
- Are **not** re-executed on replay (cached result is used)
- Should be idempotent when possible
- Can have retry policies

```ruby
def execute(order_id:, amount:)
  # This block only runs once, even after crashes
  result = activity :process_payment do
    PaymentService.charge(order_id, amount)
  end

  result
end
```

### Activity IDs

Each activity gets a unique ID based on name and execution order:

```ruby
activity :step_a do ... end  # activity_id = "step_a:1"
activity :step_b do ... end  # activity_id = "step_b:1"
activity :step_a do ... end  # activity_id = "step_a:2"
```

An activity called inside another activity's body takes no ID. It is part of the outer activity.

## Deterministic Replay

When a workflow resumes after a crash, Shikibu replays the workflow code:

1. **Read history** from database
2. **Execute workflow code** from the beginning
3. **For each activity**:
   - Check if activity ID exists in history
   - If yes: return cached result (no execution)
   - If no: execute and record result

### Replay Example

```ruby
def execute(order_id:)
  # History contains: [process_payment:1 = {status: 'paid'}]

  result = activity :process_payment do
    # NOT executed on replay - returns cached result
    PaymentService.charge(order_id, amount)
  end
  # result = {status: 'paid'}

  activity :send_notification do
    # Executed on replay - not in history yet
    NotificationService.send(order_id)
  end
end
```

### Determinism Rules

Workflow code must be **deterministic** - given the same inputs and history, it must make the same decisions:

| OK | Not OK |
|----|--------|
| `activity :name do ... end` | `Random.rand` in workflow logic |
| `sleep(60)` | `Time.now` in workflow logic |
| `if input[:flag]` | `if ENV['DEBUG']` |

**Put non-deterministic code inside activities:**

```ruby
# Bad - non-deterministic
def execute(...)
  if Time.now.hour < 12  # Different on each replay!
    activity :morning_task do ... end
  end
end

# Good - deterministic
def execute(...)
  is_morning = activity :check_time do
    Time.now.hour < 12  # Result is cached
  end

  if is_morning
    activity :morning_task do ... end
  end
end
```

## Compensation (Saga Pattern)

When a workflow fails, **compensation** runs previously registered rollback actions:

```ruby
# Register compensations at startup
Shikibu.register_compensation(:refund_payment) do |_ctx, order_id:|
  PaymentService.refund(order_id)
end

# In workflow
def execute(order_id:)
  # Step 1
  activity :charge do
    PaymentService.charge(order_id)
  end
  on_failure :refund_payment, order_id: order_id

  # Step 2
  activity :ship do
    ShippingService.ship(order_id)  # Fails!
  end
  # Compensation runs: PaymentService.refund

  { status: 'completed' }
end
```

Compensations run in **reverse order** (LIFO - Last In, First Out).

## Waiting

Shikibu supports three types of waiting:

### `sleep(seconds)`

Wait for a relative duration:

```ruby
sleep(60)          # Wait 60 seconds
sleep(24 * 60 * 60)  # Wait 1 day
```

### `sleep_until(time)`

Wait until an absolute time:

```ruby
sleep_until(Time.new(2025, 12, 31))  # Wait until New Year's Eve
```

### `wait_event(event_type, timeout:)`

Wait for an external event:

```ruby
event = wait_event('payment.confirmed', timeout: 3600)
if event.nil?
  # Timeout
end
```

**During waiting**:

- Worker is **free** to process other workflows
- Workflow state is persisted to database
- Any worker can resume when condition is met

## Channel API

Channels enable workflow-to-workflow communication:

### Modes

| Mode | Description |
|------|-------------|
| `broadcast` | All subscribers receive the message |
| `competing` | Only one subscriber receives (load balancing) |
| `direct` | Send to specific workflow instance |

### Usage

```ruby
# Subscribe to a channel
subscribe('orders', mode: :competing)

# Wait for a message
message = receive('orders', timeout: 60)

# Publish to a channel
publish('notifications', { type: 'order_created', id: order_id })

# Send directly to another workflow
send_to(other_instance_id, 'results', { done: true })
```

## Workflow Context

The `ctx` object provides access to workflow runtime information:

```ruby
def execute(...)
  ctx.instance_id      # Current workflow instance ID
  ctx.storage          # Database access
  ctx.replaying?       # True if currently replaying
end
```

## Next Steps

- [Workflows & Activities](../core-features/workflows-activities.md) - Detailed API reference
- [Saga Pattern](../core-features/saga-compensation.md) - Compensation patterns
- [Deterministic Replay](../core-features/durable-execution/replay.md) - Replay mechanics
