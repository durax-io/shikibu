# Deterministic Replay

Deterministic replay is the core mechanism that enables Shikibu's durable execution. This guide explains how it works.

## How Replay Works

When a workflow executes:

1. **First run**: Activities execute and results are recorded in history
2. **Replay**: Workflow code re-runs, but activities return cached results

```ruby
def execute(order_id:)
  # First run: executes PaymentService.charge, records result
  # Replay: returns cached result, no execution
  payment = activity :charge do
    PaymentService.charge(order_id)
  end

  # First run: executes ShippingService.create, records result
  # Replay: returns cached result, no execution
  shipping = activity :ship do
    ShippingService.create(order_id)
  end

  { payment: payment, shipping: shipping }
end
```

## Workflow History

Every activity completion is stored in the workflow history:

```
History for instance abc-123:
┌─────────────────┬──────────────────────┬─────────────────────┐
│ Activity ID     │ Event Type           │ Data                │
├─────────────────┼──────────────────────┼─────────────────────┤
│ charge:1        │ ActivityCompleted    │ {status: 'paid'}    │
│ ship:1          │ ActivityCompleted    │ {tracking: 'XYZ'}   │
└─────────────────┴──────────────────────┴─────────────────────┘
```

## Replay Scenarios

### Crash Recovery

```
First Run:
  activity :step_a -> SUCCESS (recorded)
  activity :step_b -> SUCCESS (recorded)
  activity :step_c -> CRASH!

After Restart (Replay):
  activity :step_a -> returns cached result (no execution)
  activity :step_b -> returns cached result (no execution)
  activity :step_c -> EXECUTES (not in history)
  activity :step_d -> EXECUTES (continues normally)
```

### Worker Handoff

When a workflow waits (e.g., `wait_event`), any worker can resume it:

```
Worker 1:
  activity :create_order -> SUCCESS
  wait_event('payment') -> WAITING (worker released)

Worker 2 (picks up after event):
  activity :create_order -> returns cached result
  wait_event('payment') -> returns received event
  activity :complete_order -> EXECUTES
```

## Shutdown Aborts

When shutdown begins, replayed history is still consumed normally, but an activity or recorded kernel step not answered by history does not start. The run is aborted like an infrastructure abort: it is not completed, failed or compensated, its lock is released, and the instance remains `running` for another worker. Durable waits (`receive`, `wait_event`, task waits and timers) may still register so the instance can suspend instead.

## Determinism Requirements

Workflow code must be **deterministic** - the same inputs and history must produce the same execution path.

### Allowed in Workflow Logic

```ruby
def execute(order_id:, priority:)
  # Input-based decisions - OK
  if priority == 'high'
    activity :express_ship do ... end
  end

  # Activity result-based decisions - OK
  status = activity :check_status do
    OrderService.get_status(order_id)
  end

  if status == 'ready'
    activity :process do ... end
  end

  # Replay-safe context - OK
  puts ctx.instance_id
end
```

### Not Allowed in Workflow Logic

```ruby
def execute(...)
  # Random - different on each replay!
  if Random.rand > 0.5  # BAD
    activity :a do ... end
  end

  # Current time - different on each replay!
  if Time.now.hour < 12  # BAD
    activity :morning do ... end
  end

  # Environment - might change between runs!
  if ENV['FEATURE_FLAG']  # BAD
    activity :new_feature do ... end
  end

  # External state - might change!
  if Redis.get('config')  # BAD
    activity :special do ... end
  end
end
```

### Solution: Put Non-Determinism in Activities

```ruby
def execute(...)
  # Random decision - captured in activity
  should_sample = activity :decide_sampling do
    Random.rand < 0.1  # Result cached
  end

  if should_sample
    activity :sample do ... end
  end

  # Time-based decision - captured in activity
  is_business_hours = activity :check_hours do
    hour = Time.now.hour
    hour >= 9 && hour < 17
  end

  if is_business_hours
    activity :sync_call do ... end
  else
    activity :queue_call do ... end
  end

  # Feature flag - captured in activity
  feature_enabled = activity :check_feature do
    FeatureFlags.enabled?('new_checkout')
  end

  if feature_enabled
    activity :new_checkout do ... end
  end
end
```

## Activity ID Generation

Activity IDs ensure correct result matching during replay. An activity called inside another activity's body takes no ID. It is part of the outer activity.

```ruby
def execute(...)
  activity :fetch do ... end   # ID: fetch:1
  activity :process do ... end # ID: process:1
  activity :fetch do ... end   # ID: fetch:2

  if condition
    activity :optional do ... end  # ID: optional:1
  end

  activity :fetch do ... end   # ID: fetch:3 (or fetch:2 if optional skipped)
end
```

### Conditional Activities

Be careful with conditional activities:

```ruby
# Potentially problematic
def execute(...)
  activity :a do ... end  # a:1

  if external_condition  # Might differ on replay!
    activity :b do ... end  # b:1
  end

  activity :c do ... end  # c:1 (but expects b:1 in history if condition was true)
end
```

**Solution**: Make conditions deterministic:

```ruby
def execute(...)
  activity :a do ... end

  should_run_b = activity :check_condition do
    evaluate_condition  # Cached result
  end

  if should_run_b
    activity :b do ... end
  end

  activity :c do ... end  # Always consistent
end
```

## Replay Detection

Check if currently replaying:

```ruby
def execute(...)
  if ctx.replaying?
    # Currently replaying from history
    Rails.logger.debug "Replaying workflow"
  else
    # First execution
    Rails.logger.info "First execution"
  end

  activity :work do ... end
end
```

## History Events

Shikibu records various event types:

| Event Type | Description |
|------------|-------------|
| `ActivityCompleted` | Activity finished successfully |
| `ActivityFailed` | Activity failed after all retries |
| `EventReceived` | External event received |
| `TimerExpired` | Sleep/timer completed |
| `ChannelMessageReceived` | Channel message received |
| `CompensationExecuted` | Compensation ran successfully |
| `CompensationFailed` | Compensation failed |

## Aborted Runs

A run that loses its lock, is shut down, or hits a database error inside a kernel primitive is aborted. It is not failed and nothing is compensated; the instance stays `running` and a later run replays it. A database error raises `Shikibu::RunAbortedError`, and so does every later primitive or activity of the run; a lost lock first raises `Shikibu::LockLostError`. `RunAbortedError` derives from `Exception`, so `rescue => e` does not swallow it. Do not rescue either error.

Only kernel errors that carry a code are recorded as step results: `task_conflict`, `task_not_found`, `actor_name_taken`, `fs_conflict`, `sandboxed`, `channel_forbidden`, `not_owner`, `cursor_not_found` and `invalid_argument`. A replay raises the recorded error again. An activity that gives up is recorded as failed (`ActivityFailed`) and a replay raises the recorded error.

## Debugging Replay Issues

### Symptom: "Activity ID mismatch"

```
Error: Expected activity 'step_b:1' but found 'step_a:2'
```

**Cause**: Workflow logic changed between runs, or non-deterministic code.

**Solution**:
1. Check for non-deterministic code in workflow
2. Check for changed conditional logic
3. Use versioning for workflow changes

### Symptom: "Activity not found in history"

```
Error: No cached result for activity 'new_step:1'
```

**Cause**: New activity added to workflow mid-execution.

**Solution**:
- New activities are expected to execute, this is normal
- Ensure the new activity doesn't depend on state from skipped activities

## Best Practices

1. **Keep workflow logic simple** - Complex branching increases replay issues
2. **Put side effects in activities** - Only activities are tracked
3. **Make activities idempotent** - Retries should be safe
4. **Version workflow changes** - Use workflow_name versioning for breaking changes
5. **Test replay** - Write tests that verify replay behavior
