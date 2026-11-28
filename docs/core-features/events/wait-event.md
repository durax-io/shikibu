# Event Waiting & Timers

Shikibu provides powerful waiting primitives that allow workflows to pause execution while freeing up worker resources.

## Overview

Waiting functions:

| Function | Purpose |
|----------|---------|
| `sleep(seconds)` | Wait for a relative duration |
| `sleep_until(time)` | Wait until an absolute time |
| `wait_event(type, timeout:)` | Wait for an external event |

During waiting, the workflow:

- Releases the worker to process other workflows
- Persists state to the database
- Can be resumed by any available worker

## sleep(seconds)

Timers and receive timeouts never fire before their deadline. SQLite and MySQL store whole seconds, so a deadline is rounded up.

Wait for a relative duration:

```ruby
def execute(user_id:)
  # Send welcome email
  activity :send_welcome do
    EmailService.send_welcome(user_id)
  end

  # Wait 3 days
  sleep(3 * 24 * 60 * 60)

  # Check if user completed onboarding
  completed = activity :check_completed do
    UserService.onboarding_completed?(user_id)
  end

  unless completed
    activity :send_reminder do
      EmailService.send_reminder(user_id)
    end
  end

  { user_id: user_id, completed: completed }
end
```

### Custom Timer ID

Provide a custom timer ID for tracking:

```ruby
sleep(3600, timer_id: 'hourly_check')
```

## sleep_until(time)

Wait until an absolute datetime:

```ruby
def execute(campaign_id:, end_date:)
  # Register campaign
  activity :register do
    CampaignService.register(campaign_id)
  end

  # Wait until campaign ends
  sleep_until(end_date)

  # Process results
  winners = activity :select_winners do
    CampaignService.select_winners(campaign_id)
  end

  activity :notify_winners do
    NotificationService.notify_all(winners)
  end

  { campaign_id: campaign_id, winners: winners }
end
```

### Time Formats

```ruby
# Time object
sleep_until(Time.new(2025, 12, 31, 23, 59, 59))

# DateTime
sleep_until(DateTime.new(2025, 12, 31))

# With timezone
sleep_until(Time.new(2025, 12, 31, 0, 0, 0, '+09:00'))
```

## wait_event(type, timeout:)

Wait for an external event:

```ruby
def execute(order_id:)
  # Create pending order
  activity :create_order do
    OrderService.create(order_id, status: 'pending_payment')
  end

  # Wait for payment (max 24 hours)
  payment = wait_event('payment.confirmed', timeout: 24 * 60 * 60)

  if payment.nil?
    # Timeout - cancel order
    activity :cancel do
      OrderService.cancel(order_id, reason: 'payment_timeout')
    end
    return { status: 'cancelled', reason: 'payment_timeout' }
  end

  # Payment received
  activity :complete do
    OrderService.complete(order_id, payment: payment)
  end

  { status: 'completed', payment: payment }
end
```

### Event Attributes

`wait_event` returns the event's message: `data` (or `event[:key]`) is the event's data, its JSON value, its text, or its bytes, a String in the binary encoding (see [The Event's Data](../../integrations/rack.md#the-events-data)). An event that a CloudEvents endpoint stored (Shikibu's `RackApp`, or the endpoint of Edda or Romancy on the same database) also has its attributes, which `cloudevent` returns:

```ruby
event = wait_event('payment.confirmed')
event.cloudevent[:id]          # => "evt-123"
event.cloudevent[:source]      # => "payment-service"
event.cloudevent[:extensions]  # => { region: "eu" }
```

The hash holds `:specversion`, `:id`, `:source` and `:type`, those of `:time`, `:datacontenttype`, `:dataschema` and `:subject` that the event has, and `:extensions`. An event sent with `send_event`, like a message published from workflow code, has none: `cloudevent` is `nil`. The message's `metadata` holds the attributes under `ce_` keys (`:ce_id`, `:ce_type`, ...), the form that the three runtimes store.

### Sending Events

From outside the workflow:

```ruby
# Using global API
Shikibu.send_event('payment.confirmed', {
  order_id: 'ORD-123',
  amount: 99.99,
  transaction_id: 'TXN-456'
})

# Using app instance
app.send_event('payment.confirmed', {
  order_id: 'ORD-123',
  amount: 99.99
})
```

### Event Matching

Events are matched by type to waiting workflows:

```ruby
# Workflow waiting for 'payment.confirmed'
payment = wait_event('payment.confirmed')

# This event will wake the workflow
Shikibu.send_event('payment.confirmed', { amount: 99.99 })

# This event will NOT wake the workflow (different type)
Shikibu.send_event('order.shipped', { tracking: 'XYZ' })
```

### Targeted Event Delivery (shikibuinstanceid)

To send an event to a **specific workflow instance**, use the `target_instance_id` parameter:

```ruby
# Send event to a specific instance only (Point-to-Point)
Shikibu.send_event(
  'payment.confirmed',
  { order_id: 'ORD-123', amount: 99.99 },
  target_instance_id: 'workflow-instance-uuid'
)
```

From external systems via CloudEvents, use the `shikibuinstanceid` extension attribute:

```bash
# Binary format (HTTP headers)
curl -X POST http://localhost:9292/events \
  -H 'Content-Type: application/json' \
  -H 'Ce-Type: payment.confirmed' \
  -H 'Ce-Source: payment-service' \
  -H 'Ce-Id: evt-123' \
  -H 'Ce-Specversion: 1.0' \
  -H 'Ce-Shikibuinstanceid: workflow-instance-uuid' \
  -d '{"order_id": "ORD-123", "amount": 99.99}'

# Structured format (JSON body)
curl -X POST http://localhost:9292/events \
  -H 'Content-Type: application/cloudevents+json' \
  -d '{
    "specversion": "1.0",
    "type": "payment.confirmed",
    "source": "payment-service",
    "id": "evt-123",
    "shikibuinstanceid": "workflow-instance-uuid",
    "data": {"order_id": "ORD-123", "amount": 99.99}
  }'
```

The event is stored on the instance's direct channel, `payment.confirmed:<instance ID>`, so no other instance receives it. In that instance, `wait_event('payment.confirmed')` receives it like the events sent to every waiter of the type:

- An event that arrives before the instance calls `wait_event` waits in the direct channel until it does.
- When events are pending on both channels, `wait_event` returns the oldest first.
- The wait ends at the first event on either channel, and its timeout covers both.

A direct receive (`receive('payment.confirmed', mode: :direct)`) reads it too. A plain `receive('payment.confirmed')` reads only the events sent to every waiter.

**Use cases:**
- Request-response patterns from external systems
- Correlating events with specific workflow instances
- Point-to-point messaging from external services

**Comparison:**

| Pattern | Method | Use Case |
|---------|--------|----------|
| Broadcast | `send_event(type, data)` | All waiting workflows receive event |
| Point-to-Point | `send_event(type, data, target_instance_id: id)` | Specific instance only |
| CloudEvents | `Ce-Shikibuinstanceid` header | External systems targeting specific instance |

## Multiple Waits

Chain multiple waits:

```ruby
def execute(application_id:)
  # Submit application
  activity :submit do
    ApplicationService.submit(application_id)
  end

  # Wait for review (up to 7 days)
  review = wait_event('application.reviewed', timeout: 7 * 24 * 60 * 60)
  return { status: 'timeout' } if review.nil?

  if review[:approved]
    # Wait for document upload (up to 30 days)
    docs = wait_event('documents.uploaded', timeout: 30 * 24 * 60 * 60)
    return { status: 'documents_timeout' } if docs.nil?

    activity :finalize do
      ApplicationService.finalize(application_id)
    end
  end

  { status: 'completed', review: review }
end
```

## Timeout Handling

Always handle timeout cases:

```ruby
def execute(...)
  # Method 1: Check for nil
  event = wait_event('confirmation', timeout: 3600)
  if event.nil?
    handle_timeout
    return
  end

  # Method 2: Raise on timeout
  event = wait_event('confirmation', timeout: 3600)
  raise Shikibu::TimeoutError, 'Confirmation timeout' if event.nil?

  # Method 3: Default value
  event = wait_event('confirmation', timeout: 3600) || { default: true }
end
```

## Long-Running Workflows

Workflows can wait for extended periods:

```ruby
def execute(subscription_id:, renewal_date:)
  # Process initial subscription
  activity :activate do
    SubscriptionService.activate(subscription_id)
  end

  # Wait until renewal date (could be months away)
  sleep_until(renewal_date)

  # Process renewal
  renewed = activity :renew do
    SubscriptionService.renew(subscription_id)
  end

  if renewed
    # Schedule next renewal (recur continues on the same instance id)
    next_date = renewal_date + 365 * 24 * 60 * 60
    recur(subscription_id: subscription_id, renewal_date: next_date)
  end

  { status: 'renewed', next_date: next_date }
end
```

## Combined Patterns

### Wait with Periodic Checks

```ruby
def execute(job_id:)
  activity :start_job do
    JobService.start(job_id)
  end

  loop do
    # Check every 5 minutes
    sleep(5 * 60)

    status = activity :check_status do
      JobService.status(job_id)
    end

    case status
    when 'completed'
      return { status: 'completed' }
    when 'failed'
      return { status: 'failed' }
    end

    # Continue waiting...
  end
end
```

### Wait with Reminders

```ruby
def execute(invoice_id:, due_date:)
  activity :send_invoice do
    InvoiceService.send(invoice_id)
  end

  # Reminder 7 days before due
  sleep_until(due_date - 7 * 24 * 60 * 60)

  paid = activity :check_paid do
    InvoiceService.paid?(invoice_id)
  end

  unless paid
    activity :send_reminder do
      EmailService.send_reminder(invoice_id)
    end

    # Wait until due date
    sleep_until(due_date)

    paid = activity :recheck_paid do
      InvoiceService.paid?(invoice_id)
    end

    unless paid
      activity :escalate do
        InvoiceService.escalate(invoice_id)
      end
    end
  end

  { invoice_id: invoice_id, paid: paid }
end
```

## Best Practices

1. **Always set timeouts** for `wait_event` to prevent infinite waits
2. **Handle timeout cases** explicitly
3. **Use `sleep_until`** for absolute times (e.g., deadlines)
4. **Use `sleep`** for relative durations (e.g., rate limiting)
5. **Consider timezone** when using `sleep_until` with user-facing times
