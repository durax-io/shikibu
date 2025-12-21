# Transactional Outbox

Shikibu implements the [Transactional Outbox pattern](https://microservices.io/patterns/data/transactional-outbox.html) for reliable event publishing to external message brokers.

## Overview

The Transactional Outbox pattern ensures that database operations and event publishing happen atomically. Instead of publishing directly to a message broker (which could fail after the database commit), events are first written to an outbox table within the same transaction.

A background relayer then reads pending events and publishes them to the configured HTTP broker as CloudEvents.

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                         Workflow                                 │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │ Transaction                                              │    │
│  │  ├─ Update database state                               │    │
│  │  └─ Insert event into outbox_events table               │    │
│  └─────────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────────┘
                                │
                                │ pg_notify('workflow_outbox_pending')
                                ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Outbox Relayer (Leader Only)                  │
│                                                                  │
│  ┌─────────────────┐     ┌────────────────────────────────┐     │
│  │ Poll outbox     │────▶│ POST CloudEvent to broker_url  │     │
│  │ table           │     │                                │     │
│  └─────────────────┘     └────────────────────────────────┘     │
│            │                         │                          │
│            │                         ▼                          │
│            │              ┌────────────────────────────────┐    │
│            │              │ Mark as published/failed       │    │
│            │              └────────────────────────────────┘    │
│            │                                                    │
│            └──── Exponential backoff on empty polls             │
└─────────────────────────────────────────────────────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────┐
│                     External Message Broker                      │
│                (Knative, CloudEvents-compatible HTTP endpoint)   │
└─────────────────────────────────────────────────────────────────┘
```

## Configuration

Enable the outbox relayer in your Shikibu configuration:

```ruby
Shikibu.configure do |config|
  config.database_url = 'postgres://...'
  config.service_name = 'order-service'

  # Enable outbox relayer
  config.outbox_enabled = true
  config.broker_url = 'http://broker-ingress.default.svc.cluster.local'

  # Optional settings
  config.outbox_poll_interval = 1.0   # Polling interval in seconds (default: 1.0)
  config.outbox_max_retries = 3       # Max retry attempts before marking invalid (default: 3)
  config.outbox_max_age_hours = 24    # Max age before expiration (optional)
end
```

## Adding Events to Outbox

Use `storage.add_outbox_event` to add events within your workflow or activity:

```ruby
class OrderWorkflow < Shikibu::Workflow
  workflow_name 'order_workflow'

  def execute(order_id:, amount:)
    result = activity :process_order do
      # Process the order...
      order = OrderService.process(order_id, amount)

      # Add event to outbox (within same transaction)
      context.storage.add_outbox_event(
        event_id: "order-created-#{order_id}",
        event_type: 'order.created',
        event_source: 'order-service',
        event_data: { order_id: order_id, amount: amount, status: 'created' }
      )

      order
    end

    { status: 'completed', order: result }
  end
end
```

## CloudEvents Format

Events are published as CloudEvents (v1.0) with the following structure:

```json
{
  "specversion": "1.0",
  "id": "order-created-123",
  "type": "order.created",
  "source": "order-service",
  "datacontenttype": "application/json",
  "time": "2024-01-15T10:30:00Z",
  "data": {
    "order_id": "123",
    "amount": 99.99,
    "status": "created"
  }
}
```

## Event Status Lifecycle

Events in the outbox go through the following states:

| Status | Description |
|--------|-------------|
| `pending` | Initial state, waiting to be published |
| `published` | Successfully delivered to broker |
| `failed` | Temporary failure, will be retried |
| `invalid` | Permanent failure (4xx response or max retries exceeded) |
| `expired` | Exceeded `max_age_hours`, won't be retried |

## Error Handling

### Retryable Errors (5xx, network errors)

- Event stays in `pending` state with incremented `retry_count`
- Retried on next poll cycle
- After `max_retries` exceeded, marked as `invalid`

### Permanent Errors (4xx responses)

- Immediately marked as `invalid`
- Not retried (client error indicates bad event data)

### Expired Events

- If `max_age_hours` is configured and event age exceeds it
- Marked as `expired`, not retried

## Leader Election

The outbox relayer runs only on the leader worker to avoid duplicate publishing:

- Uses database-based leader election
- Only one worker processes outbox events at a time
- Automatic failover if leader crashes

## PostgreSQL LISTEN/NOTIFY

When using PostgreSQL, the relayer benefits from LISTEN/NOTIFY:

- Notification channel: `workflow_outbox_pending`
- Near-instant wake when new events are added
- Falls back to polling if LISTEN/NOTIFY unavailable

## Best Practices

1. **Use unique event IDs**: Include enough context to make the ID unique (e.g., `order-created-{order_id}`)

2. **Include idempotency keys**: Add an idempotency key in event data for downstream consumers

3. **Set appropriate max_age_hours**: Prevent stale events from being published after extended outages

4. **Monitor the outbox table**: Watch for events stuck in `pending` or `failed` states

5. **Handle duplicates downstream**: The relayer guarantees at-least-once delivery; consumers should be idempotent

## Comparison with Other Frameworks

| Feature | Shikibu (Ruby) | Edda (Python) | Romancy (Go) |
|---------|:--------------:|:-------------:|:------------:|
| Outbox Storage | Yes | Yes | Yes |
| Outbox Relayer | Yes | Yes | Yes |
| CloudEvents | Yes | Yes | Yes |
| LISTEN/NOTIFY wake | Yes | Yes | Yes |

All three frameworks share the same outbox table schema and are interoperable.
