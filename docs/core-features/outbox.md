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
app = Shikibu::App.new(
  database_url: 'postgres://...',
  service_name: 'order-service',
  auto_migrate: true,

  # Enable outbox relayer
  outbox_enabled: true,
  broker_url: 'http://broker-ingress.default.svc.cluster.local',

  # Optional settings
  outbox_poll_interval: 1.0,   # Polling interval in seconds (default: 1.0)
  outbox_max_retries: 3,       # Max retry attempts before marking invalid (default: 3)
  outbox_max_age_hours: 24     # Max age before expiration (optional)
)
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
      ctx.storage.add_outbox_event(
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

### Data and content type

A Ruby String in the binary encoding (`Encoding::ASCII_8BIT`) is stored as bytes. Any other value is stored as JSON:

| `event_data` | Stored `data_type` | Default `content_type` |
|--------------|--------------------|------------------------|
| Any value other than a binary-encoded String | `json` | `application/json` |
| A String in `Encoding::ASCII_8BIT` | `binary` | `application/octet-stream` |

Pass `content_type:` to override the default:

```ruby
ctx.storage.add_outbox_event(
  event_id: "order-created-#{order_id}",
  event_type: 'order.created',
  event_source: 'order-service',
  event_data: { order_id: order_id },
  content_type: 'application/vnd.example.order+json'
)
```

For bytes, store the binary-encoded String and either omit `content_type` for `application/octet-stream` or pass the media type of the bytes:

```ruby
payload = File.binread('receipt.png')

ctx.storage.add_outbox_event(
  event_id: "receipt-uploaded-#{order_id}",
  event_type: 'receipt.uploaded',
  event_source: 'order-service',
  event_data: payload,
  content_type: 'image/png'
)
```

An explicit `data_type: Shikibu::DataType::BINARY` treats a String as bytes even when it is not binary-encoded. An explicit `data_type: Shikibu::DataType::JSON` serializes the value as JSON.

## CloudEvents Format

The relayer posts a structured CloudEvent (v1.0) with Content-Type `application/cloudevents+json`. `time` is the row's `created_at` in RFC 3339 UTC, and `datacontenttype` is the row's `content_type`.

JSON data with a JSON media type (`*/json` or `*/*+json`) is sent as its JSON value:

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

Bytes are sent as strict base64 in `data_base64`:

```json
{
  "specversion": "1.0",
  "id": "receipt-uploaded-123",
  "type": "receipt.uploaded",
  "source": "order-service",
  "datacontenttype": "image/png",
  "time": "2024-01-15T10:30:00Z",
  "data_base64": "iVBORw0KGgo="
}
```

With a media type that is not JSON, a JSON string is sent as that string, and any other JSON value is sent as its JSON text. For example, `{ "a": 1 }` with `content_type: 'text/plain'` is sent as `"data": "{\"a\":1}"`; a CloudEvents ingress reads it back as the string `{"a":1}`.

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
