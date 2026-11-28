# Rack Middleware

Shikibu provides a Rack middleware for receiving CloudEvents via HTTP.

## Overview

The Rack middleware:

- Accepts CloudEvents via HTTP POST
- Validates CloudEvents format
- Dispatches events to waiting workflows
- Starts new workflows for event handler types

## Basic Setup

### With Rack

```ruby
# config.ru
require 'shikibu'

# Configure Shikibu
Shikibu.configure do |config|
  config.database_url = ENV['DATABASE_URL']
  config.service_name = 'my-service'
end

# The workflows that events start (event handlers)
Shikibu.app.register OrderCreated

# POST /events (or /shikibu/events) takes CloudEvents
run Shikibu::Middleware::RackApp.new
```

`RackApp.new` takes no Shikibu app: it uses `Shikibu.app`. Its only argument is the Rack app that gets the requests it does not answer (see [Paths](#paths)).

### With Sinatra

```ruby
require 'sinatra'
require 'shikibu'

Shikibu.configure do |config|
  config.database_url = ENV['DATABASE_URL']
  config.service_name = 'sinatra-app'
end

# Answers POST /events and the health checks, passes the other requests on
use Shikibu::Middleware::RackApp

get '/' do
  'Hello World'
end
```

### With Hanami

```ruby
# config/routes.rb
require 'shikibu'

Shikibu.configure do |config|
  config.database_url = ENV['DATABASE_URL']
  config.service_name = 'hanami-app'
end

Hanami.app.routes do
  # POST /shikibu/events
  mount Shikibu::Middleware::RackApp.new, at: '/shikibu'

  root to: 'home#index'
end
```

## CloudEvents Format

The middleware reads both content modes of the CloudEvents HTTP binding. A request with `Content-Type: application/cloudevents+json` is in structured mode: the body is the event. A request with a `ce-specversion` header is in binary mode: the attributes are its `ce-*` headers, the body is the data, and the `Content-Type` is the event's `datacontenttype`. The body of any other request is read as a structured event. The batched mode (`application/cloudevents-batch+json`) is not supported.

```http
POST /events HTTP/1.1
Host: example.com
Content-Type: application/cloudevents+json

{
  "specversion": "1.0",
  "type": "order.created",
  "source": "/orders",
  "id": "event-123",
  "time": "2025-01-01T00:00:00Z",
  "data": {
    "order_id": "ORD-123",
    "amount": 99.99
  }
}
```

### Required Fields

| Field | Description |
|-------|-------------|
| `specversion` | CloudEvents version (must be "1.0") |
| `type` | Event type (e.g., "order.created") |
| `source` | Event source URI |
| `id` | Unique event ID |

An event without one of them is answered with HTTP 400 (not retryable), and nothing is stored.

### Optional Fields

| Field | Description |
|-------|-------------|
| `time` | Event timestamp (ISO 8601) |
| `data` | Event payload |
| `datacontenttype` | Content type of data |
| `subject` | Event subject |

### The Event's Data

The middleware reads the event's data by its `datacontenttype` (without parameters), the same way in both content modes:

| `datacontenttype` | The data is |
|-------------------|-------------|
| JSON (`*/json`, `*/*+json`) | its JSON value |
| `text/*` | its text (a UTF-8 String) if it is UTF-8, otherwise its bytes |
| anything else | its bytes, a String in the binary encoding (`ASCII-8BIT`) |
| none, structured mode | the JSON value of `data`, or the bytes of `data_base64` |
| none, binary mode | the body's JSON value if it is JSON, otherwise its bytes |

- In structured mode, `data_base64` is decoded and then read by the type: with `application/json`, it is a JSON value.
- With a type that is not JSON, the `data` member is the text of the data and must be a string. With `application/xml`, `"data": "<a/>"` is the bytes `<a/>`.
- Empty data, an empty body or an empty `data_base64` is no data (`nil`).
- Data that its type says is JSON but is not JSON, a `data` member that is not a string with a type that is not JSON, and a `data_base64` that is not base64 are answered with HTTP 400 (not retryable), and nothing is stored.

Bytes are stored as bytes (a binary message), which a workflow of Edda receives as `bytes` and one of Romancy as a `[]byte`.

## Event Handling

### Waking Waiting Workflows

Events wake workflows waiting with `wait_event`:

```ruby
# Workflow waits for payment
payment = wait_event('payment.confirmed', timeout: 3600)

# HTTP request sends the event
# POST /events
# {"specversion": "1.0", "type": "payment.confirmed", "source": "/payments",
#  "id": "pay-1", "data": {"amount": 99.99}}

# Workflow resumes with the event data
```

### Event Handler Workflows

Mark workflows as event handlers to start new instances:

```ruby
class OrderCreated < Shikibu::Workflow
  workflow_name 'order.created'  # The event type it handles
  event_handler true             # Enables automatic start on event

  # The event's data gives the keyword arguments
  def execute(order_id:, amount:)
    activity :process do
      OrderService.process(order_id)
    end
  end
end
```

An event of type `order.created` starts a new instance. A targeted event (`shikibuinstanceid`) starts none: it is stored on the target instance's direct channel `type:{instance_id}`, where `wait_event` in that instance receives it (see [Targeted Event Delivery](../core-features/events/wait-event.md#targeted-event-delivery-shikibuinstanceid)).

### Sealed Channels

If the destination channel (the event `type`, or `type:{instance_id}` for a targeted event) is sealed by a `channel_pub` capability, the event needs a valid token in the `capabilitytoken` extension attribute. In binary mode send it as the `ce-capabilitytoken` header. Without a valid token the endpoint answers HTTP 403 and publishes nothing:

```json
{"error": "...", "error_type": "Forbidden", "retryable": false}
```

The attribute is not stored with the event.

### How the Event Is Stored

The endpoint stores the event as one message on its channel, in the form that the endpoints of Edda and Romancy store too, so a workflow of any of them receives it. The message's data is the event's data: JSON, or bytes (see [Message Format](../core-features/channels.md#message-format)). Its metadata holds the event's attributes under `ce_` keys: `ce_specversion`, `ce_id`, `ce_source` and `ce_type`, those of `ce_time`, `ce_datacontenttype`, `ce_dataschema` and `ce_subject` that the event has, and `ce_extensions`, the extension attributes except `capabilitytoken`. `wait_event` returns the message, and its `cloudevent` reads the attributes (see [Event Attributes](../core-features/events/wait-event.md#event-attributes)).

## Response Codes

| Code | Meaning |
|------|---------|
| 202 | Event stored |
| 400 | Unreadable event, or a required attribute (`specversion`, `id`, `source`, `type`) missing (not retryable) |
| 403 | Sealed channel and no valid `capabilitytoken` (not retryable) |
| 500 | The event could not be stored (retryable) |

The endpoint answers 202 once the event is stored: its channel message, and an instance of the workflow that handles its type. The first run of that workflow and the delivery to a targeted instance run before the answer, but their errors do not change it. A workflow that fails in its first run has still accepted the event, and its instance is `failed`. A delivery that fails leaves the message pending, and the worker delivers it. Both errors are written to stderr.

Events are delivered at least once: a sender that retries after a 500 or a lost answer can store the same event twice. A workflow that must not handle an event twice deduplicates on an id it receives. A workflow that waits for the event finds the CloudEvent `id` in `event.cloudevent[:id]` (see [Event Attributes](../core-features/events/wait-event.md#event-attributes)); a workflow that the event starts gets only its `data`, so the sender puts an id there.

## Paths

The middleware answers these paths below the point where it is mounted, and passes every other request to the next Rack app (404 when there is none):

| Path | |
|------|--|
| `POST /events`, `POST /shikibu/events` | CloudEvents |
| `GET /health`, `/health/live`, `/health/ready` (also under `/shikibu/`) | Health checks |
| `/shikibu/workflows/{id}/status`, `/result`, `POST .../cancel` | Workflow status, result and cancellation |

It has no path option. To put the endpoint under a prefix, mount it there:

```ruby
# POST /webhooks/events
map '/webhooks' do
  run Shikibu::Middleware::RackApp.new
end
```

## Combining with Other Middleware

```ruby
# config.ru
require 'shikibu'

Shikibu.configure do |config|
  config.database_url = ENV['DATABASE_URL']
  config.service_name = 'my-service'
end

# Logging
use Rack::Logger

# CloudEvents endpoint: POST /cloudevents/events
map '/cloudevents' do
  run Shikibu::Middleware::RackApp.new
end

# Main application
map '/' do
  run MyApp
end
```

## Authentication

Add authentication before the Shikibu middleware:

```ruby
class AuthMiddleware
  def initialize(app)
    @app = app
  end

  def call(env)
    # Check API key
    api_key = env['HTTP_X_API_KEY']
    unless valid_api_key?(api_key)
      return [401, {'Content-Type' => 'application/json'}, ['{"error": "Unauthorized"}']]
    end

    @app.call(env)
  end

  private

  def valid_api_key?(key)
    key == ENV['SHIKIBU_API_KEY']
  end
end

# Stack the middleware
use AuthMiddleware
run Shikibu::Middleware::RackApp.new
```

## Sending Events from External Systems

### cURL

```bash
curl -X POST http://localhost:9292/events \
  -H "Content-Type: application/cloudevents+json" \
  -d '{
    "specversion": "1.0",
    "type": "order.created",
    "source": "/external-system",
    "id": "evt-123",
    "data": {
      "order_id": "ORD-123"
    }
  }'
```

### Ruby (with HTTP gem)

```ruby
require 'http'
require 'json'

HTTP.post('http://localhost:9292/events',
  headers: { 'Content-Type' => 'application/cloudevents+json' },
  body: {
    specversion: '1.0',
    type: 'order.created',
    source: '/my-app',
    id: SecureRandom.uuid,
    data: { order_id: 'ORD-123' }
  }.to_json
)
```

### Python

```python
import requests
import uuid

requests.post('http://localhost:9292/events',
    headers={'Content-Type': 'application/cloudevents+json'},
    json={
        'specversion': '1.0',
        'type': 'order.created',
        'source': '/python-app',
        'id': str(uuid.uuid4()),
        'data': {'order_id': 'ORD-123'}
    }
)
```

## Error Handling

### Invalid Event Format

```json
// Response 400
{
  "error": "Invalid CloudEvent: missing type",
  "error_type": "BadRequest",
  "retryable": false
}
```

### Storage Error

```json
// Response 500
{
  "error": "database unreachable",
  "error_type": "Sequel::DatabaseConnectionError",
  "retryable": true
}
```

`error_type` is the class of the exception. Retry a response whose `retryable` is true.

## Logging

Enable request logging:

```ruby
class LoggingMiddleware
  def initialize(app, logger)
    @app = app
    @logger = logger
  end

  def call(env)
    start = Time.now
    status, headers, body = @app.call(env)
    duration = Time.now - start

    @logger.info "CloudEvent: #{env['REQUEST_METHOD']} #{env['PATH_INFO']} - #{status} (#{duration.round(3)}s)"

    [status, headers, body]
  end
end

use LoggingMiddleware, Logger.new(STDOUT)
run Shikibu::Middleware::RackApp.new
```
