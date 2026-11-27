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

# Mount the middleware
run Shikibu::Middleware::RackApp.new(Shikibu.app)
```

### With Sinatra

```ruby
require 'sinatra'
require 'shikibu'

Shikibu.configure do |config|
  config.database_url = ENV['DATABASE_URL']
  config.service_name = 'sinatra-app'
end

# Mount at /cloudevents
use Shikibu::Middleware::RackApp, Shikibu.app, path: '/cloudevents'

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
  mount Shikibu::Middleware::RackApp.new(Shikibu.app), at: '/cloudevents'

  root to: 'home#index'
end
```

## CloudEvents Format

The middleware accepts CloudEvents in structured content mode:

```http
POST /cloudevents HTTP/1.1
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

### Optional Fields

| Field | Description |
|-------|-------------|
| `time` | Event timestamp (ISO 8601) |
| `data` | Event payload |
| `datacontenttype` | Content type of data |
| `subject` | Event subject |

## Event Handling

### Waking Waiting Workflows

Events wake workflows waiting with `wait_event`:

```ruby
# Workflow waits for payment
payment = wait_event('payment.confirmed', timeout: 3600)

# HTTP request sends the event
# POST /cloudevents
# {"type": "payment.confirmed", "data": {"amount": 99.99}}

# Workflow resumes with the event data
```

### Event Handler Workflows

Mark workflows as event handlers to start new instances:

```ruby
class OrderEventHandler < Shikibu::Workflow
  workflow_name 'order_event_handler'
  event_handler true  # Enables automatic start on event

  def execute(event_type:, event_data:)
    case event_type
    when 'order.created'
      activity :process do
        OrderService.process(event_data['order_id'])
      end
    end
  end
end
```

### Sealed Channels

If the destination channel (the event `type`, or `type:{instance_id}` for a targeted event) is sealed by a `channel_pub` capability, the event needs a valid token in the `capabilitytoken` extension attribute. In binary mode send it as the `ce-capabilitytoken` header. Without a valid token the endpoint answers HTTP 403 and publishes nothing:

```json
{"error": "...", "error_type": "Forbidden", "retryable": false}
```

The attribute is not stored with the event.

## Response Codes

| Code | Meaning |
|------|---------|
| 200 | Event accepted and processed |
| 400 | Invalid CloudEvents format |
| 403 | Sealed channel and no valid `capabilitytoken` |
| 500 | Internal error |

## Path Configuration

Mount at a custom path:

```ruby
# Mount at /webhooks/cloudevents
app = Shikibu::Middleware::RackApp.new(Shikibu.app, path: '/webhooks/cloudevents')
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

# CloudEvents endpoint
map '/cloudevents' do
  run Shikibu::Middleware::RackApp.new(Shikibu.app)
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
use Shikibu::Middleware::RackApp, Shikibu.app
```

## Sending Events from External Systems

### cURL

```bash
curl -X POST http://localhost:9292/cloudevents \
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

HTTP.post('http://localhost:9292/cloudevents',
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

requests.post('http://localhost:9292/cloudevents',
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
  "error": "Invalid CloudEvents format",
  "details": "Missing required field: type"
}
```

### Processing Error

```json
// Response 500
{
  "error": "Event processing failed",
  "details": "Database connection error"
}
```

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
use Shikibu::Middleware::RackApp, Shikibu.app
```
