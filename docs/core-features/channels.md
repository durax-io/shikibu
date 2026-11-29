# Channel API

Shikibu provides channel-based messaging for workflow-to-workflow communication, inspired by Erlang's mailbox pattern.

## Overview

Channels enable:

- **Decoupled communication** between workflows
- **Load balancing** with competing consumers
- **Broadcasting** to multiple subscribers
- **Direct messaging** to specific workflow instances

## Channel Modes

| Mode | Constant | Description |
|------|----------|-------------|
| Broadcast | `ChannelMode::BROADCAST` | All subscribers receive the message |
| Competing | `ChannelMode::COMPETING` | Each message goes to exactly one subscriber |
| Direct | `ChannelMode::DIRECT` | Send to a specific instance |

A direct channel (`send_to`, or a [targeted event](events/wait-event.md#targeted-event-delivery-shikibuinstanceid)) is the instance's mailbox: it keeps what is sent to it, so a direct receive also gets the messages sent before the instance subscribed.

## Basic Usage

### Subscribe and Receive

```ruby
def execute(worker_id:)
  # Subscribe to a channel
  subscribe('jobs', mode: :competing)

  loop do
    # Wait for a message (with timeout)
    message = begin
      receive('jobs', timeout: 60)
    rescue Shikibu::MessageTimeoutError
      # Timeout - check if should continue
      next if should_continue?
      break
    end

    # Process the message
    activity :process_job do
      JobProcessor.process(message[:job_id])
    end
  end

  { status: 'worker_stopped' }
end
```

### Publish

```ruby
def execute(order_id:)
  # Create an order
  order = activity :create_order do
    OrderService.create(order_id)
  end

  # Publish to notify other workflows
  publish('order_events', {
    type: 'order.created',
    order_id: order_id,
    created_at: Time.now.iso8601
  })

  { order: order }
end
```

## Broadcast Mode

All subscribed workflows receive the message:

```ruby
# Publisher workflow
def execute(...)
  publish('notifications', {
    type: 'system_alert',
    message: 'Maintenance in 5 minutes'
  })
end

# Subscriber workflows (all receive the message)
class AlertHandler < Shikibu::Workflow
  def execute(...)
    subscribe('notifications', mode: :broadcast)

    message = receive('notifications')
    # All AlertHandler instances receive this
  end
end
```

## Competing Mode

Only one subscriber receives each message (load balancing):

```ruby
# Producer workflow
def execute(orders:)
  orders.each do |order_id|
    publish('order_queue', { order_id: order_id })
  end
end

# Worker workflows (only one receives each order)
class OrderWorker < Shikibu::Workflow
  def execute(worker_id:)
    subscribe('order_queue', mode: :competing)

    loop do
      message = receive('order_queue', timeout: 30)
      activity :process do
        process_order(message[:order_id])
      end
    end
  rescue Shikibu::MessageTimeoutError
    { status: 'idle' } # No order for 30 seconds
  end
end
```

Receiving consumes the message: the claim, the history record and the removal of the message commit in one transaction, so at most one subscriber gets each message. Messages published while no subscriber is waiting stay in the channel until one receives them.

## Direct Messaging

Send a message directly to a specific workflow instance:

```ruby
# Coordinator workflow
def execute(...)
  # Start worker workflows
  worker_ids = 3.times.map do |i|
    Shikibu.run(WorkerWorkflow, worker_num: i)
  end

  # Send tasks directly to workers
  worker_ids.each_with_index do |worker_id, i|
    send_to(worker_id, 'tasks', { task_id: "task-#{i}" })
  end

  # Wait for results
  results = worker_ids.map do
    receive('results', timeout: 60)
  end

  { results: results }
end

# Worker workflow
class WorkerWorkflow < Shikibu::Workflow
  def execute(worker_num:)
    # Receive direct message
    task = receive('tasks', timeout: 300, mode: :direct)

    result = activity :process do
      process_task(task[:task_id])
    end

    # Send result back (would need coordinator's instance_id)
    publish('results', { worker: worker_num, result: result })

    { completed: true }
  end
end
```

## Non-Blocking Receive

Check for messages without blocking:

```ruby
def execute(...)
  subscribe('updates', mode: :broadcast)

  loop do
    # Check for message without waiting
    message = try_receive('updates')

    if message
      handle_update(message)
    else
      # Do other work
      activity :heartbeat do
        send_heartbeat
      end

      sleep(5)  # Wait before checking again
    end
  end
end
```

## Unsubscribe

Stop receiving messages from a channel:

```ruby
def execute(...)
  subscribe('channel_a')
  subscribe('channel_b')

  # Process some messages...

  # Stop listening to channel_a
  unsubscribe('channel_a')

  # Continue with only channel_b
  message = receive('channel_b')
end
```

## Message Format

Messages can be any JSON-serializable data, or bytes:

```ruby
# Hash
publish('events', { type: 'order.created', id: 123 })

# Array
publish('batch', [1, 2, 3, 4, 5])

# String
publish('logs', 'Something happened')

# Nested structures
publish('complex', {
  order: {
    id: 123,
    items: [
      { sku: 'ABC', qty: 2 },
      { sku: 'XYZ', qty: 1 }
    ]
  },
  metadata: {
    source: 'web',
    timestamp: Time.now.iso8601
  }
})

# Bytes: a String in the binary encoding
publish('thumbnails', File.binread('thumb.png'))
```

A String in the binary encoding (`ASCII-8BIT`, such as what `File.binread` or `String#b` returns) is published as bytes, not as JSON. A receive gets them as a String in the binary encoding, a workflow of Edda as `bytes`, and one of Romancy as a `[]byte`. Any other String is published as JSON text. The history records bytes in base64, and the replay returns the same bytes.

## Timeout Handling

```ruby
def execute(...)
  subscribe('jobs')

  # Wait up to 60 seconds for a message
  message = receive('jobs', timeout: 60)

  # Process message
  { status: 'processed', message: message.data }
rescue Shikibu::MessageTimeoutError
  # Timeout occurred
  activity :handle_timeout do
    NotificationService.alert('No jobs received in 60 seconds')
  end
  { status: 'timeout' }
end
```

`receive` raises `Shikibu::MessageTimeoutError` when the timeout expires; it never returns `nil`. The timeout is recorded, so a replay raises it again at the same point. Use `try_receive` for a non-blocking check that returns `nil`.

## Replay Safety

Called from workflow code, `publish`, `send_to` and `try_receive` are recorded steps. They run once, and a replay returns the recorded result instead of publishing or reading again. A run that lost its lock to another worker publishes nothing: the call raises `Shikibu::LockLostError`, the run is aborted (every later primitive raises `Shikibu::RunAbortedError`), and a later run replays the instance. Inside an `activity` block they run directly, and the activity is what is recorded; waiting subscribers are woken after the activity commits.

## Sealed Channels

A channel is open until a `channel_pub` or `channel_sub` capability is issued for it. From then on, publishing (or receiving) on it needs a valid token, passed as `capability_token:`:

```ruby
def execute(sub_token:)
  pub_token, _capability_id = Shikibu::Actors.issue_capability(ctx, 'channel_pub', 'orders')
  publish('orders', { order_id: 'A-1' }, capability_token: pub_token)

  # Receivers pass a channel_sub token the same way
  message = receive('orders', capability_token: sub_token)
  { order: message.data }
end
```

The seal also covers the direct channels under that name (`orders:<instance_id>`), so `send_to(target, 'orders', data)` needs the token too. A refused operation raises `Shikibu::ChannelPermissionError`. For `publish`, `send_to` and `try_receive` the refusal is recorded, so a replay raises it again.

A direct channel of another instance (`orders:{other_instance_id}`) is private: subscribing to, receiving from or reading it raises `Shikibu::ChannelPermissionError` whatever the seal state. Sending to it with `send_to` is allowed.

### Capabilities

- An expired grant still keeps the channel sealed: the expired token is rejected, and the cleanup never removes the newest grant of a channel.
- Only the instance that issued a capability can revoke it (`Shikibu::Actors.revoke_capability`), and only the holder of a name can unregister it; others get `Shikibu::NotOwnerError`. An unknown id or an unbound name is a no-op.
- `issue_capability(ctx, kind, target, expires_at: time)` issues an expiring capability.
- With a capability key (`Shikibu::App.new(capability_key: '...')` or the `DURAX_CAPABILITY_KEY` environment variable) tokens are `HMAC-SHA256(key, capability_id)` and are never written to history. Without a key the token is in the history in plain text. Use the same key on every worker and do not change it while instances that issued capabilities are alive.
- CloudEvents posted to a sealed channel need the token in the `capabilitytoken` attribute; see the [Rack page](../integrations/rack.md).

### Cursor Reads

`Shikibu::Tasks.read_channel_since(ctx, channel, message_id)` returns the messages after the cursor message and raises `Shikibu::CursorNotFoundError` when that message is not on the channel. `Shikibu::Tasks.read_channel_after(ctx, channel, after_id)` reads after a numeric message id (an Integer; `0` reads from the start) and keeps working after the cursor message is deleted. Returned messages carry `id` and `message_id`. A message of bytes has them in `data_binary`, a String in the binary encoding.

```ruby
messages = Shikibu::Tasks.read_channel_after(ctx, 'orders', 0)
next_cursor = messages.last[:id] unless messages.empty?
```

### Message Order

A channel's messages are read in the order of their ids, and a waiting subscriber is handed the oldest message it may receive, whichever publish woke it. On PostgreSQL and MySQL the ids of a channel also commit in that order: an insert into a channel takes the channel's insert lock until its transaction ends, so a reader never moves past a message that commits later. Publishes to one channel therefore commit one at a time, and an activity that publishes holds its channels until it commits.

Two transactions that publish to two channels in opposite orders can deadlock. The database aborts one of them: an activity attempt it aborts is restarted in a new transaction (not a retry), and a workflow-level `publish`, `send_to` or task call it aborts ends the run, which a later run replays.

## Use Cases

### Fan-out / Fan-in

```ruby
# Coordinator
def execute(items:)
  # Fan-out: distribute work
  items.each do |item|
    publish('work_queue', { item: item })
  end

  # Fan-in: collect results
  results = items.map do
    receive('results', timeout: 300)
  end

  { results: results.compact }
end

# Workers (multiple instances)
class Worker < Shikibu::Workflow
  def execute(...)
    subscribe('work_queue', mode: :competing)

    while (work = receive('work_queue', timeout: 30))
      result = activity :process do
        process(work[:item])
      end

      publish('results', result)
    end
  end
end
```

### Event-Driven Architecture

```ruby
# Order service
publish('events', {
  type: 'order.created',
  order_id: order_id,
  customer_id: customer_id
})

# Notification service (subscribes to events)
subscribe('events', mode: :broadcast)
event = receive('events')
if event[:type] == 'order.created'
  send_order_confirmation(event[:order_id])
end

# Analytics service (also subscribes)
subscribe('events', mode: :broadcast)
event = receive('events')
track_event(event)
```
