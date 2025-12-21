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
| Competing | `ChannelMode::COMPETING` | Only one subscriber receives (round-robin) |
| Direct | `ChannelMode::DIRECT` | Send to a specific instance |

## Basic Usage

### Subscribe and Receive

```ruby
def execute(worker_id:)
  # Subscribe to a channel
  subscribe('jobs', mode: :competing)

  loop do
    # Wait for a message (with timeout)
    message = receive('jobs', timeout: 60)

    if message.nil?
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

    while (message = receive('order_queue', timeout: 30))
      activity :process do
        process_order(message[:order_id])
      end
    end
  end
end
```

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

Messages can be any JSON-serializable data:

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
```

## Timeout Handling

```ruby
def execute(...)
  subscribe('jobs')

  # Wait up to 60 seconds for a message
  message = receive('jobs', timeout: 60)

  if message.nil?
    # Timeout occurred
    activity :handle_timeout do
      NotificationService.alert('No jobs received in 60 seconds')
    end
    return { status: 'timeout' }
  end

  # Process message
  { status: 'processed', message: message }
end
```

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
