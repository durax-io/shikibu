# Quick Start

This guide walks you through creating your first durable workflow with Shikibu.

## Your First Workflow

Create a simple order processing workflow:

```ruby
require 'shikibu'

# Register compensation functions (called when workflow fails)
Shikibu.register_compensation(:refund_payment) do |_ctx, order_id:|
  PaymentService.refund(order_id)
end

# Define a workflow by inheriting from Shikibu::Workflow
class OrderWorkflow < Shikibu::Workflow
  workflow_name 'order_workflow'

  def execute(order_id:, amount:)
    # Activities are tracked and replayed on crash recovery
    payment = activity :process_payment do
      PaymentService.charge(order_id, amount)
    end

    # Register compensation for rollback on failure
    on_failure :refund_payment, order_id: order_id

    # Continue with more activities
    shipping = activity :create_shipping do
      ShippingService.create_label(order_id)
    end

    {
      order_id: order_id,
      payment: payment,
      shipping: shipping,
      status: 'completed'
    }
  end
end

# Configure Shikibu
Shikibu.configure do |config|
  config.database_url = 'sqlite://workflow.db'
  config.service_name = 'order-service'
  config.auto_migrate = true
end

# Start a workflow
instance_id = Shikibu.run(OrderWorkflow, order_id: 'ORD-123', amount: 99.99)
puts "Started workflow: #{instance_id}"

# Check status
status = Shikibu.status(instance_id)
puts "Status: #{status}"

# Get result (when completed)
result = Shikibu.result(instance_id)
puts "Result: #{result}"
```

## Running the Worker

Shikibu needs a background worker to process workflows. Create a worker script:

```ruby
# worker.rb
require 'shikibu'
require_relative 'workflows/order_workflow'

Shikibu.configure do |config|
  config.database_url = ENV['DATABASE_URL'] || 'sqlite://workflow.db'
  config.service_name = 'order-service'
  config.auto_migrate = true
end

# Start the worker (blocks until interrupted)
worker = Shikibu::Worker.new(Shikibu.app)
worker.start
```

Run with:

```bash
ruby worker.rb
```

## Understanding Activities

Activities are the units of work that get tracked and replayed:

```ruby
def execute(order_id:, amount:)
  # Each activity is identified by name + counter
  # activity_id = "process_payment:1"
  result = activity :process_payment do
    # This block only runs once, even after crashes
    # On replay, the cached result is returned
    PaymentService.charge(order_id, amount)
  end

  result
end
```

**What happens on crash?**

1. Worker crashes after `process_payment` completes
2. Worker restarts and picks up the workflow
3. Replay engine finds `process_payment:1` in history
4. Returns cached result instead of re-executing
5. Workflow continues from where it left off

## Adding Compensation (Saga Pattern)

Register compensation functions and use `on_failure` to register rollback actions:

```ruby
# Register compensations at startup
Shikibu.register_compensation(:refund_payment) do |_ctx, order_id:|
  PaymentService.refund(order_id)
end

Shikibu.register_compensation(:release_inventory) do |_ctx, order_id:|
  InventoryService.release(order_id)
end

# In your workflow
def execute(order_id:, amount:)
  # Step 1: Charge payment
  activity :charge_payment do
    PaymentService.charge(order_id, amount)
  end
  on_failure :refund_payment, order_id: order_id

  # Step 2: Reserve inventory
  activity :reserve_inventory do
    InventoryService.reserve(order_id)
  end
  on_failure :release_inventory, order_id: order_id

  # Step 3: Create shipping (might fail)
  activity :create_shipping do
    ShippingService.create(order_id)  # If this fails...
  end
  # ...compensations run in reverse order:
  # 1. InventoryService.release
  # 2. PaymentService.refund

  { status: 'completed' }
end
```

## Using Events and Timers

Wait for external events or specific times:

```ruby
def execute(order_id:)
  # Create the order
  activity :create_order do
    OrderService.create(order_id)
  end

  # Wait for payment confirmation (max 24 hours)
  event = wait_event('payment.confirmed', timeout: 24 * 60 * 60)

  if event.nil?
    # Timeout - cancel the order
    activity :cancel_order do
      OrderService.cancel(order_id)
    end
    return { status: 'cancelled', reason: 'payment_timeout' }
  end

  # Payment received - complete the order
  activity :complete_order do
    OrderService.complete(order_id)
  end

  { status: 'completed', payment: event }
end
```

Wait for a specific time:

```ruby
def execute(campaign_id:, end_date:)
  # Wait until campaign ends
  sleep_until(end_date)

  # Process results
  activity :process_results do
    CampaignService.process(campaign_id)
  end
end
```

## Next Steps

- [Core Concepts](concepts.md) - Deep dive into workflows, activities, and replay
- [Saga Pattern](../core-features/saga-compensation.md) - Learn about compensation
- [Channel API](../core-features/channels.md) - Workflow-to-workflow communication
- [Rails Integration](../integrations/rails.md) - Use with Ruby on Rails
