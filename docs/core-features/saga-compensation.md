# Saga Pattern & Compensation

The Saga pattern handles distributed transactions by breaking them into a series of steps, each with a compensation action that can undo its effects.

## Registering Compensations

Compensation functions are registered globally with `Shikibu.register_compensation`. This enables crash recovery - compensations can be re-executed after a crash using the registry.

```ruby
# Register compensation functions at startup
Shikibu.register_compensation(:refund_payment) do |ctx, order_id:|
  PaymentService.refund(order_id)
end

Shikibu.register_compensation(:release_inventory) do |ctx, order_id:|
  InventoryService.release(order_id)
end
```

## Basic Compensation

Use `on_failure` to register compensation actions within a workflow:

```ruby
class OrderSaga < Shikibu::Workflow
  workflow_name 'order_saga'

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

    # Step 3: Create shipping
    activity :create_shipping do
      ShippingService.create(order_id)
    end

    { status: 'completed' }
  end
end
```

## How Compensation Works

When an activity fails:

1. Shikibu catches the exception
2. Runs compensations in **reverse order** (LIFO)
3. Marks the workflow as `failed` (or `compensating` during execution)

```
Step 1: charge_payment     -> SUCCESS, register refund
Step 2: reserve_inventory  -> SUCCESS, register release
Step 3: create_shipping    -> FAILURE!

Compensation runs:
  2. InventoryService.release (Step 2's compensation)
  1. PaymentService.refund    (Step 1's compensation)

Workflow status: failed
```

## Compensation with Arguments

Capture values from activity results for compensation:

```ruby
# Register compensations with dynamic arguments
Shikibu.register_compensation(:refund_by_id) do |ctx, payment_id:|
  PaymentService.refund(payment_id)
end

Shikibu.register_compensation(:cancel_reservation) do |ctx, reservation_id:|
  InventoryService.cancel(reservation_id)
end

class OrderSaga < Shikibu::Workflow
  def execute(order_id:, amount:)
    payment = activity :charge do
      PaymentService.charge(order_id, amount)
    end
    # Use captured payment_id in compensation
    on_failure :refund_by_id, payment_id: payment[:id]

    reservation = activity :reserve do
      InventoryService.reserve(order_id)
    end
    on_failure :cancel_reservation, reservation_id: reservation[:id]

    # Continue...
  end
end
```

## Cancelling

An instance that is running its compensations (`compensating`) cannot be cancelled: `cancel_workflow` returns `false` and the compensations run to the end. `running`, `waiting_*` and `recurred` instances can be cancelled.

## Aborted Runs

A run that loses its lock, is shut down, or hits a database error inside a kernel primitive is aborted (a lost lock raises `Shikibu::LockLostError`, a database error `Shikibu::RunAbortedError`, which derives from `Exception`; do not rescue either). The instance is not failed and nothing is compensated: it stays `running` and a later run replays it.

## Crash Recovery

Compensations are persisted to the database, enabling recovery after crashes:

1. **Compensation registration**: When `on_failure` is called, the compensation name and arguments are stored in the database
2. **Crash during compensation**: If the process crashes while running compensations, the workflow is in `compensating` status
3. **Recovery on restart**: When the workflow resumes, Shikibu checks the status and re-executes remaining compensations from the registry
4. **Idempotency**: Already-executed compensations (recorded in history) are skipped

```ruby
# Example: crash recovery flow
# 1. Workflow fails at step 3
# 2. Compensation for step 2 executes successfully
# 3. Process crashes before step 1 compensation
# 4. On restart, Shikibu:
#    - Sees workflow in 'compensating' status
#    - Loads compensations from DB
#    - Skips step 2 compensation (already in history)
#    - Executes step 1 compensation
#    - Marks workflow as 'failed'
```

## Partial Saga

Only register compensations for steps that need rollback:

```ruby
Shikibu.register_compensation(:refund_order) do |ctx, order_id:|
  PaymentService.refund(order_id)
end

class OrderSaga < Shikibu::Workflow
  def execute(order_id:)
    # Step 1: Log (no rollback needed)
    activity :log_start do
      AuditLog.record("Starting order #{order_id}")
    end
    # No on_failure - logging doesn't need compensation

    # Step 2: Payment (needs rollback)
    activity :charge do
      PaymentService.charge(order_id)
    end
    on_failure :refund_order, order_id: order_id

    # Step 3: Notification (no rollback needed)
    activity :notify do
      NotificationService.send(order_id)
    end
    # No on_failure - already sent, can't unsend
  end
end
```

## Nested Compensations

Handle complex scenarios with different compensations per phase:

```ruby
Shikibu.register_compensation(:void_authorization) do |ctx, order_id:|
  PaymentService.void_authorization(order_id)
end

Shikibu.register_compensation(:refund_captured) do |ctx, order_id:|
  PaymentService.refund(order_id)
end

Shikibu.register_compensation(:deallocate_stock) do |ctx, order_id:|
  WarehouseService.deallocate(order_id)
end

class OrderSaga < Shikibu::Workflow
  def execute(order_id:)
    # Phase 1: Payment
    activity :authorize_payment do
      PaymentService.authorize(order_id)
    end
    on_failure :void_authorization, order_id: order_id

    activity :capture_payment do
      PaymentService.capture(order_id)
    end
    on_failure :refund_captured, order_id: order_id  # Different from void

    # Phase 2: Fulfillment
    activity :allocate_stock do
      WarehouseService.allocate(order_id)
    end
    on_failure :deallocate_stock, order_id: order_id

    activity :ship_order do
      WarehouseService.ship(order_id)
    end
    # No compensation - can't unship!
    # Handle this case differently (e.g., return process)
  end
end
```

## Saga with Timeouts

Combine saga pattern with event waiting:

```ruby
Shikibu.register_compensation(:delete_pending_order) do |ctx, order_id:|
  OrderService.delete(order_id)
end

class OrderSaga < Shikibu::Workflow
  def execute(order_id:)
    # Create pending order
    activity :create_order do
      OrderService.create(order_id, status: 'pending')
    end
    on_failure :delete_pending_order, order_id: order_id

    # Wait for payment confirmation
    event = wait_event('payment.confirmed', timeout: 24 * 60 * 60)

    if event.nil?
      # Timeout - this triggers compensation
      raise Shikibu::TimeoutError, "Payment not received within 24 hours"
    end

    # Continue with confirmed payment
    activity :complete_order do
      OrderService.complete(order_id)
    end

    { status: 'completed' }
  end
end
```

## Best Practices

### 1. Make Compensations Idempotent

```ruby
Shikibu.register_compensation(:refund_idempotent) do |ctx, order_id:|
  # Use idempotency key
  PaymentService.refund(
    order_id,
    idempotency_key: "refund-#{order_id}"
  )
end
```

### 2. Log Compensation Actions

```ruby
Shikibu.register_compensation(:refund_with_log) do |ctx, order_id:|
  Rails.logger.info "Compensating: refunding order #{order_id}"
  PaymentService.refund(order_id)
end
```

### 3. Handle Compensation Failures

If a compensation fails, the workflow still ends up in `failed` state. Consider:

- Retry logic in compensation code
- Alerting/monitoring for failed compensations
- Manual intervention processes

### 4. Keep Compensations Simple

```ruby
# Good - simple, focused compensation
Shikibu.register_compensation(:refund_simple) do |ctx, order_id:|
  PaymentService.refund(order_id)
end

# Avoid - complex logic in compensation
# Keep business logic minimal in compensations
```

### 5. Register Compensations at Startup

```ruby
# config/initializers/shikibu_compensations.rb
Shikibu.register_compensation(:refund_payment) { |ctx, order_id:| ... }
Shikibu.register_compensation(:cancel_reservation) { |ctx, reservation_id:| ... }
Shikibu.register_compensation(:release_inventory) { |ctx, order_id:| ... }
```

## Saga vs Two-Phase Commit

| Saga Pattern | Two-Phase Commit |
|--------------|------------------|
| Eventually consistent | Strongly consistent |
| Works across services | Requires coordinator |
| Compensations on failure | Rollback on any failure |
| Better for microservices | Better for single database |
| Shikibu's approach | Not supported |
