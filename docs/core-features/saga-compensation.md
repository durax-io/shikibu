# Saga Pattern & Compensation

The Saga pattern handles distributed transactions by breaking them into a series of steps, each with a compensation action that can undo its effects.

## Basic Compensation

Register compensation actions with `on_failure`:

```ruby
class OrderSaga < Shikibu::Workflow
  workflow_name 'order_saga'

  def execute(order_id:, amount:)
    # Step 1: Charge payment
    activity :charge_payment do
      PaymentService.charge(order_id, amount)
    end
    on_failure { PaymentService.refund(order_id) }

    # Step 2: Reserve inventory
    activity :reserve_inventory do
      InventoryService.reserve(order_id)
    end
    on_failure { InventoryService.release(order_id) }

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

## Compensation Execution

Compensations are tracked and persisted, ensuring they run even after crashes:

```ruby
def execute(order_id:)
  activity :step_a do
    ServiceA.do_something
  end
  on_failure { ServiceA.undo }

  activity :step_b do
    ServiceB.do_something
  end
  on_failure { ServiceB.undo }

  # If crash happens here and workflow restarts,
  # compensations are still available in the database

  activity :step_c do
    raise "Something went wrong!"
  end

  # Compensations run: ServiceB.undo, ServiceA.undo
end
```

## Compensation with Arguments

Capture values for compensation:

```ruby
def execute(order_id:, amount:)
  payment_id = activity :charge do
    PaymentService.charge(order_id, amount)
  end

  # Use captured payment_id in compensation
  on_failure { PaymentService.refund(payment_id) }

  reservation_id = activity :reserve do
    InventoryService.reserve(order_id)
  end

  on_failure { InventoryService.cancel(reservation_id) }

  # Continue...
end
```

## Partial Saga

Only register compensations for steps that need rollback:

```ruby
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
  on_failure { PaymentService.refund(order_id) }

  # Step 3: Notification (no rollback needed)
  activity :notify do
    NotificationService.send(order_id)
  end
  # No on_failure - already sent, can't unsend
end
```

## Nested Compensations

Handle complex scenarios with nested compensations:

```ruby
def execute(order_id:)
  # Phase 1: Payment
  activity :authorize_payment do
    PaymentService.authorize(order_id)
  end
  on_failure { PaymentService.void_authorization(order_id) }

  activity :capture_payment do
    PaymentService.capture(order_id)
  end
  on_failure { PaymentService.refund(order_id) }  # Different from void

  # Phase 2: Fulfillment
  activity :allocate_stock do
    WarehouseService.allocate(order_id)
  end
  on_failure { WarehouseService.deallocate(order_id) }

  activity :ship_order do
    WarehouseService.ship(order_id)
  end
  # No compensation - can't unship!
  # Handle this case differently (e.g., return process)
end
```

## Saga with Timeouts

Combine saga pattern with event waiting:

```ruby
def execute(order_id:)
  # Create pending order
  activity :create_order do
    OrderService.create(order_id, status: 'pending')
  end
  on_failure { OrderService.delete(order_id) }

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
```

## Best Practices

### 1. Make Compensations Idempotent

```ruby
on_failure do
  # Use idempotency key
  PaymentService.refund(
    order_id,
    idempotency_key: "refund-#{order_id}"
  )
end
```

### 2. Log Compensation Actions

```ruby
on_failure do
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
on_failure { PaymentService.refund(order_id) }

# Avoid - complex logic in compensation
on_failure do
  if some_condition
    # Complex branching...
  end
end
```

## Saga vs Two-Phase Commit

| Saga Pattern | Two-Phase Commit |
|--------------|------------------|
| Eventually consistent | Strongly consistent |
| Works across services | Requires coordinator |
| Compensations on failure | Rollback on any failure |
| Better for microservices | Better for single database |
| Shikibu's approach | Not supported |
