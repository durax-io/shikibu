# Saga Pattern Example

Complete examples of the Saga pattern for distributed transactions.

## E-commerce Order Saga

A full order processing workflow with compensation:

```ruby
# config/initializers/shikibu_compensations.rb
# Register all compensation functions at startup

Shikibu.register_compensation(:release_inventory) do |ctx, reservation_id:|
  InventoryService.release(reservation_id)
end

Shikibu.register_compensation(:void_payment_auth) do |ctx, authorization_id:|
  PaymentService.void(authorization_id)
end

Shikibu.register_compensation(:refund_payment) do |ctx, transaction_id:|
  PaymentService.refund(transaction_id)
end
```

```ruby
# app/workflows/order_saga.rb
class OrderSaga < Shikibu::Workflow
  workflow_name 'order_saga'

  def execute(order_id:, user_id:, items:, payment_method:)
    # Step 1: Validate order
    order = activity :validate_order do
      OrderValidator.validate(items: items, user_id: user_id)
    end

    # Step 2: Reserve inventory
    reservation = activity :reserve_inventory do
      InventoryService.reserve(items)
    end
    on_failure :release_inventory, reservation_id: reservation[:reservation_id]

    # Step 3: Authorize payment
    auth = activity :authorize_payment do
      PaymentService.authorize(
        user_id: user_id,
        amount: order[:total],
        payment_method: payment_method
      )
    end
    on_failure :void_payment_auth, authorization_id: auth[:authorization_id]

    # Step 4: Capture payment
    payment = activity :capture_payment do
      PaymentService.capture(auth[:authorization_id])
    end
    on_failure :refund_payment, transaction_id: payment[:transaction_id]

    # Step 5: Create shipping
    shipping = activity :create_shipping do
      ShippingService.create_shipment(
        order_id: order_id,
        items: items,
        user_id: user_id
      )
    end
    # Note: No compensation - can't unship!
    # Would need a separate return process

    # Step 6: Send confirmation
    activity :send_confirmation do
      NotificationService.send_order_confirmation(
        user_id: user_id,
        order_id: order_id,
        shipping: shipping
      )
    end

    # Step 7: Update order status
    activity :update_order do
      OrderService.update_status(order_id, 'completed')
    end

    {
      order_id: order_id,
      status: 'completed',
      reservation: reservation,
      payment: payment,
      shipping: shipping
    }
  end
end
```

## Travel Booking Saga

Book flight, hotel, and car with compensation:

```ruby
# Register compensations
Shikibu.register_compensation(:cancel_flight) do |ctx, booking_id:|
  FlightService.cancel(booking_id)
end

Shikibu.register_compensation(:cancel_hotel) do |ctx, booking_id:|
  HotelService.cancel(booking_id)
end

Shikibu.register_compensation(:cancel_car) do |ctx, booking_id:|
  CarRentalService.cancel(booking_id)
end

Shikibu.register_compensation(:refund_travel_payment) do |ctx, transaction_id:|
  PaymentService.refund(transaction_id)
end
```

```ruby
class TravelBookingSaga < Shikibu::Workflow
  workflow_name 'travel_booking'

  def execute(booking_id:, user_id:, trip:)
    results = {}

    # Book flight
    if trip[:flight]
      results[:flight] = activity :book_flight do
        FlightService.book(
          user_id: user_id,
          flight_id: trip[:flight][:id],
          passengers: trip[:passengers]
        )
      end
      on_failure :cancel_flight, booking_id: results[:flight][:booking_id]
    end

    # Book hotel
    if trip[:hotel]
      results[:hotel] = activity :book_hotel do
        HotelService.book(
          user_id: user_id,
          hotel_id: trip[:hotel][:id],
          check_in: trip[:hotel][:check_in],
          check_out: trip[:hotel][:check_out],
          rooms: trip[:hotel][:rooms]
        )
      end
      on_failure :cancel_hotel, booking_id: results[:hotel][:booking_id]
    end

    # Book car
    if trip[:car]
      results[:car] = activity :book_car do
        CarRentalService.book(
          user_id: user_id,
          car_type: trip[:car][:type],
          pickup_date: trip[:car][:pickup_date],
          return_date: trip[:car][:return_date],
          pickup_location: trip[:car][:location]
        )
      end
      on_failure :cancel_car, booking_id: results[:car][:booking_id]
    end

    # Charge customer (after all bookings succeed)
    total = calculate_total(results)
    payment = activity :charge_payment do
      PaymentService.charge(
        user_id: user_id,
        amount: total,
        description: "Travel booking #{booking_id}"
      )
    end
    on_failure :refund_travel_payment, transaction_id: payment[:transaction_id]

    # Send confirmation
    activity :send_confirmation do
      EmailService.send_booking_confirmation(
        user_id: user_id,
        booking_id: booking_id,
        details: results
      )
    end

    {
      booking_id: booking_id,
      status: 'confirmed',
      bookings: results,
      total: total
    }
  end

  private

  def calculate_total(results)
    total = 0
    total += results[:flight][:price] if results[:flight]
    total += results[:hotel][:price] if results[:hotel]
    total += results[:car][:price] if results[:car]
    total
  end
end
```

## Money Transfer Saga

Transfer money between accounts:

```ruby
# Register compensations
Shikibu.register_compensation(:reverse_debit) do |ctx, account_id:, amount:, reference:|
  AccountService.credit(account_id, amount, "Reversal: #{reference}")
end

Shikibu.register_compensation(:reverse_credit) do |ctx, account_id:, amount:, reference:|
  AccountService.debit(account_id, amount, "Reversal: #{reference}")
end
```

```ruby
class MoneyTransferSaga < Shikibu::Workflow
  workflow_name 'money_transfer'

  def execute(transfer_id:, from_account:, to_account:, amount:, currency:)
    # Validate accounts
    activity :validate_accounts do
      AccountService.validate(from_account)
      AccountService.validate(to_account)
    end

    # Check balance
    balance = activity :check_balance do
      AccountService.get_balance(from_account)
    end

    if balance < amount
      return {
        transfer_id: transfer_id,
        status: 'failed',
        reason: 'insufficient_funds'
      }
    end

    # Debit source account
    debit = activity :debit_account do
      AccountService.debit(
        account_id: from_account,
        amount: amount,
        reference: transfer_id
      )
    end
    on_failure :reverse_debit, account_id: from_account, amount: amount, reference: transfer_id

    # Credit destination account
    credit = activity :credit_account do
      AccountService.credit(
        account_id: to_account,
        amount: amount,
        reference: transfer_id
      )
    end
    on_failure :reverse_credit, account_id: to_account, amount: amount, reference: transfer_id

    # Record transfer
    activity :record_transfer do
      TransferService.record(
        id: transfer_id,
        from: from_account,
        to: to_account,
        amount: amount,
        currency: currency,
        debit_ref: debit[:reference],
        credit_ref: credit[:reference]
      )
    end

    # Notify both parties
    activity :send_notifications do
      NotificationService.send_transfer_notification(from_account, :debit, amount)
      NotificationService.send_transfer_notification(to_account, :credit, amount)
    end

    {
      transfer_id: transfer_id,
      status: 'completed',
      amount: amount,
      currency: currency
    }
  end
end
```

## Subscription Renewal Saga

Handle subscription renewal with payment retry:

```ruby
class SubscriptionRenewalSaga < Shikibu::Workflow
  workflow_name 'subscription_renewal'

  MAX_PAYMENT_ATTEMPTS = 3
  RETRY_DELAY_DAYS = [1, 3, 7]  # Days between retries

  def execute(subscription_id:, user_id:)
    # Get subscription details
    subscription = activity :get_subscription do
      SubscriptionService.get(subscription_id)
    end

    # Try to charge
    payment_attempts = 0
    payment_success = false
    payment_result = nil

    MAX_PAYMENT_ATTEMPTS.times do |attempt|
      payment_attempts = attempt + 1

      begin
        payment_result = activity :"charge_attempt_#{attempt}" do
          PaymentService.charge(
            user_id: user_id,
            amount: subscription[:price],
            description: "Subscription renewal: #{subscription_id}"
          )
        end
        payment_success = true
        break
      rescue PaymentService::PaymentFailed => e
        # Log the failure
        activity :"log_failure_#{attempt}" do
          SubscriptionService.log_payment_failure(subscription_id, e.message)
        end

        # Send notification
        activity :"notify_failure_#{attempt}" do
          EmailService.send_payment_failure(user_id, subscription, attempt + 1)
        end

        # Wait before retry (if not last attempt)
        if attempt < MAX_PAYMENT_ATTEMPTS - 1
          sleep(RETRY_DELAY_DAYS[attempt] * 24 * 60 * 60)
        end
      end
    end

    if payment_success
      # Extend subscription
      activity :extend_subscription do
        SubscriptionService.extend(
          subscription_id,
          duration: subscription[:billing_period]
        )
      end

      # Send success notification
      activity :send_renewal_confirmation do
        EmailService.send_renewal_confirmation(user_id, subscription)
      end

      {
        subscription_id: subscription_id,
        status: 'renewed',
        payment: payment_result,
        attempts: payment_attempts
      }
    else
      # Cancel subscription
      activity :cancel_subscription do
        SubscriptionService.cancel(subscription_id, reason: 'payment_failed')
      end

      # Send cancellation notification
      activity :send_cancellation_notice do
        EmailService.send_subscription_cancelled(user_id, subscription)
      end

      {
        subscription_id: subscription_id,
        status: 'cancelled',
        reason: 'payment_failed',
        attempts: payment_attempts
      }
    end
  end
end
```

## Testing Sagas

```ruby
# spec/workflows/order_saga_spec.rb
require 'rails_helper'

RSpec.describe OrderSaga do
  let(:app) do
    Shikibu::App.new(
      database_url: 'sqlite://test.db',
      service_name: 'test',
      auto_migrate: true
    )
  end

  before do
    # Register compensations for testing
    Shikibu.register_compensation(:release_inventory) do |ctx, reservation_id:|
      InventoryService.release(reservation_id)
    end
    Shikibu.register_compensation(:void_payment_auth) do |ctx, authorization_id:|
      PaymentService.void(authorization_id)
    end

    app.register(OrderSaga)
  end

  after do
    app.shutdown
    Shikibu.compensation_registry.clear
  end

  describe 'successful order' do
    it 'completes all steps' do
      allow(InventoryService).to receive(:reserve).and_return(reservation_id: 'res-123')
      allow(PaymentService).to receive(:authorize).and_return(authorization_id: 'auth-123')
      allow(PaymentService).to receive(:capture).and_return(transaction_id: 'txn-123')
      allow(ShippingService).to receive(:create_shipment).and_return(tracking: 'TRACK-123')

      instance_id = app.start_workflow(OrderSaga,
        order_id: 'order-1',
        user_id: 'user-1',
        items: [{ sku: 'ABC', qty: 1 }],
        payment_method: 'card-123'
      )

      worker = Shikibu::Worker.new(app)
      worker.run_once

      expect(app.get_result(instance_id)[:status]).to eq('completed')
    end
  end

  describe 'payment failure' do
    it 'runs compensations' do
      reservation = { reservation_id: 'res-123' }
      allow(InventoryService).to receive(:reserve).and_return(reservation)
      allow(PaymentService).to receive(:authorize).and_raise(PaymentService::PaymentFailed)

      # Expect compensation to be called
      expect(InventoryService).to receive(:release).with('res-123')

      instance_id = app.start_workflow(OrderSaga,
        order_id: 'order-1',
        user_id: 'user-1',
        items: [{ sku: 'ABC', qty: 1 }],
        payment_method: 'card-123'
      )

      worker = Shikibu::Worker.new(app)
      expect { worker.run_once }.to raise_error(PaymentService::PaymentFailed)

      expect(app.get_status(instance_id)).to eq('failed')
    end
  end
end
```

## Best Practices

1. **Order compensations carefully** - They run in reverse order
2. **Make compensations idempotent** - They might run multiple times
3. **Log compensation actions** - For debugging and auditing
4. **Handle partial failures** - Some compensations might fail
5. **Test failure scenarios** - Ensure compensations work correctly
6. **Consider timeout compensation** - Use `wait_event` with timeout and compensate on timeout
7. **Register compensations at startup** - Put them in initializers for crash recovery
