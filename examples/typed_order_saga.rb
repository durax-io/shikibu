# frozen_string_literal: true

# Example: Typed Order Processing Saga with Shikibu + dry-struct
#
# This example demonstrates how to use dry-struct for type-safe
# workflow input/output and activity return types.
#
# Run with:
#   ruby examples/typed_order_saga.rb

require_relative '../lib/shikibu'
require 'dry-struct'

# Define types module for dry-struct
module Types
  include Dry.Types()
end

# ============================================================
# Type Definitions
# ============================================================

# Address value object
class Address < Dry::Struct
  attribute :street, Types::String
  attribute :city, Types::String
  attribute :zip, Types::String
  attribute :country, Types::String.default('Japan')
end

# Order input with validation and coercion
class OrderInput < Dry::Struct
  attribute :order_id, Types::String
  attribute :amount, Types::Coercible::Decimal
  attribute :quantity, Types::Coercible::Integer.default(1)
  attribute :address, Address
end

# Reservation result
class ReservationResult < Dry::Struct
  attribute :reservation_id, Types::String
  attribute :quantity, Types::Coercible::Integer
  attribute :reserved_at, Types::String
end

# Payment result
class PaymentResult < Dry::Struct
  attribute :payment_id, Types::String
  attribute :amount, Types::Coercible::Decimal
  attribute :status, Types::String
end

# Shipping result
class ShippingResult < Dry::Struct
  attribute :tracking_number, Types::String
  attribute :estimated_delivery, Types::String
end

# Order result (workflow output)
class OrderResult < Dry::Struct
  attribute :order_id, Types::String
  attribute :status, Types::String
  attribute :total, Types::Coercible::Decimal
  attribute :tracking_number, Types::String.optional
end

# ============================================================
# Simulated Services
# ============================================================

module InventoryService
  def self.reserve(order_id, quantity)
    puts "  [Inventory] Reserving #{quantity} items for order #{order_id}"
    ReservationResult.new(
      reservation_id: "res-#{rand(1000)}",
      quantity: quantity,
      reserved_at: Time.now.iso8601
    )
  end

  def self.cancel(reservation_id)
    puts "  [Inventory] Cancelling reservation #{reservation_id}"
  end
end

module PaymentService
  def self.charge(order_id, amount)
    puts "  [Payment] Charging #{amount} for order #{order_id}"
    # Simulate occasional failure
    raise 'Payment declined' if rand < 0.1

    PaymentResult.new(
      payment_id: "pay-#{rand(1000)}",
      amount: amount,
      status: 'completed'
    )
  end

  def self.refund(payment_id)
    puts "  [Payment] Refunding payment #{payment_id}"
  end
end

module ShippingService
  def self.schedule(order_id, address)
    puts "  [Shipping] Scheduling delivery for order #{order_id} to #{address.city}"
    ShippingResult.new(
      tracking_number: "TRK-#{rand(10_000)}",
      estimated_delivery: (Date.today + 3).to_s
    )
  end
end

# ============================================================
# Compensation Functions
# ============================================================

Shikibu.register_compensation(:cancel_reservation) do |_ctx, reservation_id:|
  InventoryService.cancel(reservation_id)
end

Shikibu.register_compensation(:refund_payment) do |_ctx, payment_id:|
  PaymentService.refund(payment_id)
end

# ============================================================
# Typed Workflow Definition
# ============================================================

class TypedOrderSaga < Shikibu::Workflow
  workflow_name 'typed_order_saga'

  # Declare input/output types
  input OrderInput
  output OrderResult

  # Execute receives a single typed input object
  def execute(order)
    puts "[Workflow] Starting typed order saga for #{order.order_id}"
    puts "[Workflow] Amount: #{order.amount}, Quantity: #{order.quantity}"
    puts "[Workflow] Shipping to: #{order.address.city}, #{order.address.country}"

    # Step 1: Reserve inventory (with typed return)
    reservation = activity :reserve_inventory, returns: ReservationResult do
      InventoryService.reserve(order.order_id, order.quantity)
    end
    on_failure :cancel_reservation, reservation_id: reservation.reservation_id

    # Step 2: Process payment (with typed return)
    payment = activity :process_payment, retry_policy: payment_retry, returns: PaymentResult do
      PaymentService.charge(order.order_id, order.amount * order.quantity)
    end
    on_failure :refund_payment, payment_id: payment.payment_id

    # Step 3: Schedule shipping (with typed return)
    shipping = activity :schedule_shipping, returns: ShippingResult do
      ShippingService.schedule(order.order_id, order.address)
    end

    puts "[Workflow] Order #{order.order_id} completed!"
    puts "[Workflow] Tracking: #{shipping.tracking_number}, ETA: #{shipping.estimated_delivery}"

    # Return typed result
    OrderResult.new(
      order_id: order.order_id,
      status: 'completed',
      total: payment.amount,
      tracking_number: shipping.tracking_number
    )
  end

  private

  def payment_retry
    Shikibu::RetryPolicy.new(max_attempts: 3, base_delay: 0.5)
  end
end

# ============================================================
# Run the Example
# ============================================================

# Configure Shikibu
Shikibu.configure do |config|
  config.database_url = 'sqlite://examples/typed_order_saga.db'
  config.auto_migrate = true
  config.service_name = 'typed-order-service'
end

puts '=' * 60
puts 'Running Typed Order Saga Example'
puts '=' * 60
puts

# Create typed input (dry-struct validates and coerces)
order_input = OrderInput.new(
  order_id: "ORD-#{Time.now.to_i}",
  amount: '99.99',           # String -> BigDecimal (coercion)
  quantity: '2',             # String -> Integer (coercion)
  address: {
    street: '123 Main Street',
    city: 'Tokyo',
    zip: '100-0001'
    # country defaults to 'Japan'
  }
)

puts "Input:"
puts "  Order ID: #{order_input.order_id}"
puts "  Amount: #{order_input.amount} (#{order_input.amount.class})"
puts "  Quantity: #{order_input.quantity}"
puts "  Address: #{order_input.address.city}, #{order_input.address.country}"
puts

# Run workflow (pass typed input as keyword args)
instance_id = TypedOrderSaga.run(**order_input.to_h)

puts
puts "Instance ID: #{instance_id}"
result = Shikibu.result(instance_id)
puts "Status: #{result[:status]}"

# Deserialize output to typed struct
if result[:output]
  output = TypedOrderSaga.deserialize_output(result[:output])
  puts "Output:"
  puts "  Order ID: #{output.order_id}"
  puts "  Status: #{output.status}"
  puts "  Total: #{output.total}"
  puts "  Tracking: #{output.tracking_number}"
end
