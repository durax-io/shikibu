# frozen_string_literal: true

# Example: Order Processing Saga with Shikibu
#
# Run with:
#   ruby examples/order_saga.rb

require_relative '../lib/shikibu'

# Simulated services
module InventoryService
  def self.reserve(order_id, quantity)
    puts "  [Inventory] Reserving #{quantity} items for order #{order_id}"
    { reservation_id: "res-#{rand(1000)}", quantity: quantity }
  end

  def self.cancel(reservation_id)
    puts "  [Inventory] Cancelling reservation #{reservation_id}"
  end
end

# Mock payment service for demonstration.
module PaymentService
  def self.charge(order_id, amount)
    puts "  [Payment] Charging #{amount} for order #{order_id}"
    # Simulate occasional failure
    raise 'Payment declined' if rand < 0.1

    { payment_id: "pay-#{rand(1000)}", amount: amount }
  end

  def self.refund(payment_id)
    puts "  [Payment] Refunding payment #{payment_id}"
  end
end

# Mock shipping service for demonstration.
module ShippingService
  def self.schedule(order_id, address)
    puts "  [Shipping] Scheduling delivery for order #{order_id} to #{address}"
    { tracking_number: "TRK-#{rand(10_000)}" }
  end
end

# Register compensation functions
Shikibu.register_compensation(:cancel_reservation) do |_ctx, reservation_id:|
  InventoryService.cancel(reservation_id)
end

Shikibu.register_compensation(:refund_payment) do |_ctx, payment_id:|
  PaymentService.refund(payment_id)
end

# Define the Order Saga workflow
class OrderSaga < Shikibu::Workflow
  workflow_name 'order_saga'

  def execute(order_id:, amount:, quantity:, address:)
    puts "[Workflow] Starting order saga for #{order_id}"

    # Step 1: Reserve inventory
    reservation = activity :reserve_inventory do
      InventoryService.reserve(order_id, quantity)
    end
    on_failure :cancel_reservation, reservation_id: reservation[:reservation_id]

    # Step 2: Process payment
    payment = activity :process_payment, retry_policy: payment_retry do
      PaymentService.charge(order_id, amount)
    end
    on_failure :refund_payment, payment_id: payment[:payment_id]

    # Step 3: Schedule shipping
    shipping = activity :schedule_shipping do
      ShippingService.schedule(order_id, address)
    end

    puts "[Workflow] Order #{order_id} completed successfully!"

    {
      order_id: order_id,
      status: 'completed',
      reservation: reservation,
      payment: payment,
      shipping: shipping
    }
  end

  private

  def payment_retry
    Shikibu::RetryPolicy.new(max_attempts: 3, base_delay: 0.5)
  end
end

# Configure Shikibu
Shikibu.configure do |config|
  config.database_url = 'sqlite://examples/order_saga.db'
  config.auto_migrate = true
  config.service_name = 'order-service'
end

# Run the workflow
puts '=' * 60
puts 'Running Order Saga Example'
puts '=' * 60

instance_id = OrderSaga.run(
  order_id: "ORD-#{Time.now.to_i}",
  amount: 99.99,
  quantity: 2,
  address: '123 Main St, Tokyo'
)

puts
puts "Instance ID: #{instance_id}"
result = Shikibu.result(instance_id)
puts "Status: #{result[:status]}"
puts "Output: #{result[:output]}"
