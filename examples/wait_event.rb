# frozen_string_literal: true

# Example: Wait Event
#
# This example shows:
# - wait_event for external event waiting
# - Timeout handling
# - Event-driven workflows
# - Workflow suspension and resumption
#
# Run with:
#   ruby examples/wait_event.rb

require_relative '../lib/shikibu'

# Simulated services
module OrderService
  def self.create(order_id)
    puts "  [OrderService] Creating order: #{order_id}"
    { order_id: order_id, status: 'pending', created_at: Time.now.iso8601 }
  end

  def self.confirm(order_id)
    puts "  [OrderService] Confirming order: #{order_id}"
    { order_id: order_id, status: 'confirmed', confirmed_at: Time.now.iso8601 }
  end

  def self.cancel(order_id, reason:)
    puts "  [OrderService] Cancelling order: #{order_id} (#{reason})"
    { order_id: order_id, status: 'cancelled', reason: reason }
  end
end

# Order workflow that waits for payment confirmation
class OrderConfirmationWorkflow < Shikibu::Workflow
  workflow_name 'order_confirmation_workflow'

  def execute(order_id:, timeout_seconds: 5)
    puts "[Workflow] Starting order confirmation workflow for: #{order_id}"

    # Step 1: Create the order
    order = activity :create_order do
      OrderService.create(order_id)
    end
    puts "[Workflow] Order created: #{order[:order_id]}"

    # Step 2: Wait for payment confirmation event
    puts "[Workflow] Waiting for payment confirmation (timeout: #{timeout_seconds}s)..."

    begin
      event = wait_event('payment.confirmed', timeout: timeout_seconds)

      # Payment received - confirm the order
      puts "[Workflow] Payment confirmed! Event data: #{event.data}"
      result = activity :confirm_order do
        OrderService.confirm(order_id)
      end

      {
        order_id: order_id,
        status: 'confirmed',
        payment: event.data,
        result: result
      }
    rescue Shikibu::MessageTimeoutError
      # Timeout - cancel the order
      puts "[Workflow] Payment timeout! Cancelling order..."
      result = activity :cancel_order do
        OrderService.cancel(order_id, reason: 'payment_timeout')
      end

      {
        order_id: order_id,
        status: 'cancelled',
        reason: 'payment_timeout',
        result: result
      }
    end
  end
end

# Create app directly (not using global config for more control)
app = Shikibu::App.new(
  database_url: 'sqlite://examples/wait_event.db',
  service_name: 'wait-event-demo',
  auto_migrate: true
)

app.register(OrderConfirmationWorkflow)

# Run the examples
puts '=' * 60
puts 'Wait Event Example'
puts '=' * 60

# Start background worker to process suspended workflows
worker = Shikibu::Worker.new(app)
worker_thread = Thread.new { worker.start }

begin
  # Example 1: Workflow with timeout (no event sent)
  puts "\n--- Example 1: Order with Payment Timeout ---"
  puts "Starting order that will timeout (no payment event sent)..."

  instance_id1 = app.start_workflow(
    OrderConfirmationWorkflow,
    order_id: 'ORD-001',
    timeout_seconds: 5
  )
  puts "Workflow started: #{instance_id1}"
  puts "Waiting for workflow to timeout..."

  # Poll for completion (timeout check runs every 10s, so wait longer)
  30.times do
    sleep(1)
    status = app.get_status(instance_id1)
    if status == Shikibu::Status::COMPLETED
      result = app.get_result(instance_id1)
      puts "Completed! Result: #{result[:output]}"
      break
    elsif status == Shikibu::Status::WAITING_FOR_EVENT
      puts "  Status: waiting for event..."
    elsif status == Shikibu::Status::RUNNING
      puts "  Status: running (resuming)..."
    end
  end

  # Example 2: Workflow with event sent
  puts "\n--- Example 2: Order with Payment Confirmation ---"
  puts "Starting order and sending payment event..."

  instance_id2 = app.start_workflow(
    OrderConfirmationWorkflow,
    order_id: 'ORD-002',
    timeout_seconds: 10
  )
  puts "Workflow started: #{instance_id2}"

  # Wait a moment for workflow to reach wait_event
  sleep(1)

  # Send payment confirmation event
  puts "Sending payment confirmation event..."
  app.send_event('payment.confirmed', {
    order_id: 'ORD-002',
    payment_id: 'PAY-123',
    amount: 99.99,
    confirmed_at: Time.now.iso8601
  })
  puts "Payment event sent!"

  # Poll for completion
  30.times do
    sleep(1)
    status = app.get_status(instance_id2)
    if status == Shikibu::Status::COMPLETED
      result = app.get_result(instance_id2)
      puts "Completed! Result: #{result[:output]}"
      break
    elsif status == Shikibu::Status::WAITING_FOR_EVENT
      puts "  Status: waiting for event..."
    elsif status == Shikibu::Status::RUNNING
      puts "  Status: running (event received, resuming)..."
    end
  end

  puts "\n" + '=' * 60
  puts 'Wait Event Examples Completed!'
  puts '=' * 60
ensure
  worker.stop
  worker_thread.join(5)
  app.shutdown
end
