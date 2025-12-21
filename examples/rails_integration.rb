# frozen_string_literal: true

# Example: Rails Integration with Shikibu
#
# This file shows how to integrate Shikibu with Rails and ActiveJob

# config/initializers/shikibu.rb
# ================================
=begin
require 'shikibu'

Shikibu.configure do |config|
  config.database_url = ENV['DATABASE_URL']
  config.auto_migrate = Rails.env.development?
  config.service_name = Rails.application.class.module_parent_name.underscore
end

# Register workflows
Dir[Rails.root.join('app/workflows/**/*.rb')].each { |f| require f }
Shikibu.app.register OrderSaga
Shikibu.app.register ShippingWorkflow

# Start background worker (optional - can use Sidekiq instead)
# Shikibu.app.start
=end

# config/initializers/shikibu_compensations.rb
# =============================================
=begin
# Register compensation functions at startup
Shikibu.register_compensation(:cancel_inventory_reservation) do |_ctx, order_id:|
  Inventory.cancel_reservation(order_id)
end

Shikibu.register_compensation(:refund_payment) do |_ctx, payment_id:|
  PaymentGateway.refund(payment_id)
end
=end

# app/workflows/order_saga.rb
# ============================
=begin
class OrderSaga < Shikibu::Workflow
  workflow_name 'order_saga'

  def execute(order_id:, amount:)
    order = Order.find(order_id)

    # Reserve inventory
    reservation = activity :reserve_inventory do
      order.line_items.each do |item|
        Inventory.reserve(item.product_id, item.quantity)
      end
      { reserved: true }
    end
    on_failure :cancel_inventory_reservation, order_id: order_id

    # Process payment
    payment = activity :process_payment do
      PaymentGateway.charge(order.user.payment_method, amount)
    end
    on_failure :refund_payment, payment_id: payment[:id]

    # Wait for confirmation event (with timeout)
    confirmation = wait_event 'order.confirmed', timeout: 3600

    # Update order status
    activity :finalize_order do
      order.update!(status: 'completed')
    end

    { status: 'completed' }
  end
end
=end

# app/jobs/process_order_job.rb (ActiveJob style)
# ===============================================
=begin
class ProcessOrderJob < ApplicationJob
  queue_as :orders

  def perform(order_id)
    order = Order.find(order_id)
    Shikibu.run(OrderSaga, order_id: order.id, amount: order.total)
  end
end

# Usage:
# ProcessOrderJob.perform_later(order.id)
=end

# Alternative: Using Shikibu's built-in WorkflowJob
# =================================================
=begin
require 'shikibu/integrations/active_job'

class ProcessOrderJob < Shikibu::Integrations::WorkflowJob
  self.workflow_class = OrderSaga
end

# Usage:
# ProcessOrderJob.perform_later(order_id: order.id, amount: order.total)
=end

# app/jobs/process_order_worker.rb (Sidekiq style)
# ================================================
=begin
class ProcessOrderWorker
  include Sidekiq::Job
  sidekiq_options queue: 'orders', retry: 3

  def perform(order_id, amount)
    Shikibu.run(OrderSaga, order_id: order_id, amount: amount)
  end
end

# Usage:
# ProcessOrderWorker.perform_async(order.id, order.total)
=end

# config/routes.rb (optional CloudEvents endpoint)
# =================================================
=begin
Rails.application.routes.draw do
  # Mount Shikibu Rack app for CloudEvents
  mount Shikibu::Middleware::RackApp.new => '/shikibu'

  # Or use as middleware in config/application.rb:
  # config.middleware.use Shikibu::Middleware::RackApp
end
=end

# Controller example
# ==================
=begin
class OrdersController < ApplicationController
  def create
    order = Order.create!(order_params)

    # Start workflow
    instance_id = Shikibu.run(OrderSaga,
      order_id: order.id,
      amount: order.total
    )

    order.update!(workflow_instance_id: instance_id)

    render json: { order: order, workflow_id: instance_id }
  end

  def status
    order = Order.find(params[:id])
    result = Shikibu.result(order.workflow_instance_id)

    render json: {
      order: order,
      workflow_status: result[:status],
      workflow_output: result[:output]
    }
  end

  def confirm
    order = Order.find(params[:id])

    # Send confirmation event to waiting workflow
    Shikibu.send_event('order.confirmed', {
      order_id: order.id,
      confirmed_by: current_user.id,
      confirmed_at: Time.current
    })

    render json: { status: 'confirmed' }
  end
end
=end

puts 'This file contains Rails integration examples.'
puts 'See the comments for usage patterns.'
