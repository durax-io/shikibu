# frozen_string_literal: true

# Example: Wait Event with HTTP Server
#
# This example demonstrates:
# - wait_event for external CloudEvents
# - HTTP server to receive events via curl
# - Crash recovery (Ctrl-C and restart)
#
# Run with:
#   ruby examples/wait_event_server.rb
#
# Then send events with curl:
#   curl -X POST http://localhost:9292/events \
#     -H "Content-Type: application/json" \
#     -H "Ce-Type: payment.confirmed" \
#     -H "Ce-Source: payment-service" \
#     -H "Ce-Id: evt-123" \
#     -H "Ce-Specversion: 1.0" \
#     -d '{"order_id": "ORD-001", "amount": 99.99}'
#
# Test crash recovery:
#   1. Start the server
#   2. Create an order (it will wait for payment)
#   3. Press Ctrl-C to kill the server
#   4. Restart the server - workflow should resume and continue waiting
#   5. Send payment event - workflow should complete

require 'socket'
require 'json'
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

  def execute(order_id:, timeout_seconds: 300)
    puts "[Workflow #{instance_id}] Starting order confirmation for: #{order_id}"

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
      puts '[Workflow] Payment timeout! Cancelling order...'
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

# Simple HTTP Server
class SimpleHTTPServer
  def initialize(port, app)
    @port = port
    @app = app
    @running = false
  end

  def start
    @running = true
    @server = TCPServer.new('0.0.0.0', @port)

    while @running
      begin
        client = @server.accept_nonblock
        Thread.new(client) { |c| handle_client(c) }
      rescue IO::WaitReadable
        @server.wait_readable(0.5)
      rescue IOError
        break
      end
    end
  end

  def stop
    @running = false
    @server&.close
  rescue IOError
    # Server was already closed or interrupted
  end

  private

  def handle_client(client)
    request_line = client.gets
    return unless request_line

    method, path, = request_line.split
    headers = {}

    while (line = client.gets) && line != "\r\n"
      key, value = line.split(': ', 2)
      headers[key.downcase] = value&.strip
    end

    body = ''
    body = client.read(headers['content-length'].to_i) if headers['content-length']

    status, response_headers, response_body = @app.call(method, path, headers, body)

    client.print "HTTP/1.1 #{status}\r\n"
    response_headers.each { |k, v| client.print "#{k}: #{v}\r\n" }
    client.print "\r\n"
    client.print response_body
  rescue StandardError => e
    client.print "HTTP/1.1 500 Internal Server Error\r\n"
    client.print "Content-Type: application/json\r\n\r\n"
    client.print JSON.generate({ error: e.message })
  ensure
    client.close
  end
end

# Application handler
class WaitEventApp
  def initialize(shikibu_app)
    @app = shikibu_app
  end

  def call(method, path, headers, body)
    path_only = path.split('?').first
    query = parse_query(path)

    case [method, path_only]
    when ['POST', '/events']
      handle_event(headers, body)
    when ['POST', '/orders']
      handle_create_order(body)
    when ['GET', '/status']
      handle_status(query)
    else
      [404, { 'Content-Type' => 'text/plain' }, 'Not Found']
    end
  rescue StandardError => e
    [500, { 'Content-Type' => 'application/json' }, JSON.generate({ error: e.message })]
  end

  private

  def parse_query(path)
    return {} unless path.include?('?')

    path.split('?', 2).last.split('&').to_h do |pair|
      k, v = pair.split('=', 2)
      [k, v]
    end
  end

  def handle_event(headers, body)
    event_type = headers['ce-type']
    event_source = headers['ce-source']
    event_id = headers['ce-id']

    data = JSON.parse(body, symbolize_names: true)

    puts "\n[Server] Received CloudEvent:"
    puts "  Type: #{event_type}"
    puts "  Source: #{event_source}"
    puts "  ID: #{event_id}"
    puts "  Data: #{data}"

    @app.send_event(event_type, data, metadata: {
                      ce_id: event_id,
                      ce_source: event_source,
                      ce_type: event_type
                    })

    [202, { 'Content-Type' => 'application/json' },
     JSON.generate({ status: 'accepted', event_id: event_id })]
  rescue JSON::ParserError => e
    [400, { 'Content-Type' => 'application/json' },
     JSON.generate({ error: 'Invalid JSON', message: e.message })]
  end

  def handle_create_order(body)
    data = body.empty? ? {} : JSON.parse(body, symbolize_names: true)
    order_id = data[:order_id] || "ORD-#{rand(10_000)}"
    timeout = data[:timeout_seconds] || 300

    instance_id = @app.start_workflow(
      OrderConfirmationWorkflow,
      order_id: order_id,
      timeout_seconds: timeout
    )

    [201, { 'Content-Type' => 'application/json' },
     JSON.generate({
                     instance_id: instance_id,
                     order_id: order_id,
                     status: 'created',
                     message: 'Workflow started, waiting for payment.confirmed event'
                   })]
  rescue JSON::ParserError => e
    [400, { 'Content-Type' => 'application/json' },
     JSON.generate({ error: 'Invalid JSON', message: e.message })]
  end

  def handle_status(query)
    instance_id = query['id']

    if instance_id
      status = @app.get_status(instance_id)
      result = @app.get_result(instance_id) if status == Shikibu::Status::COMPLETED

      [200, { 'Content-Type' => 'application/json' },
       JSON.generate({
                       instance_id: instance_id,
                       status: status,
                       result: result&.dig(:output)
                     })]
    else
      # Use the list_workflows API instead of direct DB access
      workflows = @app.list_workflows(
        workflow_name: 'order_confirmation_workflow',
        limit: 10
      )

      [200, { 'Content-Type' => 'application/json' },
       JSON.generate({
                       workflows: workflows.map do |wf|
                         {
                           instance_id: wf[:instance_id],
                           status: wf[:status],
                           started_at: wf[:started_at]&.to_s
                         }
                       end
                     })]
    end
  end
end

# Create app
DATABASE_FILE = 'examples/wait_event_server.db'
app = Shikibu::App.new(
  database_url: "sqlite://#{DATABASE_FILE}",
  service_name: 'wait-event-server',
  auto_migrate: true
)

app.register(OrderConfirmationWorkflow)

# Start background worker
worker = Shikibu::Worker.new(app)
worker_thread = Thread.new { worker.start }

# Check for existing pending workflows on startup (crash recovery)
puts '=' * 60
puts 'Wait Event Server Example'
puts '=' * 60

# Use the list_workflows API to find pending workflows
pending_statuses = [
  Shikibu::Status::RUNNING,
  Shikibu::Status::WAITING_FOR_EVENT,
  Shikibu::Status::WAITING_FOR_MESSAGE
]

pending = app.list_workflows(
  workflow_name: 'order_confirmation_workflow',
  status: pending_statuses,
  limit: 100
)

if pending.any?
  puts "\n[Recovery] Found #{pending.size} pending workflow(s) from previous run:"
  pending.each do |wf|
    puts "  - #{wf[:instance_id]} (status: #{wf[:status]})"
  end
  puts '[Recovery] These will be automatically resumed by the worker.'
  puts
end

# Print usage
puts "\nServer running on http://localhost:9292"
puts
puts 'Endpoints:'
puts '  POST /orders  - Create new order workflow'
puts '  POST /events  - Send CloudEvent to waiting workflows'
puts '  GET  /status  - List workflows or get status by ?id=...'
puts
puts 'Quick start:'
puts '  1. Create an order:'
puts '     curl -X POST http://localhost:9292/orders \\'
puts "       -H 'Content-Type: application/json' -d '{\"order_id\": \"ORD-001\"}'"
puts
puts '  2. Send payment confirmation:'
puts '     curl -X POST http://localhost:9292/events \\'
puts "       -H 'Content-Type: application/json' \\"
puts "       -H 'Ce-Type: payment.confirmed' \\"
puts "       -H 'Ce-Source: payment-service' \\"
puts "       -H 'Ce-Id: evt-123' \\"
puts "       -H 'Ce-Specversion: 1.0' \\"
puts "       -d '{\"order_id\": \"ORD-001\", \"amount\": 99.99}'"
puts
puts '  3. Check status:'
puts '     curl http://localhost:9292/status'
puts
puts 'Test crash recovery:'
puts '  1. Create an order (it will wait for payment)'
puts '  2. Press Ctrl-C to kill the server'
puts '  3. Restart the server - pending workflows will be detected'
puts '  4. Send payment event - workflow will complete'
puts
puts 'Press Ctrl-C to stop the server'
puts '=' * 60

# Create HTTP server
http_app = WaitEventApp.new(app)
server = SimpleHTTPServer.new(9292, http_app)

# Handle shutdown
shutdown = proc do
  puts "\n\n[Server] Shutting down..."
  server.stop
  worker.stop
  worker_thread.join(5)
  app.shutdown
  puts '[Server] Cleanup complete'
  exit
end

trap('INT', &shutdown)
trap('TERM', &shutdown)

# Start server
server.start
