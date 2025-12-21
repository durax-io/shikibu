# frozen_string_literal: true

# Example: Channel-based Communication with Shikibu
#
# This example demonstrates three channel modes:
#   - broadcast: All subscribers receive all messages (pub/sub)
#   - competing: Each message goes to exactly one subscriber (work queue)
#   - direct: Point-to-point messaging to specific instance
#
# Run with:
#   ruby examples/channels.rb

require_relative '../lib/shikibu'

# ============================================
# Example 1: Broadcast Mode (Pub/Sub)
# All subscribers receive the same message
# ============================================

# Subscribes to and receives broadcast notifications (blocking).
class NotificationSubscriber < Shikibu::Workflow
  workflow_name 'notification_subscriber'

  def execute(subscriber_name:, timeout_seconds: 10)
    puts "[#{subscriber_name}] Subscribing to notifications..."

    # Subscribe in broadcast mode (all subscribers get all messages)
    subscribe 'notifications', mode: :broadcast

    begin
      # Wait for message with timeout
      message = receive 'notifications', timeout: timeout_seconds, mode: :broadcast

      puts "[#{subscriber_name}] Received: #{message.data[:message]}"
      { subscriber: subscriber_name, received: message.data }
    rescue Shikibu::MessageTimeoutError
      puts "[#{subscriber_name}] Timeout waiting for notification"
      { subscriber: subscriber_name, received: nil, timeout: true }
    end
  end
end

# ============================================
# Example 2: Competing Mode (Work Queue)
# Each message goes to exactly one consumer
# ============================================

# Consumes tasks from the work queue (blocking).
class TaskWorker < Shikibu::Workflow
  workflow_name 'task_worker'

  def execute(worker_name:, timeout_seconds: 5)
    puts "[#{worker_name}] Starting worker, waiting for task..."

    # Subscribe in competing mode (each task goes to one worker)
    subscribe 'tasks', mode: :competing

    begin
      # Wait for a single task
      task = receive 'tasks', timeout: timeout_seconds, mode: :competing

      puts "[#{worker_name}] Processing: #{task.data[:task_id]} - #{task.data[:data]}"

      # Simulate work using an activity
      activity :process_task do
        Kernel.sleep 0.2 # Use Ruby's sleep, not Shikibu's durable sleep
      end

      puts "[#{worker_name}] Completed task: #{task.data[:task_id]}"
      { worker: worker_name, processed: task.data[:task_id] }
    rescue Shikibu::MessageTimeoutError
      puts "[#{worker_name}] No more tasks (timeout)"
      { worker: worker_name, processed: nil, timeout: true }
    end
  end
end

# ============================================
# Example 3: Direct Mode (Point-to-Point)
# Send message directly to specific workflow
# ============================================

# Parent workflow that waits for direct message from child.
class ParentWorkflow < Shikibu::Workflow
  workflow_name 'parent_workflow'

  def execute(job_data:, timeout_seconds: 10)
    my_id = instance_id
    puts "[Parent #{my_id}] Starting with job: #{job_data}"

    # Subscribe for direct messages
    subscribe 'results', mode: :direct

    puts '[Parent] Waiting for result...'

    begin
      result = receive 'results', timeout: timeout_seconds, mode: :direct

      puts "[Parent] Received result: #{result.data}"
      { status: 'completed', result: result.data }
    rescue Shikibu::MessageTimeoutError
      puts '[Parent] Timeout waiting for result'
      { status: 'timeout' }
    end
  end
end

# Child workflow that sends direct messages to parent.
class ChildWorkflow < Shikibu::Workflow
  workflow_name 'child_workflow'

  def execute(parent_id:, job_data:)
    puts "[Child] Processing job for parent: #{parent_id}"

    # Simulate work using an activity (not sleep, which would suspend)
    result = activity :process_job do
      Kernel.sleep 0.5 # Use Ruby's sleep, not Shikibu's durable sleep
      { processed: job_data, computed_value: job_data.length * 10 }
    end

    # Send result directly to parent
    send_to parent_id, 'results', result
    puts '[Child] Sent result to parent'

    { sent_to: parent_id, result: result }
  end
end

# ============================================
# Run Examples
# ============================================

# Create app directly (not using global config for more control)
app = Shikibu::App.new(
  database_url: 'sqlite://examples/channels.db',
  service_name: 'channel-demo',
  auto_migrate: true
)

app.register(NotificationSubscriber)
app.register(TaskWorker)
app.register(ParentWorkflow)
app.register(ChildWorkflow)

puts '=' * 60
puts 'Channel Communication Examples'
puts '=' * 60

# Start background worker
worker = Shikibu::Worker.new(app)
worker_thread = Thread.new { worker.start }

# Helper to poll for completion
def wait_for_completion(app, instance_id, max_seconds: 30)
  (max_seconds * 2).times do
    sleep 0.5
    status = app.get_status(instance_id)
    return app.get_result(instance_id) if [Shikibu::Status::COMPLETED, Shikibu::Status::FAILED].include?(status)
  end
  nil
end

begin
  # Example 1: Broadcast
  puts "\n--- Example 1: Broadcast Mode ---"
  puts 'Starting 2 subscribers, then publishing a message...'

  # Start subscribers first (they will wait)
  sub1_id = app.start_workflow(NotificationSubscriber, subscriber_name: 'Subscriber-A', timeout_seconds: 15)
  sub2_id = app.start_workflow(NotificationSubscriber, subscriber_name: 'Subscriber-B', timeout_seconds: 15)

  # Wait a moment for subscribers to register
  sleep 1

  # Publish notification
  puts "\n[Publisher] Publishing notification..."
  app.storage.publish_message(
    channel: 'notifications',
    data: { message: 'System update available!', timestamp: Time.now.to_s }
  )

  # Wait for subscribers to complete
  result1 = wait_for_completion(app, sub1_id)
  result2 = wait_for_completion(app, sub2_id)
  puts "\nSubscriber-A result: #{result1&.dig(:output)}"
  puts "Subscriber-B result: #{result2&.dig(:output)}"

  # Example 2: Competing Consumers
  puts "\n--- Example 2: Competing Mode ---"
  puts 'Publishing 3 tasks, then starting 2 workers...'

  # Publish tasks first
  3.times do |i|
    task = { task_id: "task-#{i + 1}", action: 'process', data: "Item #{i + 1}" }
    app.storage.publish_message(channel: 'tasks', data: task)
    puts "  Published: #{task[:task_id]}"
  end

  # Start workers
  worker1_id = app.start_workflow(TaskWorker, worker_name: 'Worker-1', timeout_seconds: 5)
  worker2_id = app.start_workflow(TaskWorker, worker_name: 'Worker-2', timeout_seconds: 5)
  worker3_id = app.start_workflow(TaskWorker, worker_name: 'Worker-3', timeout_seconds: 5)

  # Wait for workers
  result1 = wait_for_completion(app, worker1_id)
  result2 = wait_for_completion(app, worker2_id)
  result3 = wait_for_completion(app, worker3_id)
  puts "\nWorker-1 result: #{result1&.dig(:output)}"
  puts "Worker-2 result: #{result2&.dig(:output)}"
  puts "Worker-3 result: #{result3&.dig(:output)}"

  # Example 3: Direct Messaging
  puts "\n--- Example 3: Direct Mode ---"
  puts 'Starting parent, then child sends result directly...'

  # Start parent (will wait for result)
  parent_id = app.start_workflow(ParentWorkflow, job_data: 'important-job', timeout_seconds: 10)
  puts "Parent instance: #{parent_id}"

  # Wait for parent to subscribe
  sleep 1

  # Start child that sends result to parent
  child_id = app.start_workflow(ChildWorkflow, parent_id: parent_id, job_data: 'important-job')

  # Wait for both to complete
  child_result = wait_for_completion(app, child_id)
  parent_result = wait_for_completion(app, parent_id)

  puts "\nChild result: #{child_result&.dig(:output)}"
  puts "Parent result: #{parent_result&.dig(:output)}"

  puts "\n#{'=' * 60}"
  puts 'Channel Examples Completed!'
  puts '=' * 60
ensure
  worker.stop
  worker_thread.join(5)
  app.shutdown
end
