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

# Configure Shikibu
Shikibu.configure do |config|
  config.database_url = 'sqlite://examples/channels.db'
  config.auto_migrate = true
  config.service_name = 'channel-demo'
end

# ============================================
# Example 1: Broadcast Mode (Pub/Sub)
# All subscribers receive the same message
# ============================================

# Publishes notifications to all subscribers via broadcast channel.
class NotificationPublisher < Shikibu::Workflow
  workflow_name 'notification_publisher'

  def execute(message:)
    puts "[Publisher] Publishing notification: #{message}"

    # Publish to broadcast channel
    publish 'notifications', { message: message, timestamp: Time.now.to_s }

    { published: true }
  end
end

# Subscribes to and receives broadcast notifications.
class NotificationSubscriber < Shikibu::Workflow
  workflow_name 'notification_subscriber'

  def execute(subscriber_name:)
    puts "[#{subscriber_name}] Subscribing to notifications..."

    # Subscribe in broadcast mode (all subscribers get all messages)
    subscribe 'notifications', mode: :broadcast

    # Try to receive (non-blocking for demo)
    message = try_receive 'notifications', mode: :broadcast

    if message
      puts "[#{subscriber_name}] Received: #{message.data[:message]}"
      { received: message.data }
    else
      puts "[#{subscriber_name}] No messages yet"
      { received: nil }
    end
  end
end

# ============================================
# Example 2: Competing Mode (Work Queue)
# Each message goes to exactly one consumer
# ============================================

# Creates tasks for competing consumers.
class TaskProducer < Shikibu::Workflow
  workflow_name 'task_producer'

  def execute(task_count:)
    puts "[Producer] Creating #{task_count} tasks..."

    task_count.times do |i|
      task = { task_id: "task-#{i + 1}", action: 'process', data: "Item #{i + 1}" }
      publish 'tasks', task
      puts "  Published: #{task[:task_id]}"
    end

    { tasks_created: task_count }
  end
end

# Consumes tasks from the work queue.
class TaskWorker < Shikibu::Workflow
  workflow_name 'task_worker'

  def execute(worker_name:)
    puts "[#{worker_name}] Starting worker..."

    # Subscribe in competing mode (each task goes to one worker)
    subscribe 'tasks', mode: :competing

    tasks_processed = 0

    loop do
      task = try_receive 'tasks', mode: :competing
      break unless task

      puts "[#{worker_name}] Processing: #{task.data[:task_id]} - #{task.data[:data]}"
      tasks_processed += 1

      # Simulate work
      sleep 0.1
    end

    puts "[#{worker_name}] Finished. Processed #{tasks_processed} tasks."
    { worker: worker_name, processed: tasks_processed }
  end
end

# ============================================
# Example 3: Direct Mode (Point-to-Point)
# Send message directly to specific workflow
# ============================================

# Parent workflow that receives direct messages from child.
class ParentWorkflow < Shikibu::Workflow
  workflow_name 'parent_workflow'

  def execute(job_data:)
    puts "[Parent #{ctx.instance_id}] Starting with job: #{job_data}"

    # Subscribe for direct messages
    subscribe 'results', mode: :direct

    # Start child workflow (in real usage, this would be async)
    puts "[Parent] Waiting for result on channel: results:#{ctx.instance_id}"

    # For demo, we'll just check for messages
    result = try_receive 'results', mode: :direct

    if result
      puts "[Parent] Received result: #{result.data}"
      { status: 'completed', result: result.data }
    else
      puts "[Parent] No result yet (child hasn't sent)"
      { status: 'waiting' }
    end
  end
end

# Child workflow that sends direct messages to parent.
class ChildWorkflow < Shikibu::Workflow
  workflow_name 'child_workflow'

  def execute(parent_id:, job_data:)
    puts "[Child] Processing job for parent: #{parent_id}"

    # Simulate work
    result = { processed: job_data, computed_value: job_data.length * 10 }

    # Send result directly to parent
    send_to parent_id, 'results', result
    puts "[Child] Sent result to parent"

    { sent_to: parent_id }
  end
end

# ============================================
# Run Examples
# ============================================

puts '=' * 60
puts 'Channel Communication Examples'
puts '=' * 60

# Example 1: Broadcast
puts "\n--- Example 1: Broadcast Mode ---"
NotificationSubscriber.run(subscriber_name: 'Subscriber-A')
NotificationSubscriber.run(subscriber_name: 'Subscriber-B')
NotificationPublisher.run(message: 'System update available!')
# Note: In real usage, subscribers would block waiting for messages

# Example 2: Competing Consumers
puts "\n--- Example 2: Competing Mode ---"
TaskProducer.run(task_count: 5)
TaskWorker.run(worker_name: 'Worker-1')
TaskWorker.run(worker_name: 'Worker-2')

# Example 3: Direct Messaging
puts "\n--- Example 3: Direct Mode ---"
parent_id = ParentWorkflow.run(job_data: 'important-job')
ChildWorkflow.run(parent_id: parent_id, job_data: 'important-job')
# Run parent again to receive the result
ParentWorkflow.run(job_data: 'check-result')

puts "\n" + '=' * 60
puts 'Examples completed!'
puts '=' * 60
