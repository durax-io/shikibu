# frozen_string_literal: true

# Example: Timer/Sleep Functionality
#
# This example shows:
# - sleep for relative delays
# - sleep_until for absolute time
# - Workflow suspension and resumption
#
# Run with:
#   ruby examples/timer.rb

require_relative '../lib/shikibu'

# Simulated services
module ReminderService
  def self.send(user_id, message)
    puts "  [ReminderService] Sending to #{user_id}: #{message}"
    { sent_at: Time.now.iso8601, status: 'sent' }
  end
end

module TaskService
  def self.execute(task_id)
    puts "  [TaskService] Executing task: #{task_id}"
    { executed_at: Time.now.iso8601, result: 'success' }
  end
end

# Reminder workflow - demonstrates sleep()
class ReminderWorkflow < Shikibu::Workflow
  workflow_name 'reminder_workflow'

  def execute(user_id:, message:, delay_seconds:)
    puts "[Workflow] Starting reminder workflow for user #{user_id}"
    puts "[Workflow] Will wait #{delay_seconds} seconds before sending reminder"

    # Sleep for the specified duration
    puts "[Workflow] Sleeping for #{delay_seconds} seconds..."
    sleep(delay_seconds)
    puts "[Workflow] Sleep completed!"

    # Send the reminder
    result = activity :send_reminder do
      ReminderService.send(user_id, message)
    end

    puts "[Workflow] Reminder sent successfully!"

    {
      user_id: user_id,
      message: message,
      sent_at: result[:sent_at],
      status: 'completed'
    }
  end
end

# Scheduled task workflow - demonstrates sleep_until()
class ScheduledTaskWorkflow < Shikibu::Workflow
  workflow_name 'scheduled_task_workflow'

  def execute(task_id:, scheduled_at:)
    scheduled_time = scheduled_at.is_a?(Time) ? scheduled_at : Time.parse(scheduled_at)
    puts "[Workflow] Scheduling task #{task_id} for #{scheduled_time.iso8601}"

    # Sleep until the specified time
    puts "[Workflow] Sleeping until #{scheduled_time.iso8601}..."
    sleep_until(scheduled_time)
    puts "[Workflow] Scheduled time reached!"

    # Execute the task
    result = activity :execute_task do
      TaskService.execute(task_id)
    end

    puts "[Workflow] Scheduled task completed!"

    {
      task_id: task_id,
      scheduled_at: scheduled_time.iso8601,
      executed_at: result[:executed_at],
      status: 'completed'
    }
  end
end

# Create app directly (not using global config for more control)
app = Shikibu::App.new(
  database_url: 'sqlite://examples/timer.db',
  service_name: 'timer-demo',
  auto_migrate: true
)

app.register(ReminderWorkflow)
app.register(ScheduledTaskWorkflow)

# Run the examples
puts '=' * 60
puts 'Timer Workflow Example'
puts '=' * 60

# Start background worker to process suspended workflows
worker = Shikibu::Worker.new(app)
worker_thread = Thread.new { worker.start }

begin
  # Example 1: Reminder with relative delay (sleep)
  puts "\n--- Example 1: Reminder Workflow (sleep 2 seconds) ---"
  reminder_id = app.start_workflow(
    ReminderWorkflow,
    user_id: 'user-001',
    message: "Don't forget your meeting!",
    delay_seconds: 2
  )
  puts "Reminder workflow started: #{reminder_id}"
  puts "Waiting for workflow to complete..."

  # Poll for completion (timer check runs every 10s, so wait longer)
  30.times do
    sleep(1)
    status = app.get_status(reminder_id)
    if status == Shikibu::Status::COMPLETED
      result = app.get_result(reminder_id)
      puts "Completed! Result: #{result[:output]}"
      break
    elsif status == Shikibu::Status::WAITING_FOR_TIMER
      puts "  Status: waiting for timer..."
    elsif status == Shikibu::Status::RUNNING
      puts "  Status: running (timer expired, resuming)..."
    end
  end

  # Example 2: Scheduled task with absolute time (sleep_until)
  puts "\n--- Example 2: Scheduled Task Workflow (sleep_until) ---"
  scheduled_time = Time.now + 3 # 3 seconds from now
  task_id = app.start_workflow(
    ScheduledTaskWorkflow,
    task_id: 'task-001',
    scheduled_at: scheduled_time
  )
  puts "Scheduled task workflow started: #{task_id}"
  puts "Task scheduled for: #{scheduled_time.iso8601}"
  puts "Waiting for workflow to complete..."

  # Poll for completion (timer check runs every 10s, so wait longer)
  30.times do
    sleep(1)
    status = app.get_status(task_id)
    if status == Shikibu::Status::COMPLETED
      result = app.get_result(task_id)
      puts "Completed! Result: #{result[:output]}"
      break
    elsif status == Shikibu::Status::WAITING_FOR_TIMER
      puts "  Status: waiting for timer..."
    elsif status == Shikibu::Status::RUNNING
      puts "  Status: running (timer expired, resuming)..."
    end
  end

  puts "\n" + '=' * 60
  puts 'Timer Examples Completed!'
  puts '=' * 60
ensure
  worker.stop
  worker_thread.join(5)
  app.shutdown
end
