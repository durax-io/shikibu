# Simple Workflow Example

A basic example demonstrating Shikibu's core features.

## Hello World

The simplest possible workflow:

```ruby
require 'shikibu'

class HelloWorkflow < Shikibu::Workflow
  workflow_name 'hello_workflow'

  def execute(name:)
    greeting = activity :greet do
      "Hello, #{name}!"
    end

    { message: greeting }
  end
end

# Configure and run
Shikibu.configure do |config|
  config.database_url = 'sqlite://hello.db'
  config.service_name = 'hello-service'
  config.auto_migrate = true
end

instance_id = Shikibu.run(HelloWorkflow, name: 'World')
puts "Instance: #{instance_id}"
```

## Data Processing Pipeline

A workflow that processes data through multiple stages:

```ruby
class DataPipelineWorkflow < Shikibu::Workflow
  workflow_name 'data_pipeline'

  def execute(data_url:)
    # Stage 1: Fetch data
    raw_data = activity :fetch do
      HTTP.get(data_url).body.to_s
    end

    # Stage 2: Parse
    parsed = activity :parse do
      JSON.parse(raw_data)
    end

    # Stage 3: Transform
    transformed = activity :transform do
      parsed.map do |record|
        {
          id: record['id'],
          name: record['name'].upcase,
          processed_at: Time.now.iso8601
        }
      end
    end

    # Stage 4: Store
    activity :store do
      DataStore.save_batch(transformed)
    end

    {
      records_processed: transformed.size,
      status: 'completed'
    }
  end
end
```

## Email Sequence

Send a series of emails with delays:

```ruby
class EmailSequenceWorkflow < Shikibu::Workflow
  workflow_name 'email_sequence'

  def execute(user_id:, sequence:)
    sequence.each_with_index do |email_config, index|
      # Wait before sending (skip for first email)
      if index > 0
        sleep(email_config[:delay_seconds])
      end

      # Check if user unsubscribed
      subscribed = activity :"check_subscribed_#{index}" do
        UserService.subscribed?(user_id)
      end

      break unless subscribed

      # Send email
      activity :"send_email_#{index}" do
        EmailService.send(
          user_id: user_id,
          template: email_config[:template],
          subject: email_config[:subject]
        )
      end
    end

    { status: 'completed' }
  end
end

# Usage
Shikibu.run(EmailSequenceWorkflow,
  user_id: 'user-123',
  sequence: [
    { template: 'welcome', subject: 'Welcome!', delay_seconds: 0 },
    { template: 'tips', subject: 'Getting Started', delay_seconds: 24 * 3600 },
    { template: 'features', subject: 'Pro Features', delay_seconds: 3 * 24 * 3600 }
  ]
)
```

## Batch Processing

Process items in batches:

```ruby
class BatchProcessWorkflow < Shikibu::Workflow
  workflow_name 'batch_process'

  BATCH_SIZE = 100

  def execute(query:)
    offset = 0
    total_processed = 0

    loop do
      # Fetch batch
      batch = activity :"fetch_batch_#{offset}" do
        Database.query(query, limit: BATCH_SIZE, offset: offset)
      end

      break if batch.empty?

      # Process each item in batch
      batch.each do |item|
        activity :"process_#{item[:id]}" do
          ItemProcessor.process(item)
        end
      end

      total_processed += batch.size
      offset += BATCH_SIZE

      # Small delay to avoid overwhelming the system
      sleep(1)
    end

    { total_processed: total_processed }
  end
end
```

## Approval Workflow

Wait for human approval:

```ruby
class ApprovalWorkflow < Shikibu::Workflow
  workflow_name 'approval_workflow'

  def execute(request_id:, approver_email:)
    # Submit request
    activity :submit_request do
      RequestService.submit(request_id)
    end

    # Notify approver
    activity :notify_approver do
      EmailService.send_approval_request(approver_email, request_id)
    end

    # Wait for approval (up to 7 days)
    decision = wait_event('approval.decision', timeout: 7 * 24 * 3600)

    if decision.nil?
      # Timeout - auto-reject
      activity :auto_reject do
        RequestService.reject(request_id, reason: 'timeout')
      end
      return { status: 'rejected', reason: 'timeout' }
    end

    if decision['approved']
      activity :process_approval do
        RequestService.approve(request_id)
      end
      { status: 'approved' }
    else
      activity :process_rejection do
        RequestService.reject(request_id, reason: decision['reason'])
      end
      { status: 'rejected', reason: decision['reason'] }
    end
  end
end

# Send approval decision from external system
Shikibu.send_event('approval.decision', {
  request_id: 'req-123',
  approved: true
})
```

## Scheduled Task

Run a task at a specific time:

```ruby
class ScheduledTaskWorkflow < Shikibu::Workflow
  workflow_name 'scheduled_task'

  def execute(task_id:, scheduled_time:)
    # Wait until scheduled time
    sleep_until(Time.parse(scheduled_time))

    # Execute the task
    result = activity :execute_task do
      TaskService.execute(task_id)
    end

    # Notify completion
    activity :notify_complete do
      NotificationService.send("Task #{task_id} completed: #{result}")
    end

    { task_id: task_id, result: result }
  end
end

# Schedule for tomorrow at 9 AM
Shikibu.run(ScheduledTaskWorkflow,
  task_id: 'task-123',
  scheduled_time: (Time.now + 86400).strftime('%Y-%m-%d 09:00:00')
)
```

## Retry with Custom Policy

Handle flaky external services:

```ruby
class ExternalApiWorkflow < Shikibu::Workflow
  workflow_name 'external_api'

  def execute(request_data:)
    # Aggressive retry for flaky API
    api_policy = Shikibu::RetryPolicy.new(
      max_attempts: 5,
      initial_delay: 0.5,
      max_delay: 10.0,
      backoff_multiplier: 2.0,
      retryable_exceptions: [Net::HTTPError, Timeout::Error]
    )

    result = activity :call_api, retry_policy: api_policy do
      ExternalApi.call(request_data)
    end

    # No retry for database write
    no_retry = Shikibu::RetryPolicy.new(max_attempts: 1)

    activity :save_result, retry_policy: no_retry do
      Database.save(result)
    end

    { status: 'completed', result: result }
  end
end
```

## Running the Examples

1. Create the workflow file
2. Configure Shikibu
3. Start a worker
4. Run the workflow

```bash
# Terminal 1: Start worker
ruby worker.rb

# Terminal 2: Start workflow
ruby start_workflow.rb
```

### Worker Script

```ruby
# worker.rb
require 'shikibu'
require_relative 'workflows'

Shikibu.configure do |config|
  config.database_url = ENV['DATABASE_URL'] || 'sqlite://workflows.db'
  config.service_name = 'example-service'
  config.auto_migrate = true
end

worker = Shikibu::Worker.new(Shikibu.app)

trap('INT') { worker.stop }
trap('TERM') { worker.stop }

puts "Starting worker..."
worker.start
```
