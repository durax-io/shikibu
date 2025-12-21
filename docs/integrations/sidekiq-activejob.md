# Sidekiq & ActiveJob

Shikibu integrates with Sidekiq and ActiveJob for background workflow processing.

## Overview

There are two integration patterns:

1. **Starting workflows from jobs** - Use ActiveJob/Sidekiq to trigger workflows
2. **Using Sidekiq as the worker** - Replace Shikibu's native worker with Sidekiq

## Starting Workflows from ActiveJob

The simplest integration - use ActiveJob to start workflows:

```ruby
# app/jobs/start_workflow_job.rb
class StartWorkflowJob < ApplicationJob
  queue_as :workflows

  def perform(workflow_class_name, **input)
    workflow_class = workflow_class_name.constantize
    Shikibu.run(workflow_class, **input)
  end
end

# Usage
StartWorkflowJob.perform_later('OrderWorkflow', order_id: order.id)
```

### Type-Safe Version

```ruby
# app/jobs/process_order_job.rb
class ProcessOrderJob < ApplicationJob
  queue_as :orders

  def perform(order_id)
    Shikibu.run(OrderWorkflow, order_id: order_id)
  end
end

# Usage
ProcessOrderJob.perform_later(order.id)
```

## Starting Workflows from Sidekiq

Direct Sidekiq worker for better control:

```ruby
# app/workers/order_workflow_worker.rb
class OrderWorkflowWorker
  include Sidekiq::Worker

  sidekiq_options queue: :workflows, retry: 3

  def perform(order_id, amount)
    Shikibu.run(OrderWorkflow, order_id: order_id, amount: amount)
  end
end

# Usage
OrderWorkflowWorker.perform_async(order.id, order.total)
```

## Sidekiq as Workflow Worker

Use Sidekiq to process Shikibu workflows instead of the native worker:

```ruby
# app/workers/shikibu_worker.rb
class ShikibuWorker
  include Sidekiq::Worker

  sidekiq_options queue: :shikibu, retry: false

  def perform(instance_id = nil)
    worker = Shikibu::Worker.new(Shikibu.app)

    if instance_id
      # Process specific workflow
      worker.process_workflow(instance_id)
    else
      # Process one pending workflow
      worker.run_once
    end
  end
end
```

### Scheduling with sidekiq-scheduler

```yaml
# config/sidekiq.yml
:schedule:
  shikibu_worker:
    every: '5s'
    class: ShikibuWorker
    queue: shikibu
```

## ActiveJob Integration Module

Shikibu provides an optional ActiveJob integration:

```ruby
# config/initializers/shikibu.rb
require 'shikibu/integrations/active_job'

Shikibu.configure do |config|
  config.database_url = ENV['DATABASE_URL']
  config.service_name = 'my-app'
end
```

### Usage

```ruby
# Start workflow via ActiveJob
Shikibu::Integrations::ActiveJob::StartWorkflowJob.perform_later(
  'OrderWorkflow',
  order_id: order.id
)
```

## Sidekiq Integration Module

For direct Sidekiq integration:

```ruby
# config/initializers/shikibu.rb
require 'shikibu/integrations/sidekiq'

Shikibu.configure do |config|
  config.database_url = ENV['DATABASE_URL']
  config.service_name = 'my-app'
end
```

## Combining Shikibu Worker with Sidekiq

Run both for different purposes:

```ruby
# Procfile
web: bundle exec puma -C config/puma.rb
sidekiq: bundle exec sidekiq -C config/sidekiq.yml
shikibu: bundle exec rake shikibu:worker
```

- **Sidekiq**: Short-lived background jobs (emails, notifications)
- **Shikibu Worker**: Long-running durable workflows

## Error Handling

### Sidekiq Retries vs Shikibu Retries

Shikibu has its own retry mechanism. Configure Sidekiq to not retry:

```ruby
class ShikibuWorker
  include Sidekiq::Worker

  # Disable Sidekiq retries - let Shikibu handle them
  sidekiq_options retry: false

  def perform(workflow_class, **input)
    Shikibu.run(workflow_class.constantize, **input)
  rescue => e
    # Log but don't retry via Sidekiq
    Rails.logger.error "Workflow failed: #{e.message}"
    raise
  end
end
```

### Dead Letter Queue

Handle failed workflows:

```ruby
class ShikibuWorker
  include Sidekiq::Worker

  sidekiq_options retry: false, dead: false

  sidekiq_retries_exhausted do |job, ex|
    # Move to custom dead letter handling
    FailedWorkflowService.handle(job, ex)
  end

  def perform(...)
    # ...
  end
end
```

## Monitoring

### With Sidekiq Web

```ruby
# config/routes.rb
require 'sidekiq/web'

Rails.application.routes.draw do
  mount Sidekiq::Web => '/sidekiq'
end
```

### Custom Metrics

```ruby
class ShikibuWorker
  include Sidekiq::Worker

  def perform(workflow_class, **input)
    start_time = Time.now

    instance_id = Shikibu.run(workflow_class.constantize, **input)

    # Record metrics
    StatsD.timing('shikibu.workflow.duration', Time.now - start_time)
    StatsD.increment('shikibu.workflow.started')

    instance_id
  rescue => e
    StatsD.increment('shikibu.workflow.failed')
    raise
  end
end
```

## Best Practices

### 1. Separate Queues

```yaml
# config/sidekiq.yml
:queues:
  - critical
  - default
  - workflows  # Dedicated queue for Shikibu
  - low
```

### 2. Configure Concurrency

```yaml
# config/sidekiq.yml
:concurrency: 10

# Limit workflow workers
:queues:
  - [workflows, 2]  # Max 2 concurrent workflow starts
  - [default, 5]
```

### 3. Idempotent Job Design

```ruby
class ProcessOrderJob < ApplicationJob
  def perform(order_id)
    # Check if already started
    order = Order.find(order_id)
    return if order.workflow_instance_id.present?

    instance_id = Shikibu.run(OrderWorkflow, order_id: order_id)
    order.update!(workflow_instance_id: instance_id)
  end
end
```

### 4. Use Job Unique Keys

With sidekiq-unique-jobs:

```ruby
class ProcessOrderJob < ApplicationJob
  include SidekiqUniqueJobs::Worker

  sidekiq_options lock: :until_executed,
                  lock_timeout: 0,
                  on_conflict: :log

  def perform(order_id)
    Shikibu.run(OrderWorkflow, order_id: order_id)
  end
end
```

## When to Use What

| Scenario | Recommendation |
|----------|----------------|
| Short tasks (< 30s) | Sidekiq/ActiveJob directly |
| Long-running (minutes+) | Shikibu workflow |
| Needs crash recovery | Shikibu workflow |
| Needs compensation | Shikibu workflow |
| Fire-and-forget | Sidekiq/ActiveJob |
| Must complete eventually | Shikibu workflow |
