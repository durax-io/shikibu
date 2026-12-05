# Rails Integration

This guide covers integrating Shikibu with Ruby on Rails applications.

## Setup

### Add to Gemfile

```ruby
gem 'shikibu'
gem 'pg'  # Recommended for production
```

### Create Initializer

```ruby
# config/initializers/shikibu.rb
Shikibu.configure do |config|
  config.database_url = ENV['DATABASE_URL'] || Rails.configuration.database_configuration[Rails.env]['url']
  config.service_name = Rails.application.class.module_parent_name.underscore
  config.auto_migrate = Rails.env.development? || Rails.env.test?
end
```

### Register Compensations

```ruby
# config/initializers/shikibu_compensations.rb
Shikibu.register_compensation(:refund_order_payment) do |_ctx, order_id:|
  order = Order.find(order_id)
  PaymentService.refund(order)
end
```

### Define Workflows

Create a dedicated directory for workflows:

```ruby
# app/workflows/order_workflow.rb
class OrderWorkflow < Shikibu::Workflow
  workflow_name 'order_workflow'

  def execute(order_id:, user_id:)
    order = activity :load_order do
      Order.find(order_id)
    end

    payment = activity :process_payment do
      PaymentService.charge(order)
    end
    on_failure :refund_order_payment, order_id: order_id

    activity :send_confirmation do
      OrderMailer.confirmation(order).deliver_later
    end

    { order_id: order_id, payment: payment }
  end
end
```

### Autoload Workflows

```ruby
# config/application.rb
config.autoload_paths << Rails.root.join('app/workflows')
```

## Starting Workflows

### From Controllers

```ruby
class OrdersController < ApplicationController
  def create
    @order = Order.create!(order_params)

    # Start workflow asynchronously
    instance_id = Shikibu.run(OrderWorkflow,
      order_id: @order.id,
      user_id: current_user.id
    )

    @order.update!(workflow_instance_id: instance_id)

    redirect_to @order, notice: 'Order processing started'
  end

  def status
    @order = Order.find(params[:id])
    @status = Shikibu.status(@order.workflow_instance_id)

    render json: { status: @status }
  end
end
```

### From Background Jobs

```ruby
class ProcessOrderJob < ApplicationJob
  queue_as :default

  def perform(order_id)
    Shikibu.run(OrderWorkflow, order_id: order_id)
  end
end

# Enqueue
ProcessOrderJob.perform_later(order.id)
```

## Running the Worker

### Rake Task

```ruby
# lib/tasks/shikibu.rake
namespace :shikibu do
  desc 'Start Shikibu worker'
  task worker: :environment do
    # Load all workflow classes
    Dir[Rails.root.join('app/workflows/**/*.rb')].each { |f| require f }

    worker = Shikibu::Worker.new(Shikibu.app)

    # Handle signals for graceful shutdown
    Signal.trap('INT') { worker.stop }
    Signal.trap('TERM') { worker.stop }

    puts "Starting Shikibu worker..."
    worker.start
  end
end
```

Run with:

```bash
bundle exec rake shikibu:worker
```

### With Foreman

```yaml
# Procfile
web: bundle exec puma -C config/puma.rb
worker: bundle exec rake shikibu:worker
```

## CloudEvents Middleware

Mount the Rack middleware to receive CloudEvents:

```ruby
# config/routes.rb
Rails.application.routes.draw do
  # POST /shikibu/events
  mount Shikibu::Middleware::RackApp.new => '/shikibu'
end
```

`RackApp.new` uses `Shikibu.app`; it takes no Shikibu app. Below the mount point it answers `POST /events` (CloudEvents), the health checks and the workflow routes ([Rack: Paths](rack.md#paths)).

### Event Handler Workflow

An event handler is a workflow named after the event type it handles. Each event of that type starts an instance, and the event's data gives the keyword arguments:

```ruby
class PaymentCompleted < Shikibu::Workflow
  workflow_name 'payment.completed'  # The event type it handles
  event_handler true

  def execute(order_id:)
    activity :update_order do
      Order.find(order_id).update!(status: 'paid')
    end
  end
end

class PaymentFailed < Shikibu::Workflow
  workflow_name 'payment.failed'
  event_handler true

  def execute(order_id:)
    activity :cancel_order do
      Order.find(order_id).update!(status: 'payment_failed')
    end
  end
end
```

Register them in the web process, where the middleware starts them, for example at the end of the initializer:

```ruby
Rails.application.config.after_initialize do
  Shikibu.app.register PaymentCompleted
  Shikibu.app.register PaymentFailed
end
```

## Using with ActiveRecord

### Transactions

```ruby
# Register compensation
Shikibu.register_compensation(:destroy_order) do |_ctx, order_id:|
  Order.find(order_id).destroy
end

# In workflow
def execute(order_id:)
  # Activity wraps AR transaction
  order = activity :create_order do
    Order.transaction do
      order = Order.create!(...)
      OrderItem.create!(...)
      order
    end
  end

  on_failure :destroy_order, order_id: order_id
end
```

### Avoiding N+1 in Activities

```ruby
def execute(user_id:)
  # Load with associations in activity
  orders = activity :load_orders do
    Order.where(user_id: user_id)
         .includes(:items, :payments)
         .to_a  # Force load
  end

  orders.each do |order|
    activity :"process_#{order.id}" do
      process_order(order)
    end
  end
end
```

## Configuration by Environment

```ruby
# config/initializers/shikibu.rb
Shikibu.configure do |config|
  case Rails.env
  when 'development'
    config.database_url = 'sqlite://db/shikibu_development.db'
    config.auto_migrate = true
  when 'test'
    config.database_url = 'sqlite://db/shikibu_test.db'
    config.auto_migrate = true
  when 'production'
    config.database_url = ENV.fetch('SHIKIBU_DATABASE_URL', ENV['DATABASE_URL'])
    config.auto_migrate = false
    config.use_listen_notify = true
  end

  config.service_name = "myapp-#{Rails.env}"
end
```

## Testing

### RSpec Setup

```ruby
# spec/rails_helper.rb
RSpec.configure do |config|
  config.before(:each) do
    Shikibu.clear_registry!
  end
end
```

### Testing Workflows

```ruby
# spec/workflows/order_workflow_spec.rb
require 'rails_helper'

RSpec.describe OrderWorkflow do
  let(:app) do
    Shikibu::App.new(
      database_url: 'sqlite://db/shikibu_test.db',
      service_name: 'test',
      auto_migrate: true
    )
  end

  before do
    app.register(OrderWorkflow)
  end

  after do
    app.shutdown
  end

  it 'processes an order successfully' do
    order = create(:order)

    instance_id = app.start_workflow(OrderWorkflow,
      order_id: order.id,
      user_id: order.user_id
    )

    # Run worker synchronously
    worker = Shikibu::Worker.new(app)
    worker.run_once

    expect(Shikibu.status(instance_id)).to eq('completed')
  end
end
```

## Monitoring

### With Rails Instrumentation

```ruby
class ShikibuHooks
  def on_workflow_start(instance_id, workflow_name, input)
    ActiveSupport::Notifications.instrument('workflow.start.shikibu', {
      instance_id: instance_id,
      workflow_name: workflow_name
    })
  end

  def on_workflow_complete(instance_id, workflow_name, result)
    ActiveSupport::Notifications.instrument('workflow.complete.shikibu', {
      instance_id: instance_id,
      workflow_name: workflow_name
    })
  end

  def on_activity_failed(instance_id, activity_id, name, error, attempts)
    Rails.logger.error "Activity failed: #{name} - #{error.message}"
    Sentry.capture_exception(error) if defined?(Sentry)
  end
end

Shikibu.configure do |config|
  config.hooks = ShikibuHooks.new
end
```

## Best Practices

1. **Use PostgreSQL in production** for distributed workers and LISTEN/NOTIFY
2. **Run separate worker processes** instead of threading in web processes
3. **Monitor worker health** with a process manager (systemd, Kubernetes, etc.)
4. **Configure a shutdown drain** with `shutdown_drain_timeout` so in-flight activities can finish at a safe boundary; use `ctx.stop_requested?` inside long-running activity bodies
5. **Use `exclusive_worker_id` only for a truly singular machine identity**, such as a Kubernetes pod name from the Downward API (`metadata.name`) or `FLY_MACHINE_ID` on Fly. Never use a service name shared by replicas or a hostname shared through `hostNetwork`; overlapping use lets the newer app take the older app's locks, after which fencing rejects the older app's writes
6. **Version workflow names** when making breaking changes
7. **Keep workflows focused** - delegate complex logic to service objects
