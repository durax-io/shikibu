# Shikibu

**Shikibu** - Named after Murasaki Shikibu, the renowned author of "The Tale of Genji", one of the world's first novels.

> CloudEvents-native Durable Execution framework for Ruby

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Ruby 3.3+](https://img.shields.io/badge/ruby-3.3+-red.svg)](https://www.ruby-lang.org/)

---

## Overview

Shikibu is a lightweight durable execution framework for Ruby that runs as a **library** in your application - no separate workflow server required. It provides automatic crash recovery through deterministic replay, allowing **long-running workflows** to survive process restarts and failures without losing progress.

**Perfect for**: Order processing, distributed transactions (Saga pattern), and any workflow that must survive crashes.

**Related Projects**:

- [Edda](https://github.com/i2y/edda) - Python version
- [Romancy](https://github.com/i2y/romancy) - Go version

## Key Features

- **Lightweight Library**: Runs in your application process - no separate server infrastructure
- **Durable Execution**: Deterministic replay with workflow history for automatic crash recovery
- **Workflow & Activity**: Clear separation between orchestration logic and business logic
- **Saga Pattern**: Automatic compensation on failure with `on_failure`
- **Multi-worker Execution**: Run workflows safely across multiple servers or containers
- **Transactional Outbox**: Reliable event publishing to external brokers with guaranteed delivery
- **CloudEvents Support**: Native support for CloudEvents protocol via Rack middleware
- **Event & Timer Waiting**: Free up worker resources while waiting for events or timers
- **Channel API**: Channel-based messaging (broadcast/competing/direct modes)
- **PostgreSQL LISTEN/NOTIFY**: Optional near-instant event delivery (PostgreSQL only)
- **Rails/Rack Integration**: Works with Rails, Sinatra, Hanami, and any Rack-compatible framework
- **Sidekiq/ActiveJob**: Background worker integration

## Use Cases

Shikibu excels at orchestrating **long-running workflows** that must survive failures:

- **Long-Running Jobs**: Order processing, data pipelines, batch jobs
- **Distributed Transactions**: Coordinate microservices with automatic compensation (Saga pattern)
- **Event-Driven Workflows**: React to external events with guaranteed delivery and automatic retry

### Business Process Automation

- **User Onboarding**: Send reminders if users haven't completed setup after N days
- **Payment Reminders**: Send escalating reminders before payment deadlines
- **Scheduled Notifications**: Shipping updates, subscription renewals

**Waiting functions**:

- `sleep(seconds)`: Wait for a relative duration
- `sleep_until(target_time)`: Wait until an absolute datetime
- `wait_event(event_type)`: Wait for external events

```ruby
class OnboardingReminder < Shikibu::Workflow
  workflow_name 'onboarding_reminder'

  def execute(user_id:)
    sleep(3 * 24 * 60 * 60)  # Wait 3 days

    unless check_completed(user_id)
      send_reminder(user_id)
    end
  end

  private

  def check_completed(user_id)
    activity :check_completed do
      UserService.completed?(user_id)
    end
  end

  def send_reminder(user_id)
    activity :send_reminder do
      NotificationService.send_reminder(user_id)
    end
  end
end
```

**Key benefit**: Workflows **never lose progress** - crashes and restarts are handled automatically through deterministic replay.

## Architecture

Shikibu runs as a lightweight library in your applications, with all workflow state stored in a shared database:

```mermaid
%%{init: {'theme':'base', 'themeVariables': {'primaryTextColor':'#1a1a1a', 'secondaryTextColor':'#1a1a1a', 'tertiaryTextColor':'#1a1a1a', 'textColor':'#1a1a1a', 'nodeTextColor':'#1a1a1a'}}}%%
graph TB
    subgraph ext["External Systems"]
        API[REST API<br/>Clients]
        CE[CloudEvents<br/>Producer]
    end

    subgraph cluster["Your Multiple Instances"]
        subgraph pod1["order-service Pod 1"]
            W1[Shikibu Workflow]
        end
        subgraph pod2["order-service Pod 2"]
            W2[Shikibu Workflow]
        end
        subgraph pod3["order-service Pod 3"]
            W3[Shikibu Workflow]
        end
    end

    DB[(Shared Database<br/>PostgreSQL/MySQL<br/>SQLite: single-machine only)]

    API -->|"Shikibu.run()<br/>(Direct Invocation)"| W1
    API -->|"Shikibu.run()<br/>(Direct Invocation)"| W2
    CE -->|"POST /cloudevents<br/>(CloudEvents)"| W1
    CE -->|"POST /cloudevents<br/>(CloudEvents)"| W3

    W1 <-->|Workflow<br/>State| DB
    W2 <-->|Workflow<br/>State| DB
    W3 <-->|Workflow<br/>State| DB

    style DB fill:#e1f5ff
    style W1 fill:#fff4e6
    style W2 fill:#fff4e6
    style W3 fill:#fff4e6
```

**Key Points**:

- Multiple workers can run simultaneously across different pods/servers
- Each workflow instance runs on only one worker at a time (automatic coordination)
- A worker claims only instances of the workflows it has registered
- `wait_event()` and `sleep()` free up worker resources while waiting
- Automatic crash recovery with stale lock cleanup and workflow auto-resume

## Quick Start

```ruby
require 'shikibu'

# Register compensation functions
Shikibu.register_compensation(:refund_payment) do |_ctx, order_id:|
  PaymentService.refund(order_id)
end

class OrderWorkflow < Shikibu::Workflow
  workflow_name 'order_workflow'

  def execute(order_id:, amount:)
    result = activity :process_payment do
      PaymentService.charge(order_id, amount)
    end

    on_failure :refund_payment, order_id: order_id

    { order_id: order_id, status: 'completed', payment: result }
  end
end

# Configure Shikibu
Shikibu.configure do |config|
  config.database_url = 'sqlite://workflow.db'
  config.service_name = 'order-service'
end

# Start a workflow
instance_id = Shikibu.run(OrderWorkflow, order_id: 'ORD-123', amount: 99.99)
puts "Started workflow: #{instance_id}"
```

**What happens on crash?**

1. Activities already executed return cached results from history
2. Workflow resumes from the last checkpoint
3. No manual intervention required

## Installation

Add Shikibu to your Gemfile:

```ruby
gem 'shikibu'
```

Then install:

```bash
bundle install
```

**Database Support**:

- **SQLite**: Included by default - Single-machine deployments only
- **PostgreSQL**: **Recommended for production** (distributed deployments, LISTEN/NOTIFY support)
- **MySQL**: Production (distributed deployments)

**Important**: For distributed execution (multiple worker pods/containers), you **must** use PostgreSQL or MySQL. SQLite's single-writer limitation makes it unsuitable for multi-pod deployments.

## Cross-Language Compatibility

Shikibu shares the same database schema with its sibling projects:

| Language | Project |
|----------|---------|
| Python | [Edda](https://github.com/i2y/edda) |
| Go | [Romancy](https://github.com/i2y/romancy) |
| Ruby | Shikibu |

All three can share the same database, with each framework processing only its own workflows (identified by the `framework` column).

## Next Steps

- **[Installation](getting-started/installation.md)**: Installation and setup guide
- **[Quick Start](getting-started/quick-start.md)**: Your first workflow
- **[Core Concepts](getting-started/concepts.md)**: Learn about workflows, activities, and durable execution
- **[Examples](examples/simple.md)**: See Shikibu in action
- **[Rails Integration](integrations/rails.md)**: Integrate with Ruby on Rails

## License

This project is licensed under the MIT License - see the [LICENSE](https://github.com/durax-io/shikibu/blob/main/LICENSE) file for details.

## Support

- **GitHub Issues**: [https://github.com/durax-io/shikibu/issues](https://github.com/durax-io/shikibu/issues)
- **GitHub Repository**: [https://github.com/durax-io/shikibu](https://github.com/durax-io/shikibu)
