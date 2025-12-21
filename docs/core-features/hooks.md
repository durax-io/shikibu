# Lifecycle Hooks

Shikibu provides a hook system for observability, logging, and monitoring. You can implement custom hooks to integrate with tools like OpenTelemetry, Datadog, Logfire, or any other observability platform.

## Overview

Hooks use Ruby's duck typing - implement only the methods you need. Shikibu uses safe navigation (`&.`) to call hooks, so missing methods are silently skipped.

## Available Hooks

| Hook | Description | Parameters |
|------|-------------|------------|
| `on_workflow_start` | Workflow execution started | `instance_id, workflow_name, input_data` |
| `on_workflow_complete` | Workflow completed successfully | `instance_id, workflow_name, result` |
| `on_workflow_failed` | Workflow failed with exception | `instance_id, workflow_name, error` |
| `on_workflow_cancelled` | Workflow was cancelled | `instance_id, workflow_name` |
| `on_activity_start` | Activity execution started | `instance_id, activity_id, activity_name, attempt` |
| `on_activity_complete` | Activity completed | `instance_id, activity_id, activity_name, result, cache_hit` |
| `on_activity_failed` | Activity failed (after all retries) | `instance_id, activity_id, activity_name, error, attempt` |
| `on_activity_retry` | Activity about to retry | `instance_id, activity_id, activity_name, error, attempt, delay` |
| `on_event_sent` | Event/message published | `event_type, event_source, event_data` |
| `on_event_received` | Event/message received | `instance_id, event_type, event_data` |

## Basic Usage

```ruby
class MyHooks
  def on_workflow_start(instance_id, workflow_name, input_data)
    puts "[#{Time.now}] Workflow started: #{workflow_name} (#{instance_id})"
  end

  def on_workflow_complete(instance_id, workflow_name, result)
    puts "[#{Time.now}] Workflow completed: #{workflow_name} (#{instance_id})"
  end

  def on_activity_retry(instance_id, activity_id, activity_name, error, attempt, delay)
    puts "[#{Time.now}] Retrying #{activity_name} (attempt #{attempt}, delay #{delay}s): #{error.message}"
  end
end

Shikibu.configure do |config|
  config.database_url = ENV['DATABASE_URL']
  config.hooks = MyHooks.new
end
```

## Comprehensive Example

```ruby
class ObservabilityHooks
  def initialize(logger: Logger.new($stdout))
    @logger = logger
  end

  # Workflow lifecycle
  def on_workflow_start(instance_id, workflow_name, input_data)
    @logger.info("workflow.started", {
      instance_id: instance_id,
      workflow: workflow_name,
      input_keys: input_data.keys
    })
  end

  def on_workflow_complete(instance_id, workflow_name, result)
    @logger.info("workflow.completed", {
      instance_id: instance_id,
      workflow: workflow_name
    })
  end

  def on_workflow_failed(instance_id, workflow_name, error)
    @logger.error("workflow.failed", {
      instance_id: instance_id,
      workflow: workflow_name,
      error: error.class.name,
      message: error.message
    })
  end

  def on_workflow_cancelled(instance_id, workflow_name)
    @logger.warn("workflow.cancelled", {
      instance_id: instance_id,
      workflow: workflow_name
    })
  end

  # Activity lifecycle
  def on_activity_start(instance_id, activity_id, activity_name, attempt)
    @logger.debug("activity.started", {
      instance_id: instance_id,
      activity_id: activity_id,
      activity: activity_name,
      attempt: attempt
    })
  end

  def on_activity_complete(instance_id, activity_id, activity_name, result, cache_hit)
    @logger.debug("activity.completed", {
      instance_id: instance_id,
      activity_id: activity_id,
      activity: activity_name,
      cache_hit: cache_hit
    })
  end

  def on_activity_failed(instance_id, activity_id, activity_name, error, attempt)
    @logger.error("activity.failed", {
      instance_id: instance_id,
      activity_id: activity_id,
      activity: activity_name,
      error: error.class.name,
      message: error.message,
      attempts: attempt
    })
  end

  def on_activity_retry(instance_id, activity_id, activity_name, error, attempt, delay)
    @logger.warn("activity.retry", {
      instance_id: instance_id,
      activity_id: activity_id,
      activity: activity_name,
      error: error.class.name,
      message: error.message,
      attempt: attempt,
      delay_seconds: delay
    })
  end

  # Event lifecycle
  def on_event_sent(event_type, event_source, event_data)
    @logger.debug("event.sent", {
      type: event_type,
      source: event_source
    })
  end

  def on_event_received(instance_id, event_type, event_data)
    @logger.debug("event.received", {
      instance_id: instance_id,
      type: event_type
    })
  end
end
```

## OpenTelemetry Integration

```ruby
require 'opentelemetry-sdk'

class OpenTelemetryHooks
  def initialize
    @tracer = OpenTelemetry.tracer_provider.tracer('shikibu')
  end

  def on_workflow_start(instance_id, workflow_name, input_data)
    span = @tracer.start_span("workflow.#{workflow_name}")
    span.set_attribute('shikibu.instance_id', instance_id)
    span.set_attribute('shikibu.workflow', workflow_name)
    Thread.current[:shikibu_workflow_span] = span
  end

  def on_workflow_complete(instance_id, workflow_name, result)
    span = Thread.current[:shikibu_workflow_span]
    span&.finish
    Thread.current[:shikibu_workflow_span] = nil
  end

  def on_workflow_failed(instance_id, workflow_name, error)
    span = Thread.current[:shikibu_workflow_span]
    if span
      span.record_exception(error)
      span.status = OpenTelemetry::Trace::Status.error(error.message)
      span.finish
    end
    Thread.current[:shikibu_workflow_span] = nil
  end

  def on_activity_retry(instance_id, activity_id, activity_name, error, attempt, delay)
    span = Thread.current[:shikibu_workflow_span]
    span&.add_event('activity.retry', attributes: {
      'activity.name' => activity_name,
      'activity.id' => activity_id,
      'retry.attempt' => attempt,
      'retry.delay' => delay,
      'error.type' => error.class.name,
      'error.message' => error.message
    })
  end
end

Shikibu.configure do |config|
  config.database_url = ENV['DATABASE_URL']
  config.hooks = OpenTelemetryHooks.new
end
```

## Rails Integration

```ruby
# config/initializers/shikibu.rb
class RailsShikibuHooks
  def on_workflow_start(instance_id, workflow_name, input_data)
    Rails.logger.info("[Shikibu] Workflow started: #{workflow_name} (#{instance_id})")
    ActiveSupport::Notifications.instrument('shikibu.workflow.start', {
      instance_id: instance_id,
      workflow_name: workflow_name
    })
  end

  def on_workflow_failed(instance_id, workflow_name, error)
    Rails.logger.error("[Shikibu] Workflow failed: #{workflow_name} (#{instance_id}): #{error.message}")

    # Report to error tracking service
    Sentry.capture_exception(error, extra: {
      instance_id: instance_id,
      workflow_name: workflow_name
    }) if defined?(Sentry)
  end

  def on_activity_retry(instance_id, activity_id, activity_name, error, attempt, delay)
    Rails.logger.warn("[Shikibu] Retrying activity #{activity_name} (attempt #{attempt})")
  end
end

Shikibu.configure do |config|
  config.database_url = ENV['DATABASE_URL']
  config.hooks = RailsShikibuHooks.new
end
```

## Partial Implementation

You only need to implement the hooks you care about. All hooks are optional:

```ruby
class MinimalHooks
  # Only track failures
  def on_workflow_failed(instance_id, workflow_name, error)
    ErrorTracker.report(error, context: { workflow: workflow_name })
  end

  def on_activity_failed(instance_id, activity_id, activity_name, error, attempt)
    ErrorTracker.report(error, context: { activity: activity_name })
  end
end
```
