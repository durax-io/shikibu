# frozen_string_literal: true

require_relative 'shikibu/version'
require_relative 'shikibu/constants'
require_relative 'shikibu/errors'
require_relative 'shikibu/retry_policy'
require_relative 'shikibu/activity_info'

# CloudEvents-native Durable Execution framework for Ruby.
module Shikibu
  class << self
    # Global app instance
    attr_accessor :app

    # Registry for workflow definitions
    def workflow_registry
      @workflow_registry ||= {}
    end

    # Register a workflow class
    def register_workflow(workflow_class)
      name = workflow_class.workflow_name
      workflow_registry[name] = workflow_class
    end

    # Get a registered workflow by name
    def get_workflow(name)
      workflow_registry[name]
    end

    # Registry for compensation functions (Romancy/Edda compatible)
    def compensation_registry
      @compensation_registry ||= {}
    end

    # Register a compensation function
    # @param name [Symbol, String] Compensation function name
    # @param block [Proc] Compensation logic
    # @example
    #   Shikibu.register_compensation(:refund_payment) do |ctx, payment_id:|
    #     PaymentService.refund(payment_id)
    #   end
    def register_compensation(name, &block)
      compensation_registry[name.to_s] = block
    end

    # Get a registered compensation function by name
    # @param name [String] Compensation function name
    # @return [Proc, nil] Compensation function or nil if not found
    def get_compensation(name)
      return nil if name.nil?

      compensation_registry[name.to_s]
    end

    # Clear all registered workflows and compensations (mainly for testing)
    def clear_registry!
      @workflow_registry = {}
      @compensation_registry = {}
      @app = nil
    end

    # Configure the global app
    def configure
      config = Configuration.new
      yield config
      @app = App.new(
        database_url: config.database_url,
        service_name: config.service_name,
        auto_migrate: config.auto_migrate,
        hooks: config.hooks,
        use_listen_notify: config.use_listen_notify
      )
    end

    # Run a workflow
    def run(workflow, **input)
      ensure_app!

      if workflow.is_a?(Class)
        app.register(workflow) unless workflow_registry.key?(workflow.workflow_name)
        app.start_workflow(workflow, **input)
      else
        # Instance passed - extract class and input
        workflow_class = workflow.class
        app.register(workflow_class) unless workflow_registry.key?(workflow_class.workflow_name)
        app.start_workflow(workflow_class, **workflow.input)
      end
    end

    # Get workflow status
    def status(instance_id)
      ensure_app!
      app.get_status(instance_id)
    end

    # Get workflow result
    def result(instance_id)
      ensure_app!
      app.get_result(instance_id)
    end

    # Send event to workflows
    def send_event(event_type, data, metadata: nil)
      ensure_app!
      app.send_event(event_type, data, metadata: metadata)
    end

    private

    def ensure_app!
      raise Error, 'Shikibu not configured. Call Shikibu.configure first.' unless @app
    end
  end

  # Configuration object
  class Configuration
    attr_accessor :database_url, :service_name, :auto_migrate, :hooks, :use_listen_notify

    def initialize
      @database_url = 'sqlite://shikibu.db'
      @service_name = 'shikibu'
      @auto_migrate = false
      @hooks = nil
      @use_listen_notify = nil # nil = auto-detect, true/false = manual
    end
  end
end

# Core requires (needed before App is loaded)
require_relative 'shikibu/notify/notify_base'
require_relative 'shikibu/notify/wake_event'
require_relative 'shikibu/locking'
require_relative 'shikibu/message_data'
require_relative 'shikibu/targeted_receive'
require_relative 'shikibu/channels'
require_relative 'shikibu/actors'
require_relative 'shikibu/blobs'
require_relative 'shikibu/fs'
require_relative 'shikibu/tasks'
require_relative 'shikibu/context'
require_relative 'shikibu/typed_payload'
require_relative 'shikibu/patching'
require_relative 'shikibu/history_stats'
require_relative 'shikibu/external_messages'
require_relative 'shikibu/requests'
require_relative 'shikibu/children'
require_relative 'shikibu/values'
require_relative 'shikibu/workflow'
require_relative 'shikibu/cron/zone_table'
require_relative 'shikibu/cron/expression'
require_relative 'shikibu/supervisor'
require_relative 'shikibu/schedules'
require_relative 'shikibu/activity'
require_relative 'shikibu/storage/migrations'
require_relative 'shikibu/storage/sequel_storage'
require_relative 'shikibu/outbox/relayer'
require_relative 'shikibu/replay'
require_relative 'shikibu/worker'
require_relative 'shikibu/app'
require_relative 'shikibu/middleware/rack_app'

# Optional integrations (autoload)
module Shikibu
  # Framework integrations (Sidekiq, ActiveJob).
  module Integrations
    autoload :ActiveJob, 'shikibu/integrations/active_job'
    autoload :Sidekiq, 'shikibu/integrations/sidekiq'
  end
end
