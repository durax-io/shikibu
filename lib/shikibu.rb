# frozen_string_literal: true

require_relative 'shikibu/version'
require_relative 'shikibu/constants'
require_relative 'shikibu/errors'
require_relative 'shikibu/retry_policy'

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

    # Clear all registered workflows (mainly for testing)
    def clear_registry!
      @workflow_registry = {}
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
        hooks: config.hooks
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
    attr_accessor :database_url, :service_name, :auto_migrate, :hooks

    def initialize
      @database_url = 'sqlite://shikibu.db'
      @service_name = 'shikibu'
      @auto_migrate = false
      @hooks = nil
    end
  end
end

# Autoloads for lazy loading
module Shikibu
  autoload :App, 'shikibu/app'
  autoload :Workflow, 'shikibu/workflow'
  autoload :Activity, 'shikibu/activity'
  autoload :WorkflowContext, 'shikibu/context'
  autoload :ReplayEngine, 'shikibu/replay'
  autoload :Worker, 'shikibu/worker'

  # Storage
  module Storage
    autoload :SequelStorage, 'shikibu/storage/sequel_storage'
    autoload :Migrations, 'shikibu/storage/migrations'
  end

  # Outbox
  module Outbox
    autoload :Relayer, 'shikibu/outbox/relayer'
    autoload :Transactional, 'shikibu/outbox/transactional'
  end

  # Middleware
  module Middleware
    autoload :RackApp, 'shikibu/middleware/rack_app'
  end

  # Integrations
  module Integrations
    autoload :ActiveJob, 'shikibu/integrations/active_job'
    autoload :Sidekiq, 'shikibu/integrations/sidekiq'
  end
end
