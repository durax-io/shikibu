# frozen_string_literal: true

require_relative 'shikibu/version'
require_relative 'shikibu/constants'
require_relative 'shikibu/errors'
require_relative 'shikibu/retry_policy'

module Shikibu
  class << self
    # Registry for workflow definitions
    def workflow_registry
      @workflow_registry ||= {}
    end

    # Register a workflow class
    # @param workflow_class [Class] The workflow class to register
    def register_workflow(workflow_class)
      name = workflow_class.workflow_name
      workflow_registry[name] = workflow_class
    end

    # Get a registered workflow by name
    # @param name [String] The workflow name
    # @return [Class, nil]
    def get_workflow(name)
      workflow_registry[name]
    end

    # Clear all registered workflows (mainly for testing)
    def clear_registry!
      @workflow_registry = {}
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
end
