# frozen_string_literal: true

require 'active_job' if defined?(ActiveJob)

module Shikibu
  module Integrations
    # ActiveJob integration for Rails
    #
    # @example config/initializers/shikibu.rb
    #   Shikibu.configure do |config|
    #     config.database_url = ENV['DATABASE_URL']
    #     config.auto_migrate = Rails.env.development?
    #   end
    #
    # @example Using the workflow job
    #   class ProcessOrderJob < Shikibu::Integrations::WorkflowJob
    #     self.workflow_class = OrderSaga
    #   end
    #
    #   ProcessOrderJob.perform_later(order_id: '123', amount: 99.99)
    #
    # @example Or inline
    #   Shikibu::Integrations::WorkflowJob.perform_later(
    #     workflow_class: 'OrderSaga',
    #     order_id: '123'
    #   )
    #
    module ActiveJob
      # Base job for running workflows
      class WorkflowJob < ::ActiveJob::Base
        queue_as :shikibu

        class << self
          attr_accessor :workflow_class
        end

        # Run a workflow
        # @param workflow_class [String, nil] Workflow class name (if not set on class)
        # @param input [Hash] Input parameters
        def perform(workflow_class: nil, **input)
          klass = resolve_workflow_class(workflow_class)
          Shikibu.run(klass, **input)
        end

        private

        def resolve_workflow_class(name)
          return self.class.workflow_class if self.class.workflow_class

          raise ArgumentError, 'workflow_class not specified' unless name

          Object.const_get(name)
        end
      end

      # Job for resuming workflows
      class ResumeJob < ::ActiveJob::Base
        queue_as :shikibu

        def perform(instance_id)
          Shikibu.app.resume_workflow(instance_id)
        rescue LockNotAcquiredError
          # Another worker got it, retry later
          self.class.set(wait: 1.second).perform_later(instance_id)
        end
      end

      # Job for processing expired timers
      class TimerJob < ::ActiveJob::Base
        queue_as :shikibu

        def perform(instance_id, timer_id)
          storage = Shikibu.app.storage

          # Record timer expiration
          storage.append_history(
            instance_id: instance_id,
            activity_id: timer_id,
            event_type: EventType::TIMER_EXPIRED,
            event_data: { timer_id: timer_id, expired_at: Time.now.iso8601 }
          )

          # Remove timer subscription
          storage.remove_timer(instance_id: instance_id, timer_id: timer_id)

          # Resume workflow
          Shikibu.app.resume_workflow(instance_id)
        end
      end
    end

    # Convenience alias
    WorkflowJob = ActiveJob::WorkflowJob
  end
end
