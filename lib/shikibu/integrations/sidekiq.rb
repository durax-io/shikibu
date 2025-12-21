# frozen_string_literal: true

begin
  require 'sidekiq'
rescue LoadError
  # Sidekiq not available
end

module Shikibu
  module Integrations
    # Sidekiq integration for background workflow processing
    #
    # @example config/initializers/shikibu.rb
    #   Shikibu.configure do |config|
    #     config.database_url = ENV['DATABASE_URL']
    #   end
    #
    # @example Running a workflow
    #   Shikibu::Integrations::Sidekiq::WorkflowWorker.perform_async(
    #     'OrderSaga',
    #     { 'order_id' => '123', 'amount' => 99.99 }
    #   )
    #
    # @example Custom worker class
    #   class ProcessOrderWorker
    #     include Sidekiq::Job
    #     sidekiq_options queue: 'workflows'
    #
    #     def perform(order_id, amount)
    #       Shikibu.run(OrderSaga, order_id: order_id, amount: amount)
    #     end
    #   end
    #
    module Sidekiq
      if defined?(::Sidekiq)
        # Worker for running workflows
        class WorkflowWorker
          include ::Sidekiq::Job

          sidekiq_options queue: 'shikibu', retry: 3

          def perform(workflow_class_name, input = {})
            klass = Object.const_get(workflow_class_name)
            symbolized_input = input.transform_keys(&:to_sym)
            Shikibu.run(klass, **symbolized_input)
          end
        end

        # Worker for resuming workflows
        class ResumeWorker
          include ::Sidekiq::Job

          sidekiq_options queue: 'shikibu', retry: 5

          def perform(instance_id)
            Shikibu.app.resume_workflow(instance_id)
          rescue LockNotAcquiredError
            # Retry with backoff
            self.class.perform_in(1 + rand, instance_id)
          end
        end

        # Worker for processing expired timers
        class TimerWorker
          include ::Sidekiq::Job

          sidekiq_options queue: 'shikibu', retry: 3

          def perform(instance_id, timer_id)
            storage = Shikibu.app.storage

            storage.append_history(
              instance_id: instance_id,
              activity_id: timer_id,
              event_type: EventType::TIMER_EXPIRED,
              event_data: { timer_id: timer_id, expired_at: Time.now.iso8601 }
            )

            storage.remove_timer(instance_id: instance_id, timer_id: timer_id)
            storage.update_instance_status(instance_id, Status::RUNNING)

            ResumeWorker.perform_async(instance_id)
          end
        end

        # Scheduler for checking timers (run with sidekiq-scheduler or similar)
        class TimerScheduler
          include ::Sidekiq::Job

          sidekiq_options queue: 'shikibu_scheduler', retry: false

          def perform
            storage = Shikibu.app.storage
            expired = storage.find_expired_timers(limit: 100)

            expired.each do |timer|
              TimerWorker.perform_async(timer[:instance_id], timer[:timer_id])
            end
          end
        end
      end
    end
  end
end
