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

        # Worker for processing expired timers: fires through the same
        # fenced path as the in-process timer loop (Worker#fire_timer). A
        # timer that is gone, not yet due, or whose instance is not waiting
        # for it is left alone; the scheduler enqueues it again while it is
        # due and still there.
        class TimerWorker
          include ::Sidekiq::Job

          sidekiq_options queue: 'shikibu', retry: 3

          def perform(instance_id, timer_id)
            app = Shikibu.app
            timer = app.storage.find_expired_timer(instance_id: instance_id, timer_id: timer_id)
            return unless timer

            ResumeWorker.perform_async(instance_id) if Shikibu::Worker.new(app).fire_timer(timer)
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
