# frozen_string_literal: true

RSpec.describe Shikibu::App do
  let(:app) do
    described_class.new(
      database_url: TestDatabase.url,
      service_name: 'test-service',
      auto_migrate: true,
      message_retention_days: 14
    )
  end

  after do
    app.shutdown if app.running?
    app.storage.close
    TestDatabase.cleanup
  end

  describe '#initialize' do
    it 'sets message_retention_days from configuration' do
      expect(app.message_retention_days).to eq(14)
    end

    it 'defaults message_retention_days to 7' do
      default_app = described_class.new(
        database_url: TestDatabase.url,
        service_name: 'test-service',
        auto_migrate: true
      )

      expect(default_app.message_retention_days).to eq(7)

      default_app.storage.close
    end
  end

  describe 'compensation transactions' do
    # Track compensation execution order
    let(:compensation_log) { [] }

    # Define test workflow with compensations
    let(:saga_workflow_class) do
      Class.new(Shikibu::Workflow) do
        workflow_name 'saga_test'

        define_method(:execute) do |fail_at: nil|
          activity :step1 do
            'step1_result'
          end
          on_failure :compensate_step1

          activity :step2 do
            'step2_result'
          end
          on_failure :compensate_step2

          if fail_at == :step3
            activity :step3, retry_policy: Shikibu::RetryPolicy.none do
              raise StandardError, 'step3 failed'
            end
          end

          { status: 'completed' }
        end
      end
    end

    before do
      log = compensation_log
      Shikibu.register_compensation(:compensate_step1) { |_ctx| log << :compensate_step1 }
      Shikibu.register_compensation(:compensate_step2) { |_ctx| log << :compensate_step2 }
      Shikibu.register_workflow(saga_workflow_class)
    end

    after do
      # Clear the workflow and compensations from registry
      Shikibu.workflow_registry.delete(saga_workflow_class.workflow_name)
      Shikibu.compensation_registry.delete('compensate_step1')
      Shikibu.compensation_registry.delete('compensate_step2')
    end

    it 'executes compensations in reverse order (LIFO) on failure' do
      expect do
        app.start_workflow(saga_workflow_class, fail_at: :step3)
      end.to raise_error(StandardError, 'step3 failed')

      # Compensations should run in reverse order: step2 first, then step1
      expect(compensation_log).to eq(%i[compensate_step2 compensate_step1])
    end

    it 'records compensation execution in history' do
      expect do
        app.start_workflow(saga_workflow_class, instance_id: 'comp-test-1', fail_at: :step3)
      end.to raise_error(StandardError)

      history = app.storage.get_history('comp-test-1')
      compensation_events = history.select do |e|
        e[:event_type] == Shikibu::EventType::COMPENSATION_EXECUTED
      end

      expect(compensation_events.length).to eq(2)
      # Romancy/Edda compatible format: activity_id includes table ID or activity_id
      # Each event should have activity_name in event_data
      expect(compensation_events.all? { |e| e[:activity_id].start_with?('compensation:') }).to be true
      activity_names = compensation_events.map { |e| e[:data][:activity_name] }
      expect(activity_names).to include('compensate_step1', 'compensate_step2')
    end

    it 'does not execute compensations on success' do
      instance_id = app.start_workflow(saga_workflow_class)

      expect(compensation_log).to be_empty

      # start_workflow returns instance_id, not the result
      instance = app.storage.get_instance(instance_id)
      expect(instance[:status]).to eq(Shikibu::Status::COMPLETED)
    end

    it 'continues with remaining compensations even if one fails' do
      log = compensation_log
      Shikibu.register_compensation(:comp1) { |_ctx| log << :comp1 }
      Shikibu.register_compensation(:comp2_failing) { |_ctx| raise StandardError, 'compensation failed' }
      Shikibu.register_compensation(:comp3) { |_ctx| log << :comp3 }

      failing_workflow = Class.new(Shikibu::Workflow) do
        workflow_name 'failing_compensation'

        define_method(:execute) do |**_input|
          activity :step1 do
            'result'
          end
          on_failure :comp1

          activity :step2 do
            'result'
          end
          on_failure :comp2_failing

          activity :step3 do
            'result'
          end
          on_failure :comp3

          activity :failing_step, retry_policy: Shikibu::RetryPolicy.none do
            raise StandardError, 'workflow failed'
          end

          { status: 'completed' }
        end
      end

      Shikibu.register_workflow(failing_workflow)

      expect do
        app.start_workflow(failing_workflow)
      end.to raise_error(StandardError, 'workflow failed')

      # comp3 should still execute even though comp2 (step2's compensation) fails
      # Order: comp3 (step3), comp2 (step2 - fails), comp1 (step1)
      expect(compensation_log).to eq(%i[comp3 comp1])

      Shikibu.workflow_registry.delete(failing_workflow.workflow_name)
      Shikibu.compensation_registry.delete('comp1')
      Shikibu.compensation_registry.delete('comp2_failing')
      Shikibu.compensation_registry.delete('comp3')
    end

    it 'updates workflow status to failed after compensation execution' do
      Shikibu.register_compensation(:slow_comp) { |_ctx| sleep 0.01 }

      slow_workflow = Class.new(Shikibu::Workflow) do
        workflow_name 'slow_compensation'

        define_method(:execute) do |**_input|
          activity :step1, retry_policy: Shikibu::RetryPolicy.none do
            'result'
          end
          on_failure :slow_comp

          raise StandardError, 'workflow failed'
        end
      end

      Shikibu.register_workflow(slow_workflow)

      expect do
        app.start_workflow(slow_workflow, instance_id: 'status-test-1')
      end.to raise_error(StandardError)

      # After completion, status should be 'failed'
      instance = app.storage.get_instance('status-test-1')
      expect(instance[:status]).to eq(Shikibu::Status::FAILED)

      Shikibu.workflow_registry.delete(slow_workflow.workflow_name)
      Shikibu.compensation_registry.delete('slow_comp')
    end
  end

  describe 'named compensation (Romancy/Edda compatible)' do
    let(:compensation_log) { [] }

    before do
      log = compensation_log
      # Register named compensation functions
      Shikibu.register_compensation(:refund_step1) do |_ctx, value:|
        log << [:refund_step1, value]
      end

      Shikibu.register_compensation(:refund_step2) do |_ctx, amount:|
        log << [:refund_step2, amount]
      end
    end

    after do
      Shikibu.compensation_registry.delete('refund_step1')
      Shikibu.compensation_registry.delete('refund_step2')
    end

    it 'executes named compensations with captured arguments' do
      named_workflow = Class.new(Shikibu::Workflow) do
        workflow_name 'named_compensation_test'

        define_method(:execute) do |**_input|
          result1 = activity :step1 do
            { id: 'payment-123' }
          end
          on_failure :refund_step1, value: result1[:id]

          result2 = activity :step2 do
            { amount: 100 }
          end
          on_failure :refund_step2, amount: result2[:amount]

          activity :failing_step, retry_policy: Shikibu::RetryPolicy.none do
            raise StandardError, 'intentional failure'
          end

          { status: 'completed' }
        end
      end

      Shikibu.register_workflow(named_workflow)

      expect do
        app.start_workflow(named_workflow, instance_id: 'named-comp-1')
      end.to raise_error(StandardError, 'intentional failure')

      # Compensations should execute in reverse order with captured arguments
      expect(compensation_log).to eq(
        [
          [:refund_step2, 100],
          [:refund_step1, 'payment-123']
        ]
      )

      # Check history has correct format
      history = app.storage.get_history('named-comp-1')
      compensation_events = history.select do |e|
        e[:event_type] == Shikibu::EventType::COMPENSATION_EXECUTED
      end

      expect(compensation_events.length).to eq(2)
      activity_names = compensation_events.map { |e| e[:data][:activity_name] }
      expect(activity_names).to include('refund_step1', 'refund_step2')

      Shikibu.workflow_registry.delete(named_workflow.workflow_name)
    end

    it 'raises error when using unregistered compensation name' do
      bad_workflow = Class.new(Shikibu::Workflow) do
        workflow_name 'unregistered_compensation'

        define_method(:execute) do |**_input|
          activity :step1 do
            'result'
          end
          on_failure :nonexistent_compensation, arg: 'value'

          { status: 'completed' }
        end
      end

      Shikibu.register_workflow(bad_workflow)

      expect do
        app.start_workflow(bad_workflow)
      end.to raise_error(ArgumentError, "Compensation 'nonexistent_compensation' not registered")

      Shikibu.workflow_registry.delete(bad_workflow.workflow_name)
    end

    it 'stores compensation args in database for crash recovery' do
      persist_workflow = Class.new(Shikibu::Workflow) do
        workflow_name 'persist_compensation'

        define_method(:execute) do |**_input|
          activity :charge do
            { payment_id: 'pay-456', amount: 50 }
          end
          on_failure :refund_step1, value: 'pay-456'

          # Simulate crash by not completing
          sleep 100 # Will timeout in test
        end
      end

      Shikibu.register_workflow(persist_workflow)
      # Build the app (and migrate) here: killing the thread below while it
      # still migrates would leave MySQL's non-transactional DDL half applied.
      app

      # Start workflow in a thread and kill it quickly
      thread = Thread.new do
        app.start_workflow(persist_workflow, instance_id: 'persist-comp-1')
      rescue StandardError
        # Expected
      end

      # Wait for activity to complete but not the sleep
      # Use longer sleep for CI stability
      sleep 0.5
      thread.kill
      thread.join

      # Check compensation was stored in DB
      compensations = app.storage.get_compensations('persist-comp-1')
      expect(compensations.length).to eq(1)
      expect(compensations.first[:activity_name]).to eq('refund_step1')
      # Args may have symbol or string keys depending on DB/JSON serialization
      args = compensations.first[:args]
      expect(args[:value] || args['value']).to eq('pay-456')

      Shikibu.workflow_registry.delete(persist_workflow.workflow_name)
    end
  end
end
