# frozen_string_literal: true

require 'spec_helper'
require 'digest'
require 'json'

RSpec.describe 'Activity info and idempotency keys' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'activity-info', auto_migrate: true) }
  let(:storage) { app.storage }

  before do
    Shikibu.clear_registry!
  end

  after do
    app.shutdown
    app.storage.close
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def activity_key(instance_id, iteration, activity_id)
    Digest::SHA256.hexdigest(JSON.generate(['shikibu.activity.v1', instance_id, iteration, activity_id]))
  end

  def compensation_key(instance_id, compensation_id)
    Digest::SHA256.hexdigest(JSON.generate(['shikibu.compensation.v1', instance_id, compensation_id]))
  end

  def plain_instance(instance_id)
    storage.save_workflow_definition(workflow_name: 'ai_plain', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: instance_id, workflow_name: 'ai_plain', source_hash: 'h',
                            owner_service: 'test', input_data: {})
  end

  it 'keeps one key across retries while the attempt number increases' do
    attempts = []
    workflow_class = Class.new(Shikibu::Workflow) do
      workflow_name 'ai_retry_workflow'

      define_method(:execute) do
        activity(:flaky, retry_policy: Shikibu::RetryPolicy.new(max_attempts: 3, base_delay: 0)) do
          attempts << ctx.activity_info
          raise 'not yet' if attempts.length < 3

          'ok'
        end
      end
    end
    app.register(workflow_class)

    instance_id = app.start_workflow(workflow_class, instance_id: 'ai-retry')

    expect(app.get_status(instance_id)).to eq('completed')
    expect(attempts.length).to eq(3)
    expect(attempts.map(&:attempt)).to eq([1, 2, 3])
    expect(attempts.map(&:activity_id)).to eq(['flaky:1'] * 3)
    expect(attempts.map(&:workflow_name)).to eq(['ai_retry_workflow'] * 3)
    expect(attempts.map(&:instance_id)).to eq([instance_id] * 3)
    expect(attempts.map(&:compensation)).to eq([false] * 3)
    expect(attempts.first).to be_frozen

    expected_key = activity_key(instance_id, 0, 'flaky:1')
    expect(attempts.map(&:idempotency_key).uniq).to eq([expected_key])
  end

  it 'uses the same key when a later run executes the activity again after its run was lost' do
    executions = []
    workflow_class = Class.new(Shikibu::Workflow) do
      workflow_name 'ai_lost_run_workflow'

      define_method(:execute) do
        activity(:fragile, retry_policy: Shikibu::RetryPolicy.none) do
          executions << ctx.activity_info
          raise Shikibu::RunAbortedError, 'the run was lost' if executions.length == 1

          'ok'
        end
      end
    end
    app.register(workflow_class)

    instance_id = 'ai-lost-run'
    expect { app.start_workflow(workflow_class, instance_id: instance_id) }.not_to raise_error
    expect(app.get_status(instance_id)).to eq('running')
    expect(storage.get_history(instance_id)).to be_empty

    app.resume_workflow(instance_id)

    expect(app.get_status(instance_id)).to eq('completed')
    expect(executions.length).to eq(2)
    expect(executions.map(&:attempt)).to eq([1, 1])
    expect(executions.map(&:activity_id)).to eq(['fragile:1'] * 2)
    expect(executions.map(&:idempotency_key).uniq.length).to eq(1)
  end

  it 'uses different keys for repeated calls in a run and for another instance' do
    observations = []
    workflow_class = Class.new(Shikibu::Workflow) do
      workflow_name 'ai_repeated_workflow'

      define_method(:execute) do
        activity(:repeat) { observations << ctx.activity_info }
        activity(:repeat) { observations << ctx.activity_info }
        {}
      end
    end
    app.register(workflow_class)

    app.start_workflow(workflow_class, instance_id: 'ai-repeat-a')
    app.start_workflow(workflow_class, instance_id: 'ai-repeat-b')

    by_instance = observations.group_by(&:instance_id)
    first_a, second_a = by_instance['ai-repeat-a']
    first_b, = by_instance['ai-repeat-b']

    expect(first_a.activity_id).to eq('repeat:1')
    expect(second_a.activity_id).to eq('repeat:2')
    expect(first_a.idempotency_key).not_to eq(second_a.idempotency_key)
    expect(first_a.idempotency_key).not_to eq(first_b.idempotency_key)
  end

  it 'uses iteration zero before recur, a larger fixed iteration after it, and a new key there' do
    observations = []
    second_iteration_runs = 0
    workflow_class = Class.new(Shikibu::Workflow) do
      workflow_name 'ai_recur_workflow'

      define_method(:execute) do |count: 0|
        activity(:step) do
          observations << { count: count, iteration: ctx.iteration, info: ctx.activity_info }
          if count == 1
            second_iteration_runs += 1
            raise Shikibu::RunAbortedError, 'lost the first run of the iteration' if second_iteration_runs == 1
          end
          count
        end

        if count.zero?
          recur(count: 1)
        else
          { done: true }
        end
      end
    end
    app.register(workflow_class)

    instance_id = 'ai-recur'
    app.start_workflow(workflow_class, instance_id: instance_id)
    expect(app.get_status(instance_id)).to eq('recurred')

    iteration = storage.max_archived_history_id(instance_id)
    expect(iteration).to be_positive

    app.resume_workflow(instance_id)
    expect(app.get_status(instance_id)).to eq('running')
    app.resume_workflow(instance_id)
    expect(app.get_status(instance_id)).to eq('completed')

    first_iteration = observations.find { |entry| entry[:count].zero? }
    second_iteration = observations.select { |entry| entry[:count] == 1 }
    expect(second_iteration.length).to eq(2)

    expect(first_iteration[:iteration]).to eq(0)
    expect(second_iteration.map { |entry| entry[:iteration] }).to eq([iteration, iteration])
    expect(first_iteration[:info].idempotency_key).to eq(activity_key(instance_id, 0, 'step:1'))
    expect(second_iteration.map { |entry| entry[:info].idempotency_key }.uniq)
      .to eq([activity_key(instance_id, iteration, 'step:1')])
    expect(first_iteration[:info].idempotency_key).not_to eq(second_iteration.first[:info].idempotency_key)
  end

  it 'returns nil in workflow code and keeps the outer info in a nested activity' do
    observations = {}
    standalone = Shikibu::Activity.new(:ai_standalone_probe) do |ctx|
      observations[:standalone] = ctx.activity_info
      'standalone ok'
    end
    workflow_class = Class.new(Shikibu::Workflow) do
      workflow_name 'ai_nested_info_workflow'

      define_method(:execute) do
        observations[:workflow] = ctx.activity_info
        activity(:outer) do
          observations[:outer] = ctx.activity_info
          observations[:nested] = activity(:inner) { ctx.activity_info }
          'outer ok'
        end
        standalone.call(ctx)
        {}
      end
    end
    app.register(workflow_class)

    instance_id = app.start_workflow(workflow_class, instance_id: 'ai-nested-info')

    expect(app.get_status(instance_id)).to eq('completed')
    expect(observations[:workflow]).to be_nil
    expect(observations[:outer].activity_id).to eq('outer:1')
    expect(observations[:nested]).to equal(observations[:outer])
    expect(observations[:standalone].activity_id).to eq('ai_standalone_probe:1')
    expect(observations[:standalone].attempt).to eq(1)
    expect(observations[:standalone].compensation).to be(false)
    expect(observations[:standalone].idempotency_key)
      .to eq(activity_key(instance_id, 0, 'ai_standalone_probe:1'))
  end

  it 'gives an in-run compensation the compensated activity id, attempt 1, and its own stable key' do
    activity_infos = []
    compensation_infos = []
    Shikibu.register_compensation(:ai_undo_in_run) do |ctx, **|
      compensation_infos << ctx.activity_info
    end
    workflow_class = Class.new(Shikibu::Workflow) do
      workflow_name 'ai_compensation_workflow'

      define_method(:execute) do
        activity(:charge) do
          activity_infos << ctx.activity_info
          'charged'
        end
        on_failure :ai_undo_in_run
        activity(:explode, retry_policy: Shikibu::RetryPolicy.none) { raise 'workflow boom' }
        {}
      end
    end
    app.register(workflow_class)

    instance_id = 'ai-compensation-in-run'
    expect { app.start_workflow(workflow_class, instance_id: instance_id) }.to raise_error('workflow boom')

    expect(activity_infos.length).to eq(1)
    expect(compensation_infos.length).to eq(1)
    compensation_info = compensation_infos.first
    expect(compensation_info.compensation).to be(true)
    expect(compensation_info.activity_id).to eq('charge:1')
    expect(compensation_info.attempt).to eq(1)
    expect(compensation_info.instance_id).to eq(instance_id)
    expect(compensation_info.workflow_name).to eq('ai_compensation_workflow')

    compensation_event = storage.get_history(instance_id).find do |event|
      event[:event_type] == Shikibu::EventType::COMPENSATION_EXECUTED
    end
    compensation_id = compensation_event[:data][:compensation_id]
    expect(compensation_info.idempotency_key).to eq(compensation_key(instance_id, compensation_id))
    expect(compensation_info.idempotency_key).not_to eq(activity_infos.first.idempotency_key)
  end

  it 'uses the same compensation key when compensation recovery executes the entry again' do
    instance_id = 'ai-compensation-recovery'
    plain_instance(instance_id)
    storage.push_compensation(instance_id: instance_id, activity_id: 'charge:1',
                              activity_name: 'ai_undo_recovery', args: {})
    compensation_id = storage.get_compensations(instance_id).first[:id]
    storage.update_instance_status(instance_id, Shikibu::Status::COMPENSATING)

    calls = 0
    compensation_infos = []
    Shikibu.register_compensation(:ai_undo_recovery) do |ctx, **|
      calls += 1
      compensation_infos << ctx.activity_info
      raise Shikibu::RunAbortedError, 'crashed during compensation' if calls == 1
    end

    expect { app.resume_workflow(instance_id) }.to raise_error(Shikibu::RunAbortedError)
    expect { app.resume_workflow(instance_id) }.not_to raise_error

    expect(compensation_infos.length).to eq(2)
    expect(compensation_infos.map(&:attempt)).to eq([1, 1])
    expect(compensation_infos.map(&:compensation)).to eq([true, true])
    expect(compensation_infos.map(&:activity_id)).to eq(['charge:1'] * 2)
    expect(compensation_infos.map(&:idempotency_key).uniq)
      .to eq([compensation_key(instance_id, compensation_id)])
    expect(app.get_status(instance_id)).to eq('failed')
  end

  it 'reads the largest archived history id, or zero when the instance has no archive' do
    instance_id = 'ai-archive-max'
    plain_instance(instance_id)

    expect(storage.max_archived_history_id(instance_id)).to eq(0)

    storage.append_history(instance_id: instance_id, activity_id: 'step:1',
                           event_type: Shikibu::EventType::ACTIVITY_COMPLETED, event_data: { result: 1 })
    storage.archive_history(instance_id)
    first_max = storage.max_archived_history_id(instance_id)
    expect(first_max).to be_positive

    storage.append_history(instance_id: instance_id, activity_id: 'step:1',
                           event_type: Shikibu::EventType::ACTIVITY_COMPLETED, event_data: { result: 2 })
    storage.archive_history(instance_id)
    expect(storage.max_archived_history_id(instance_id)).to be > first_max
  end
end
