# frozen_string_literal: true

require 'spec_helper'

class ValuesLifecycleWorkflow < Shikibu::Workflow
  workflow_name 'values_lifecycle_wf'

  def execute
    set_value('progress', 'first')
    subscribe 'values-release', mode: :direct
    receive('values-release', mode: :direct)
    set_value('progress', 'second')
    { done: true }
  end
end

class ValuesReplayWorkflow < Shikibu::Workflow
  workflow_name 'values_replay_wf'

  def execute
    set_value('progress', 'written')
    subscribe 'values-replay-release', mode: :direct
    receive('values-replay-release', mode: :direct)
    { done: true }
  end
end

class ValuesRecurWorkflow < Shikibu::Workflow
  workflow_name 'values_recur_wf'

  def execute(iteration: 0)
    if iteration.zero?
      set_value('carried', 'across-recur')
      recur(iteration: 1)
    else
      { done: true }
    end
  end
end

class ValuesActivityRollbackWorkflow < Shikibu::Workflow
  workflow_name 'values_activity_rollback_wf'

  def execute
    activity(:set_then_fail, retry_policy: Shikibu::RetryPolicy.none) do
      set_value('activity', 'written')
      raise 'fail after setting the value'
    end
  end
end

class ValuesInvalidWorkflow < Shikibu::Workflow
  workflow_name 'values_invalid_wf'

  def execute
    errors = []
    begin
      set_value('bad/key', 'x')
    rescue Shikibu::InvalidArgumentError
      errors << 'slash'
    end
    begin
      cyclic = []
      cyclic << cyclic
      set_value('cyclic', cyclic)
    rescue Shikibu::InvalidArgumentError
      errors << 'cyclic'
    end
    { errors: errors }
  end
end

RSpec.describe 'Durable values' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'values-test', auto_migrate: true) }
  let(:storage) { app.storage }

  before do
    Shikibu.clear_registry!
    [ValuesLifecycleWorkflow, ValuesReplayWorkflow, ValuesRecurWorkflow, ValuesActivityRollbackWorkflow,
     ValuesInvalidWorkflow].each { |workflow| app.register(workflow) }
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def value_path(instance_id, key)
    "/actor/#{instance_id}/.durax/values/#{key}"
  end

  it 'sets and reads values across waiting and completion' do
    iid = app.start_workflow(ValuesLifecycleWorkflow, instance_id: 'values-life')
    expect(app.get_status(iid)).to eq('waiting_for_message')
    expect(app.get_value(iid, 'progress')).to eq('first')

    app.send_to_workflow(iid, 'values-release', 'go')
    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('completed')
    expect(app.get_value(iid, 'progress')).to eq('second')
  end

  it 'stores the exact shared actor-FS path and JSON bytes' do
    iid = app.start_workflow(ValuesLifecycleWorkflow, instance_id: 'values-wire')
    object = storage.fs_get(value_path(iid, 'progress'))
    expect(object).not_to be_nil
    expect(object[:owner]).to eq(iid)
    expect(object[:data].to_s).to eq('"first"')
  end

  it 'does not write again on replay' do
    iid = app.start_workflow(ValuesReplayWorkflow, instance_id: 'values-replay')
    expect(storage.fs_get(value_path(iid, 'progress'))[:version]).to eq(1)

    app.send_to_workflow(iid, 'values-replay-release', 'go')
    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('completed')
    expect(storage.fs_get(value_path(iid, 'progress'))[:version]).to eq(1)
  end

  it 'survives recur' do
    iid = app.start_workflow(ValuesRecurWorkflow, instance_id: 'values-recur')
    expect(app.get_status(iid)).to eq('recurred')
    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('completed')
    expect(app.get_value(iid, 'carried')).to eq('across-recur')
  end

  it 'rolls back with the activity transaction when set inside an activity' do
    expect do
      app.start_workflow(ValuesActivityRollbackWorkflow, instance_id: 'values-rollback')
    end.to raise_error(RuntimeError, 'fail after setting the value')
    expect(app.get_status('values-rollback')).to eq('failed')
    expect(storage.fs_get(value_path('values-rollback', 'activity'))).to be_nil
    expect(app.get_value('values-rollback', 'activity', 'default')).to eq('default')
  end

  it 'records invalid keys and unserializable values as invalid-argument step outcomes' do
    iid = app.start_workflow(ValuesInvalidWorkflow, instance_id: 'values-invalid')
    expect(app.get_result(iid)[:output]).to eq({ errors: %w[slash cyclic] })
    failures = storage.get_history(iid).select do |event|
      event[:activity_id].start_with?('shikibu.set_value') && event[:event_type] == 'ActivityFailed'
    end
    expect(failures.length).to eq(2)
    expect(failures.map { |event| event[:data][:code] }).to eq(%w[invalid_argument invalid_argument])
  end

  it 'reads a hand-written value at the shared path' do
    storage.save_workflow_definition(workflow_name: 'values_plain', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: 'values-manual', workflow_name: 'values_plain', source_hash: 'h',
                            owner_service: 'test', input_data: {})
    storage.fs_put(value_path('values-manual', 'manual'), '{"answer":42}', 'values-manual', 0)

    expect(app.get_value('values-manual', 'manual')).to eq({ answer: 42 })
  end

  it 'returns defaults and validates reads' do
    storage.save_workflow_definition(workflow_name: 'values_plain', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: 'values-read', workflow_name: 'values_plain', source_hash: 'h',
                            owner_service: 'test', input_data: {})

    expect(app.get_value('values-read', 'never-set')).to be_nil
    expect(app.get_value('values-read', 'never-set', 'fallback')).to eq('fallback')
    expect { app.get_value('missing-values', 'x') }.to raise_error(Shikibu::WorkflowNotFoundError)
    expect { app.get_value('', 'x') }.to raise_error(Shikibu::InvalidArgumentError)
    expect { app.get_value('values-read', '') }.to raise_error(Shikibu::InvalidArgumentError)
    expect { app.get_value('values-read', 'bad/key') }.to raise_error(Shikibu::InvalidArgumentError)
    expect { app.get_value('values-read', 'x' * 201) }.to raise_error(Shikibu::InvalidArgumentError)
  end
end
