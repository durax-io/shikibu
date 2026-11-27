# frozen_string_literal: true

require 'spec_helper'

$na_attempts = Hash.new(0)

# Hooks object: records which activities start, complete and retry (the other
# hooks are not set).
class NaHooks
  attr_reader :starts, :completes, :retries

  def initialize
    @starts = []
    @completes = []
    @retries = []
  end

  def on_activity_start
    ->(*args) { @starts << [args[1], args[2], args[3]] }
  end

  def on_activity_complete
    ->(*args) { @completes << [args[1], args[2], args[4]] }
  end

  def on_activity_retry
    ->(*args) { @retries << [args[1], args[2], args[4]] }
  end

  %i[on_activity_failed on_event_received on_event_sent on_workflow_cancelled on_workflow_complete
     on_workflow_failed on_workflow_start].each do |hook|
    define_method(hook) { nil }
  end
end

class NaProbe < Shikibu::Workflow
  workflow_name 'na_probe'

  def execute
    activity(:outer) { activity(:inner) { 'nested' } }
    first = activity(:inner) { 'top-level' }
    sleep 1
    { first: first }
  end
end

class NaHookedWorkflow < Shikibu::Workflow
  workflow_name 'na_hooked'

  def execute
    activity(:outer) { activity(:inner) { 'nested' } }
  end
end

class NaTransactionalWorkflow < Shikibu::Workflow
  workflow_name 'na_transactional'

  def execute(fail_outer:)
    activity(:outer, retry_policy: Shikibu::RetryPolicy.none) do
      activity(:inner) do
        Shikibu::FS.write(ctx, "/actor/#{ctx.instance_id}/nested-write", 'written', 0)
      end
      raise 'outer failed' if fail_outer

      'outer ok'
    end
  end
end

class NaRetryWorkflow < Shikibu::Workflow
  workflow_name 'na_retry'

  def execute
    activity(:outer, retry_policy: Shikibu::RetryPolicy.new(max_attempts: 2, base_delay: 0)) do
      $na_attempts[:outer] += 1
      activity(:inner, retry_policy: Shikibu::RetryPolicy.new(max_attempts: 5, base_delay: 0)) do
        $na_attempts[:inner] += 1
        raise 'inner first attempt' if $na_attempts[:inner] == 1

        'inner ok'
      end
    end
  end
end

NA_STANDALONE = Shikibu::Activity.new(:na_standalone) do |_ctx, value:|
  "standalone #{value}"
end

class NaWorkflowNestedStandalone < Shikibu::Workflow
  workflow_name 'na_workflow_nested_standalone'

  def execute
    activity(:outer) { NA_STANDALONE.call(ctx, value: 'call') }
  end
end

NA_STANDALONE_LEAF = Shikibu::Activity.new(:na_standalone_leaf) do |_ctx|
  'leaf'
end

NA_STANDALONE_OUTER = Shikibu::Activity.new(:na_standalone_outer) do |ctx|
  NA_STANDALONE_LEAF.call(ctx)
end

class NaStandaloneNestedStandalone < Shikibu::Workflow
  workflow_name 'na_standalone_nested_standalone'

  def execute
    NA_STANDALONE_OUTER.call(ctx)
  end
end

NA_COMPENSATION_ACTIVITY = Shikibu::Activity.new(:na_compensation_activity) do |_ctx|
  'compensated'
end

class NaCompensatedWorkflow < Shikibu::Workflow
  workflow_name 'na_compensated'

  def execute
    activity(:step) { 'step ok' }
    on_failure :na_compensate
    raise 'workflow boom'
  end
end

RSpec.describe 'Nested activities' do
  let(:hooks) { NaHooks.new }
  let(:app) do
    Shikibu::App.new(database_url: TestDatabase.url, service_name: 'nested-activity', auto_migrate: true, hooks: hooks)
  end
  let(:storage) { app.storage }

  before do
    Shikibu.clear_registry!
    $na_attempts = Hash.new(0)
    [NaProbe, NaHookedWorkflow, NaTransactionalWorkflow, NaRetryWorkflow, NaWorkflowNestedStandalone,
     NaStandaloneNestedStandalone, NaCompensatedWorkflow].each { |workflow| app.register(workflow) }
    Shikibu.register_compensation(:na_compensate) do |ctx, **|
      NA_COMPENSATION_ACTIVITY.call(ctx)
    end
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def expire_timer(instance_id)
    storage.append_history(instance_id: instance_id, activity_id: 'timer:1',
                           event_type: Shikibu::EventType::TIMER_EXPIRED, event_data: {})
    storage.remove_timer(instance_id: instance_id, timer_id: 'timer:1')
    storage.update_instance_status(instance_id, Shikibu::Status::RUNNING)
  end

  def activity_records(instance_id)
    storage.get_history(instance_id).select do |event|
      [Shikibu::EventType::ACTIVITY_COMPLETED, Shikibu::EventType::ACTIVITY_FAILED].include?(event[:event_type])
    end
  end

  it 'does not consume an activity id, so replay keeps later top-level results aligned' do
    iid = app.start_workflow(NaProbe)
    expire_timer(iid)
    app.resume_workflow(iid)

    expect(app.get_result(iid)[:output]).to eq({ first: 'top-level' })
    records = activity_records(iid)
    expect(records.map { |event| event[:activity_id] }).to eq(%w[outer:1 inner:1])
    expect(records.find { |event| event[:activity_id] == 'inner:1' }[:data][:result]).to eq('top-level')
  end

  it 'runs no activity hooks for the nested call' do
    iid = app.start_workflow(NaHookedWorkflow)

    expect(app.get_status(iid)).to eq('completed')
    expect(hooks.starts).to eq([['outer:1', 'outer', 1]])
    expect(hooks.completes).to eq([['outer:1', 'outer', false]])
  end

  it 'writes in the outer attempt transaction' do
    expect do
      app.start_workflow(NaTransactionalWorkflow, instance_id: 'na-tx-fail', fail_outer: true)
    end.to raise_error('outer failed')
    expect(storage.fs_get('/actor/na-tx-fail/nested-write')).to be_nil

    app.start_workflow(NaTransactionalWorkflow, instance_id: 'na-tx-ok', fail_outer: false)
    expect(storage.fs_get('/actor/na-tx-ok/nested-write')[:data]).to eq('written')
    expect(activity_records('na-tx-ok').map { |event| event[:activity_id] }).to eq(['outer:1'])
  end

  it 'treats a nested error as an error of the outer attempt' do
    iid = app.start_workflow(NaRetryWorkflow)

    expect(app.get_status(iid)).to eq('completed')
    expect($na_attempts[:inner]).to eq(2)
    expect($na_attempts[:outer]).to eq(2)
    completed = activity_records(iid).select { |event| event[:event_type] == Shikibu::EventType::ACTIVITY_COMPLETED }
    expect(completed.map { |event| event[:activity_id] }).to eq(['outer:1'])
    expect(activity_records(iid).map { |event| event[:activity_id] }).to eq(['outer:1'])
    expect(hooks.retries).to eq([['outer:1', 'outer', 1]])
  end

  it 'runs a standalone activity inside a workflow activity directly' do
    iid = app.start_workflow(NaWorkflowNestedStandalone)

    expect(app.get_result(iid)[:output]).to eq('standalone call')
    expect(activity_records(iid).map { |event| event[:activity_id] }).to eq(['outer:1'])
  end

  it 'runs a standalone activity inside another standalone activity directly' do
    iid = app.start_workflow(NaStandaloneNestedStandalone)

    expect(app.get_result(iid)[:output]).to eq('leaf')
    expect(activity_records(iid).map { |event| event[:activity_id] }).to eq(['na_standalone_outer:1'])
  end

  it 'runs an activity inside a compensation directly' do
    iid = 'na-compensated'
    expect { app.start_workflow(NaCompensatedWorkflow, instance_id: iid) }.to raise_error('workflow boom')

    expect(activity_records(iid).map { |event| event[:activity_id] }).to eq(['step:1'])
    expect(storage.get_history(iid).map { |event| event[:event_type] })
      .to include(Shikibu::EventType::COMPENSATION_EXECUTED)
  end
end
