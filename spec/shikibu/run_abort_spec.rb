# frozen_string_literal: true

require 'spec_helper'

$ra_side_effects = 0

class RunAbortPublishWorkflow < Shikibu::Workflow
  workflow_name 'run_abort_publish'

  def execute(mode: 'propagate')
    begin
      publish 'ra-channel', { n: 1 }
    rescue Shikibu::RunAbortedError
      raise if mode == 'propagate'
      return { returned: true } if mode == 'return'
    end

    activity(:after_abort) { $ra_side_effects += 1 }
    { finished: true }
  end
end

class RunAbortLockLossCompensation < Shikibu::Workflow
  workflow_name 'run_abort_lock_loss_compensation'

  def execute
    activity(:step) { 1 }
    on_failure :ra_undo
    begin
      publish 'ra-lost', { x: 1 }
    rescue Shikibu::LockLostError
      raise 'masked failure'
    end
    {}
  end
end

class ActivityCancellationWorkflow < Shikibu::Workflow
  workflow_name 'activity_cancellation'

  def execute
    activity(:cancelled, retry_policy: Shikibu::RetryPolicy.none) do
      raise Shikibu::WorkflowCancelledError, ctx.instance_id
    end
    {}
  end
end

class ActivityLockLossWorkflow < Shikibu::Workflow
  workflow_name 'activity_lock_loss'

  def execute
    activity(:lock_lost, retry_policy: Shikibu::RetryPolicy.none) do
      raise Shikibu::LockLostError, ctx.instance_id
    end
    {}
  end
end

class ActivityRunAbortWorkflow < Shikibu::Workflow
  workflow_name 'activity_run_abort'

  def execute
    activity(:run_abort, retry_policy: Shikibu::RetryPolicy.none) do
      raise Shikibu::RunAbortedError, 'aborted'
    end
    {}
  end
end

class RaBombError < StandardError; end

RSpec.describe 'Run aborts and recorded step outcomes' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'run-abort', auto_migrate: true) }
  let(:storage) { app.storage }

  before do
    Shikibu.clear_registry!
    [RunAbortPublishWorkflow, RunAbortLockLossCompensation, ActivityCancellationWorkflow,
     ActivityLockLossWorkflow, ActivityRunAbortWorkflow].each { |w| app.register(w) }
    $ra_compensations = 0
    Shikibu.register_compensation(:ra_undo) { |_ctx, **| $ra_compensations += 1 }
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def fail_first_publish
    calls = 0
    allow(storage).to receive(:publish_message).and_wrap_original do |original, **kwargs|
      if kwargs[:channel] == 'ra-channel' && calls.zero?
        calls += 1
        raise Sequel::DatabaseError, 'transient publish failure'
      end
      original.call(**kwargs)
    end
  end

  def plain_instance(instance_id)
    storage.save_workflow_definition(workflow_name: 'ra_plain', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: instance_id, workflow_name: 'ra_plain', source_hash: 'h',
                            owner_service: 'test', input_data: {})
  end

  def locked_context(instance_id, lock_id: 'holder#1', history_cache: {}, replaying: false)
    storage.try_acquire_lock(instance_id, lock_id)
    Shikibu::WorkflowContext.new(instance_id: instance_id, workflow_name: 'ra_plain', worker_id: 'w',
                                 storage: storage, lock_id: lock_id, history_cache: history_cache,
                                 replaying: replaying)
  end

  it 'does not record a transient storage error, leaves the instance running, and re-executes on resume' do
    $ra_side_effects = 0
    fail_first_publish

    expect do
      app.start_workflow(RunAbortPublishWorkflow, instance_id: 'ra-transient')
    end.not_to raise_error

    expect(app.get_status('ra-transient')).to eq('running')
    expect(storage.get_history('ra-transient')).to be_empty
    expect(storage.db[:channel_messages].where(channel: 'ra-channel').count).to eq(0)
    expect($ra_side_effects).to eq(0)

    app.resume_workflow('ra-transient')
    expect(app.get_status('ra-transient')).to eq('completed')
    expect(storage.db[:channel_messages].where(channel: 'ra-channel').count).to eq(1)
    expect($ra_side_effects).to eq(1)
  end

  it 'a rescued RunAbortedError still aborts a run that returns normally' do
    $ra_side_effects = 0
    fail_first_publish

    expect do
      app.start_workflow(RunAbortPublishWorkflow, instance_id: 'ra-rescued-return', mode: 'return')
    end.not_to raise_error

    row = storage.get_instance('ra-rescued-return')
    expect(row[:status]).to eq('running')
    expect(row[:output_data]).to be_nil
    expect(storage.get_history('ra-rescued-return')).to be_empty
    expect($ra_side_effects).to eq(0)

    app.resume_workflow('ra-rescued-return')
    expect(app.get_status('ra-rescued-return')).to eq('completed')
    expect(app.get_result('ra-rescued-return')[:output]).to eq({ finished: true })
  end

  it 'poisons the context so a later activity does not execute in the aborted run' do
    $ra_side_effects = 0
    fail_first_publish

    expect do
      app.start_workflow(RunAbortPublishWorkflow, instance_id: 'ra-rescued-continue', mode: 'continue')
    end.not_to raise_error

    expect(app.get_status('ra-rescued-continue')).to eq('running')
    expect($ra_side_effects).to eq(0)
    expect(storage.get_history('ra-rescued-continue')).to be_empty

    app.resume_workflow('ra-rescued-continue')
    expect(app.get_status('ra-rescued-continue')).to eq('completed')
    expect($ra_side_effects).to eq(1)
  end

  it 'keeps compensations from running after a fenced step raises lock loss' do
    calls = 0
    allow(storage).to receive(:assert_lock_held!).and_wrap_original do |original, *args|
      calls += 1
      raise Shikibu::LockLostError, args[0] if calls == 2

      original.call(*args)
    end

    expect do
      app.start_workflow(RunAbortLockLossCompensation, instance_id: 'ra-lock-loss')
    end.not_to raise_error

    expect(app.get_status('ra-lock-loss')).to eq('running')
    expect($ra_compensations).to eq(0)
    event_types = storage.get_history('ra-lock-loss').map { |event| event[:event_type] }
    expect(event_types).to eq([Shikibu::EventType::ACTIVITY_COMPLETED])
  end

  it 'records kernel-defined step errors with their codes and replays the exact classes' do
    plain_instance('ra-kernel-errors')
    ctx = locked_context('ra-kernel-errors')
    expected = [
      [Shikibu::TaskConflictError, 'task_conflict'],
      [Shikibu::TaskNotFoundError, 'task_not_found'],
      [Shikibu::ActorNameTakenError, 'actor_name_taken'],
      [Shikibu::FSConflictError, 'fs_conflict'],
      [Shikibu::SandboxedError, 'sandboxed'],
      [Shikibu::ChannelPermissionError, 'channel_forbidden'],
      [Shikibu::NotOwnerError, 'not_owner'],
      [Shikibu::CursorNotFoundError, 'cursor_not_found'],
      [Shikibu::InvalidArgumentError, 'invalid_argument']
    ]

    expected.each_with_index do |(klass, _code), index|
      expect { ctx.step("k#{index}") { raise klass, "kernel failure #{index}" } }
        .to raise_error(klass, "kernel failure #{index}")
    end

    events = storage.get_history('ra-kernel-errors').each_with_object({}) do |event, by_id|
      by_id[event[:activity_id]] = event
    end
    expected.each_with_index do |(klass, code), index|
      data = events["k#{index}:1"][:data]
      expect(events["k#{index}:1"][:event_type]).to eq(Shikibu::EventType::ACTIVITY_FAILED)
      expect(data).to include(error_type: klass.name, error_message: "kernel failure #{index}", code: code)
    end

    replay_ctx = locked_context('ra-kernel-errors', history_cache: events.transform_values do |event|
      {
        event_type: event[:event_type], error_type: event[:data][:error_type],
        error_message: event[:data][:error_message], code: event[:data][:code]
      }
    end, replaying: true)
    expected.each_with_index do |(klass, _code), index|
      expect { replay_ctx.step("k#{index}") { raise 'recomputed' } }
        .to raise_error(klass, "kernel failure #{index}")
    end
  end

  it 'does not record or replay-instantiate an arbitrary error class' do
    plain_instance('ra-arbitrary')
    ctx = locked_context('ra-arbitrary')

    first = nil
    begin
      ctx.step('explode') { raise 'driver exploded' }
    rescue Shikibu::RunAbortedError => e
      first = e
    end
    expect(first).not_to be_nil
    expect(first.cause).to be_a(RuntimeError)
    expect(first.cause.message).to eq('driver exploded')
    expect(storage.get_history('ra-arbitrary')).to be_empty

    second = nil
    begin
      ctx.step('later') { :unreachable }
    rescue Shikibu::RunAbortedError => e
      second = e
    end
    expect(second).to equal(first)
  end

  it 'does not instantiate an arbitrary class name found in history' do
    plain_instance('ra-history-bomb')
    cache = {
      'bomb:1' => {
        event_type: Shikibu::EventType::ACTIVITY_FAILED,
        error_type: 'RaBombError', error_message: 'original message'
      }
    }
    ctx = locked_context('ra-history-bomb', history_cache: cache, replaying: true)

    expect { ctx.step('bomb') { :unreachable } }.to raise_error(StandardError) do |error|
      expect(error.class).to eq(StandardError)
      expect(error.message).to eq('original message')
    end
  end

  it 'records a sealed blocking-receive refusal and replays it without re-checking the seal' do
    plain_instance('ra-sealed-receiver')
    storage.grant_capability(capability_id: 'ra-cap', kind: 'channel_sub', target: 'ra-sealed',
                             secret_hash: Digest::SHA256.hexdigest('secret'), granted_by: 'test')
    ctx = locked_context('ra-sealed-receiver')

    expect { Shikibu::Channels.receive(ctx, 'ra-sealed') }
      .to raise_error(Shikibu::ChannelPermissionError, /sealed for channel_sub/)

    event = storage.get_history('ra-sealed-receiver').find { |row| row[:activity_id] == 'receive:ra-sealed:1' }
    expect(event).not_to be_nil
    expect(event[:event_type]).to eq(Shikibu::EventType::ACTIVITY_FAILED)
    expect(event[:data]).to include(error_type: 'Shikibu::ChannelPermissionError', code: 'channel_forbidden')

    storage.db[:actor_capabilities].delete
    cache = {
      event[:activity_id] => {
        event_type: event[:event_type], error_type: event[:data][:error_type],
        error_message: event[:data][:error_message], code: event[:data][:code]
      }
    }
    replay_ctx = locked_context('ra-sealed-receiver', history_cache: cache, replaying: true)
    expect { Shikibu::Channels.receive(replay_ctx, 'ra-sealed') }
      .to raise_error(Shikibu::ChannelPermissionError, event[:data][:error_message])
  end

  it 'never records WorkflowCancelledError raised during an activity as ACTIVITY_FAILED' do
    expect { app.start_workflow(ActivityCancellationWorkflow, instance_id: 'ra-cancelled') }
      .to raise_error(Shikibu::WorkflowCancelledError)

    expect(app.get_status('ra-cancelled')).to eq('cancelled')
    expect(storage.get_history('ra-cancelled').map { |event| event[:event_type] })
      .not_to include(Shikibu::EventType::ACTIVITY_FAILED)
  end

  it 'never records lock loss raised during an activity as ACTIVITY_FAILED' do
    expect do
      app.start_workflow(ActivityLockLossWorkflow, instance_id: 'ra-activity-lock-loss')
    end.to output(/Lock lost/).to_stderr

    expect(app.get_status('ra-activity-lock-loss')).to eq('running')
    expect(storage.get_history('ra-activity-lock-loss').map { |event| event[:event_type] })
      .not_to include(Shikibu::EventType::ACTIVITY_FAILED)
  end

  it 'never records RunAbortedError raised during an activity as ACTIVITY_FAILED' do
    expect do
      app.start_workflow(ActivityRunAbortWorkflow, instance_id: 'ra-activity-abort')
    end.not_to raise_error

    expect(app.get_status('ra-activity-abort')).to eq('running')
    expect(storage.get_history('ra-activity-abort').map { |event| event[:event_type] })
      .not_to include(Shikibu::EventType::ACTIVITY_FAILED)
  end
end
