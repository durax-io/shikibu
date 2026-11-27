# frozen_string_literal: true

require 'spec_helper'

class RgFsAfterSleep < Shikibu::Workflow
  workflow_name 'rg_fs_after_sleep'

  def execute
    sleep 1
    activity(:save) do
      Shikibu::FS.write(ctx, "/actor/#{ctx.instance_id}/state", 'v1', 0)
      'saved'
    end
    { ok: true }
  end
end

class RgRecurOnce < Shikibu::Workflow
  workflow_name 'rg_recur_once'

  def execute(count: 0)
    activity(:step) { count }
    recur(count: count + 1) if count < 1
    { count: count }
  end
end

class RgInbox < Shikibu::Workflow
  workflow_name 'rg_inbox'

  def execute
    subscribe 'rg-inbox', mode: :broadcast
    msg = receive('rg-inbox')
    { got: msg.data }
  end
end

class RgPoster < Shikibu::Workflow
  workflow_name 'rg_poster'

  def execute
    publish 'rg-inbox', { hello: 1 }
    {}
  end
end

class RgMinterChild < Shikibu::Workflow
  workflow_name 'rg_minter_child'

  def execute
    Shikibu::Actors.issue_capability(ctx, 'channel_pub', 'rg-victim')
    { minted: true }
  rescue Shikibu::SandboxedError
    { minted: false }
  end
end

class RgSandboxedFailing < Shikibu::Workflow
  workflow_name 'rg_sandboxed_failing'

  def execute
    activity(:step) { 1 }
    on_failure :rg_spawn_in_comp
    raise 'fail to trigger compensation'
  end
end

$rg_side_effects = 0

class RgStaleActivity < Shikibu::Workflow
  workflow_name 'rg_stale_activity'

  def execute
    activity(:charge, retry_policy: Shikibu::RetryPolicy.new(base_delay: 0.01)) do
      $rg_side_effects += 1
      # Another worker takes the lease over (separate connection) mid-activity
      iid = ctx.instance_id
      Thread.new { ctx.storage.db[:workflow_instances].where(instance_id: iid).update(locked_by: 'other#e2') }.join
      'charged'
    end
    { ok: true }
  end
end

RSpec.describe 'Workflow lifecycle regressions' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'lifecycle-test', auto_migrate: true) }
  let(:storage) { app.storage }

  before do
    Shikibu.clear_registry!
    [RgFsAfterSleep, RgRecurOnce, RgInbox, RgPoster, RgMinterChild, RgSandboxedFailing,
     RgStaleActivity].each { |w| app.register(w) }
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def expire_timer(iid)
    storage.append_history(instance_id: iid, activity_id: 'timer:1',
                           event_type: Shikibu::EventType::TIMER_EXPIRED, event_data: {})
    storage.remove_timer(instance_id: iid, timer_id: 'timer:1')
    storage.update_instance_status(iid, Shikibu::Status::RUNNING)
  end

  it 'allows FS calls in a fresh activity of a resumed run' do
    iid = app.start_workflow(RgFsAfterSleep)
    expire_timer(iid)
    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('completed')
    expect(storage.fs_get("/actor/#{iid}/state")[:data]).to eq('v1')
  end

  it 'recovers a workflow that crashed while compensating' do
    calls = 0
    Shikibu.register_compensation(:rg_refund) { |_ctx, **| calls += 1 }
    storage.save_workflow_definition(workflow_name: 'rg_comp', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: 'rg-comp-1', workflow_name: 'rg_comp', source_hash: 'h',
                            owner_service: 't', input_data: {})
    storage.push_compensation(instance_id: 'rg-comp-1', activity_id: 'charge:1', activity_name: 'rg_refund', args: {})
    storage.update_instance_status('rg-comp-1', Shikibu::Status::COMPENSATING)

    app.resume_workflow('rg-comp-1')

    expect(calls).to eq(1)
    expect(app.get_status('rg-comp-1')).to eq('failed')
    types = storage.get_history('rg-comp-1').map { |e| e[:event_type] }
    expect(types).to include(Shikibu::EventType::COMPENSATION_EXECUTED)
  end

  it 'recurs the same instance with archived history and the new input' do
    iid = app.start_workflow(RgRecurOnce, instance_id: 'rg-recur-ok')
    expect(app.get_status(iid)).to eq('recurred')
    rows = storage.list_instances(workflow_name: 'rg_recur_once')
    expect(rows.map { |row| row[:instance_id] }).to eq([iid])
    expect(storage.get_instance(iid)[:input_data]).to eq({ count: 1 })
    expect(storage.get_history(iid)).to be_empty
    archived = storage.db[:workflow_history_archive].where(instance_id: iid).all
    expect(archived.map { |r| r[:activity_id] }).to eq(['step:1'])
    expect(archived.first[:archived_at]).not_to be_nil

    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('completed')
    expect(app.get_result(iid)[:output]).to eq({ count: 1 })
  end

  it 'recur is atomic: a failed cleanup strands nothing' do
    allow(storage).to receive(:clear_compensations) do
      raise Sequel::DatabaseError, 'simulated crash'
    end
    begin
      app.start_workflow(RgRecurOnce, instance_id: 'rg-recur-1', count: 0)
    rescue StandardError
      nil
    end

    row = storage.get_instance('rg-recur-1')
    expect(row[:status]).to eq('running')
    expect(row[:input_data]).to eq({ count: 0 })
    expect(row[:locked_by]).to be_nil
    expect(storage.get_history('rg-recur-1').map { |e| e[:activity_id] }).to eq(['step:1'])
    expect(storage.db[:workflow_history_archive].where(instance_id: 'rg-recur-1').count).to eq(0)
  end

  it 'archive_history is fenced by the lock epoch' do
    iid = app.start_workflow(RgFsAfterSleep)
    storage.append_history(instance_id: iid, activity_id: 'step:1',
                           event_type: Shikibu::EventType::ACTIVITY_COMPLETED, event_data: { result: 1 })
    storage.try_acquire_lock(iid, 'holder#1')
    expect { storage.archive_history(iid, lock_id: 'stale#0') }.to raise_error(Shikibu::LockLostError)
    expect(storage.get_history(iid).map { |e| e[:activity_id] }).to eq(['step:1'])
    expect(storage.db[:workflow_history_archive].where(instance_id: iid).count).to eq(0)
  end

  it 'a cancelled waiter is not revived by a publish and cancel clears its waits' do
    iid = app.start_workflow(RgInbox)
    expect(app.get_status(iid)).to eq('waiting_for_message')
    app.cancel_workflow(iid)
    expect(storage.db[:channel_subscriptions].where(instance_id: iid).count).to eq(0)

    app.start_workflow(RgPoster)
    expect(app.get_status(iid)).to eq('cancelled')
  end

  it 'cancel removes timers and status never flips from terminal to running' do
    iid = app.start_workflow(RgFsAfterSleep)
    expect(storage.db[:workflow_timer_subscriptions].where(instance_id: iid).count).to eq(1)
    app.cancel_workflow(iid)
    expect(storage.db[:workflow_timer_subscriptions].where(instance_id: iid).count).to eq(0)

    storage.update_instance_status(iid, Shikibu::Status::RUNNING)
    storage.update_instance_status(iid, Shikibu::Status::WAITING_FOR_TIMER)
    expect(app.get_status(iid)).to eq('cancelled')
  end

  it 'the worker drops the timer of a finished instance instead of reviving it' do
    iid = app.start_workflow(RgFsAfterSleep)
    storage.db[:workflow_instances].where(instance_id: iid).update(status: 'completed')
    timer = storage.db[:workflow_timer_subscriptions].where(instance_id: iid).first
    Shikibu::Worker.new(app).send(:handle_timer_expired, timer)
    expect(app.get_status(iid)).to eq('completed')
    expect(storage.db[:workflow_timer_subscriptions].where(instance_id: iid).count).to eq(0)
    expect(storage.get_history(iid)).to be_empty
  end

  it 'requeue does not revive an instance cancelled mid-sweep' do
    iid = app.start_workflow(RgInbox)
    storage.publish_message(channel: 'rg-inbox', data: { late: true })
    allow(storage).to receive(:pending_channel_message?).and_wrap_original do |m, **kw|
      result = m.call(**kw)
      app.cancel_workflow(iid)
      result
    end
    storage.requeue_channel_waits_with_pending
    expect(app.get_status(iid)).to eq('cancelled')
  end

  it 'a child spawned from a sandboxed compensation inherits the sandbox' do
    spawned = nil
    app_ref = app
    Shikibu.register_compensation(:rg_spawn_in_comp) do |_ctx, **|
      spawned = RgMinterChild.start(app_ref)
    end
    begin
      RgSandboxedFailing.start(app, sandboxed: true)
    rescue StandardError
      nil
    end
    child = storage.get_instance(spawned)
    expect(child[:sandboxed]).to be true
    expect(child[:output_data]).to eq({ minted: false })
  end

  it 'does not retry an activity whose lease was lost' do
    $rg_side_effects = 0
    begin
      app.start_workflow(RgStaleActivity)
    rescue StandardError
      nil
    end
    expect($rg_side_effects).to eq(1)
  end

  it 'standalone Activity#call is fenced and transactional' do
    act = Shikibu::Activity.new(:rg_standalone) { |_ctx| storage.db[:actor_names].count }
    storage.save_workflow_definition(workflow_name: 'rg_wf', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: 'rg-act-1', workflow_name: 'rg_wf', source_hash: 'h',
                            owner_service: 't', input_data: {})
    storage.try_acquire_lock('rg-act-1', 'holder#1')
    stale_ctx = Shikibu::WorkflowContext.new(instance_id: 'rg-act-1', workflow_name: 'rg_wf',
                                             worker_id: 'w', storage: storage, lock_id: 'stale#0')
    expect { act.call(stale_ctx) }.to raise_error(Shikibu::LockLostError)
    expect(storage.get_history('rg-act-1')).to be_empty

    ctx = Shikibu::WorkflowContext.new(instance_id: 'rg-act-1', workflow_name: 'rg_wf',
                                       worker_id: 'w', storage: storage, lock_id: 'holder#1')
    expect(act.call(ctx)).to eq(0)
    expect(storage.get_history('rg-act-1').map { |e| e[:activity_id] }).to eq(['rg_standalone:1'])
  end

  it 'standalone Activity#call ends the run on a storage error while recording, recording nothing' do
    act = Shikibu::Activity.new(:rg_record_fails) { |_ctx| :done }
    storage.save_workflow_definition(workflow_name: 'rg_wf', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: 'rg-act-2', workflow_name: 'rg_wf', source_hash: 'h',
                            owner_service: 't', input_data: {})
    storage.try_acquire_lock('rg-act-2', 'holder#1')
    ctx = Shikibu::WorkflowContext.new(instance_id: 'rg-act-2', workflow_name: 'rg_wf',
                                       worker_id: 'w', storage: storage, lock_id: 'holder#1')
    allow(storage).to receive(:append_history).and_wrap_original do |original, **kwargs|
      raise Sequel::DatabaseError, 'connection lost' if kwargs[:event_type] == Shikibu::EventType::ACTIVITY_COMPLETED

      original.call(**kwargs)
    end

    expect { act.call(ctx) }.to raise_error(Shikibu::RunAbortedError)
    expect(storage.get_history('rg-act-2')).to be_empty
  end

  it 'a duplicate history append inside a transaction leaves the transaction usable' do
    storage.save_workflow_definition(workflow_name: 'rg_wf', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: 'rg-dup-1', workflow_name: 'rg_wf', source_hash: 'h',
                            owner_service: 't', input_data: {})
    storage.transaction do
      2.times do
        storage.append_history(instance_id: 'rg-dup-1', activity_id: 'a:1',
                               event_type: Shikibu::EventType::ACTIVITY_COMPLETED, event_data: { result: 1 })
      end
      storage.append_history(instance_id: 'rg-dup-1', activity_id: 'a:2',
                             event_type: Shikibu::EventType::ACTIVITY_COMPLETED, event_data: { result: 2 })
    end
    expect(storage.get_history('rg-dup-1').map { |e| e[:activity_id] }).to eq(%w[a:1 a:2])
  end

  it 'refuses to spawn a supervised child whose workflow is not registered' do
    require 'shikibu/supervisor'
    child = { 'instance_id' => 'sup:x:g1', 'spec' => { 'workflow' => 'rg_missing', 'input' => {} } }
    expect { Shikibu::Supervisor.spawn_child(storage, child) }
      .to raise_error(Shikibu::WorkflowNotRegisteredError)
  end
end
