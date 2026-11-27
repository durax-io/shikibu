# frozen_string_literal: true

require 'spec_helper'
require 'shikibu/supervisor'

class RecurIdentityLoop < Shikibu::Workflow
  workflow_name 'recur_identity_loop'

  def execute(count: 0)
    activity(:step) { count }
    recur(count: count + 1) if count < 1
    { count: count }
  end
end

class RecurStateCleanup < Shikibu::Workflow
  workflow_name 'recur_state_cleanup'

  def execute
    subscribe 'ri-cleanup', mode: :broadcast
    activity(:seed_state) do
      ctx.storage.db[:workflow_timer_subscriptions].insert(
        instance_id: ctx.instance_id, timer_id: 'ri-timer', expires_at: Time.now.utc + 60,
        created_at: Time.now.utc
      )
      ctx.storage.db[:workflow_group_memberships].insert(
        instance_id: ctx.instance_id, group_name: 'ri-group', joined_at: Time.now.utc
      )
      true
    end
    on_failure :ri_cleanup_compensation
    recur
  end
end

class RecurActorState < Shikibu::Workflow
  workflow_name 'recur_actor_state'

  def execute(target:, count: 0)
    if count.zero?
      Shikibu::Actors.register_name(ctx, 'ri-actor-name')
      Shikibu::Actors.monitor(ctx, target, 'ri-down')
      Shikibu::Actors.issue_capability(ctx, 'channel_pub', 'ri-cap-channel')
      recur(target: target, count: 1)
    end
    { me: Shikibu::Actors.whereis(ctx, 'ri-actor-name') }
  end
end

class RecurBroadcastStream < Shikibu::Workflow
  workflow_name 'recur_broadcast_stream'

  def execute(count: 0)
    subscribe 'ri-stream', mode: :broadcast
    if count.zero?
      publish 'ri-stream', { n: 1 }
      raise 'first message missing' unless try_receive('ri-stream')

      recur(count: 1)
    end
    { got: try_receive('ri-stream')&.data }
  end
end

class RecurAfterLeaseLoss < Shikibu::Workflow
  workflow_name 'recur_after_lease_loss'

  def execute(count: 0)
    activity(:step) { count }
    ctx.storage.db[:workflow_instances]
       .where(instance_id: ctx.instance_id)
       .update(locked_by: 'thief#1')
    recur(count: count + 1)
  end
end

class RecurringSupervisedChild < Shikibu::Workflow
  workflow_name 'ri_recurring_child'

  def execute(count: 0)
    recur(count: count + 1) if count.zero?
    { done: true }
  end
end

RSpec.describe 'Recur keeps the instance identity' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'recur-identity', auto_migrate: true) }
  let(:storage) { app.storage }

  before do
    Shikibu.clear_registry!
    [RecurIdentityLoop, RecurStateCleanup, RecurActorState, RecurBroadcastStream,
     RecurAfterLeaseLoss, RecurringSupervisedChild].each { |w| app.register(w) }
    Shikibu.register_compensation(:ri_cleanup_compensation) { |_ctx, **| true }
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def plain_instance(instance_id)
    storage.save_workflow_definition(workflow_name: 'ri_plain', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: instance_id, workflow_name: 'ri_plain', source_hash: 'h',
                            owner_service: 'test', input_data: {})
  end

  def expire_timer(instance_id)
    storage.append_history(instance_id: instance_id, activity_id: 'timer:1',
                           event_type: Shikibu::EventType::TIMER_EXPIRED, event_data: {})
    storage.remove_timer(instance_id: instance_id, timer_id: 'timer:1')
    storage.update_instance_status(instance_id, Shikibu::Status::RUNNING)
  end

  it 'keeps the id, archives history, replaces the input, and completes on resume' do
    iid = app.start_workflow(RecurIdentityLoop, instance_id: 'ri-loop')

    expect(app.get_status(iid)).to eq('recurred')
    rows = storage.list_instances(workflow_name: 'recur_identity_loop')
    expect(rows.map { |row| row[:instance_id] }).to eq([iid])
    expect(storage.get_instance(iid)[:input_data]).to eq({ count: 1 })
    expect(storage.get_history(iid)).to be_empty
    expect(storage.db[:workflow_history_archive].where(instance_id: iid).map { |row| row[:activity_id] })
      .to eq(['step:1'])

    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('completed')
    expect(app.get_result(iid)[:output]).to eq({ count: 1 })
  end

  it 'clears subscriptions, waits, timers, groups and compensations but keeps delivery cursors' do
    iid = app.start_workflow(RecurStateCleanup, instance_id: 'ri-cleanup-instance')

    expect(app.get_status(iid)).to eq('recurred')
    expect(storage.db[:channel_subscriptions].where(instance_id: iid).count).to eq(0)
    expect(storage.db[:workflow_timer_subscriptions].where(instance_id: iid).count).to eq(0)
    expect(storage.db[:workflow_group_memberships].where(instance_id: iid).count).to eq(0)
    expect(storage.db[:workflow_compensations].where(instance_id: iid).count).to eq(0)
    expect(storage.db[:channel_delivery_cursors].where(instance_id: iid, channel: 'ri-cleanup').count).to eq(1)
  end

  it 'keeps actor names, monitors and issued capabilities bound to the same instance' do
    plain_instance('ri-target')
    iid = app.start_workflow(RecurActorState, instance_id: 'ri-actor', target: 'ri-target')

    expect(storage.whereis_actor('ri-actor-name')).to eq(iid)
    expect(storage.db[:actor_monitors].where(watcher_instance_id: iid, target_instance_id: 'ri-target').count).to eq(1)
    expect(storage.db[:actor_capabilities].where(granted_by: iid, target: 'ri-cap-channel').count).to eq(1)

    app.resume_workflow(iid)
    expect(app.get_result(iid)[:output]).to eq({ me: iid })
  end

  it 'emits no DOWN for a recur, and a cancelled recurred instance emits DOWN normally' do
    plain_instance('ri-watcher')
    iid = app.start_workflow(RecurIdentityLoop, instance_id: 'ri-monitored')
    storage.monitor_actor('ri-watcher', iid, 'ri-down:ri-watcher')

    expect(storage.emit_actor_down_for_terminated).to eq(0)
    expect(storage.db[:actor_monitors].where(target_instance_id: iid).count).to eq(1)

    expect(storage.cancel_instance(iid)).to be(true)
    expect(storage.emit_actor_down_for_terminated).to eq(1)
    down = storage.db[:channel_messages].where(channel: 'ri-down:ri-watcher').first
    expect(JSON.parse(down[:data])).to include('type' => 'DOWN', 'actor' => iid, 'status' => 'cancelled')
  end

  it 'keeps a broadcast cursor across the iteration so messages published meanwhile are not skipped' do
    iid = app.start_workflow(RecurBroadcastStream, instance_id: 'ri-streamer')
    expect(app.get_status(iid)).to eq('recurred')

    storage.publish_message(channel: 'ri-stream', data: { n: 2 })
    app.resume_workflow(iid)

    expect(app.get_status(iid)).to eq('completed')
    expect(app.get_result(iid)[:output]).to eq({ got: { n: 2 } })
  end

  it 'a recurred instance with a free lock is claimed and resumed' do
    iid = app.start_workflow(RecurIdentityLoop, instance_id: 'ri-claimable')
    lock_id = "worker-x##{SecureRandom.hex(8)}"

    claimed = storage.claim_resumable_workflows(worker_id: lock_id, limit: 10)
    expect(claimed.map { |row| row[:instance_id] }).to include(iid)

    app.resume_workflow(iid, lock_id: lock_id)
    expect(app.get_status(iid)).to eq('completed')
  end

  it 'a recurred instance with an expired lock is found by the stale-lock sweep' do
    iid = app.start_workflow(RecurIdentityLoop, instance_id: 'ri-expired')
    storage.db[:workflow_instances].where(instance_id: iid).update(
      locked_by: 'dead#1', lock_expires_at: Time.now.utc - 400
    )

    stale = storage.find_stale_locked_workflows(stale_threshold_seconds: 300)
    expect(stale.map { |row| row[:instance_id] }).to include(iid)
  end

  it 'a lost-lease recur changes nothing' do
    expect do
      app.start_workflow(RecurAfterLeaseLoss, instance_id: 'ri-lost-lease', count: 0)
    end.to output(/Lock lost/).to_stderr

    row = storage.get_instance('ri-lost-lease')
    expect(row[:status]).to eq('running')
    expect(row[:input_data]).to eq({ count: 0 })
    expect(row[:locked_by]).to eq('thief#1')
    expect(storage.get_history('ri-lost-lease').map { |event| event[:activity_id] }).to eq(['step:1'])
    expect(storage.db[:workflow_history_archive].where(instance_id: 'ri-lost-lease').count).to eq(0)
  end

  it 'a supervisor that recurs keeps its id and its children' do
    sup = Shikibu::Supervisor.define(
      'ri-sup',
      strategy: Shikibu::Supervisor::ONE_FOR_ONE,
      max_restarts: 5,
      within_seconds: 60,
      poll_seconds: 30,
      children: [
        Shikibu::Supervisor::ChildSpec.new(
          name: 'a', workflow: 'ri_recurring_child', input: {}, restart: Shikibu::Supervisor::TRANSIENT
        )
      ]
    )
    app.register(sup)

    sup_id = app.start_workflow(sup, instance_id: 'ri-sup-instance')
    child_id = "#{sup_id}:a:g1"
    expect(storage.get_instance(child_id)).not_to be_nil

    expire_timer(sup_id)
    app.resume_workflow(sup_id)

    expect(app.get_status(sup_id)).to eq('recurred')
    supervisor_rows = storage.list_instances(workflow_name: 'ri-sup')
    expect(supervisor_rows.map { |row| row[:instance_id] }).to eq([sup_id])
    expect(storage.get_instance(child_id)).not_to be_nil

    app.resume_workflow(sup_id)
    expect(app.get_status(sup_id)).to eq('waiting_for_timer')
    expect(storage.get_instance(child_id)).not_to be_nil
    expect(storage.get_instance("#{sup_id}:a:g2")).to be_nil
  end

  it 'a supervised child that recurs is the same child and is not restarted' do
    plain_instance('ri-sup-parent')
    sup = Shikibu::Supervisor
    children = sup.initial_state([
                                   sup::ChildSpec.new(name: 'a', workflow: 'ri_recurring_child',
                                                      restart: sup::TRANSIENT)
                                 ])['children']
    children = sup.sync_pass(storage, 'ri-sup-parent', children, sup::ONE_FOR_ONE)['children']
    child_id = 'ri-sup-parent:a:g1'

    app.resume_workflow(child_id)
    expect(app.get_status(child_id)).to eq('recurred')

    out = sup.sync_pass(storage, 'ri-sup-parent', children, sup::ONE_FOR_ONE)
    child = out['children'].find { |row| row['spec']['name'] == 'a' }
    expect(child['instance_id']).to eq(child_id)
    expect(child['generation']).to eq(1)
    expect(storage.get_instance('ri-sup-parent:a:g2')).to be_nil
    expect(storage.db[:workflow_instances].where(continued_from: child_id).count).to eq(0)
  end
end
