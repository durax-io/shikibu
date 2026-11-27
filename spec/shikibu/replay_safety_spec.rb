# frozen_string_literal: true

require 'spec_helper'

class RgPublishThenSleep < Shikibu::Workflow
  workflow_name 'rg_publish_then_sleep'

  def execute
    publish 'rg-orders', { order: 1 }
    send_to 'rg-somebody', 'rg-direct', { order: 1 }
    sleep 1
    {}
  end
end

class RgRegistryThenSleep < Shikibu::Workflow
  workflow_name 'rg_registry_then_sleep'

  def execute(target:)
    Shikibu::Actors.register_name(ctx, 'rg-registered')
    Shikibu::Actors.monitor(ctx, target, 'rg-down')
    token, cap_id = Shikibu::Actors.issue_capability(ctx, 'channel_pub', 'rg-cap-target')
    sleep 1
    { token: token, cap_id: cap_id, me: Shikibu::Actors.whereis(ctx, 'rg-registered') }
  end
end

class RgClaimThenSleep < Shikibu::Workflow
  workflow_name 'rg_claim_then_sleep'

  def execute
    task = Shikibu::Tasks.claim_task(ctx, 'rg-build')
    sleep 1
    Shikibu::Tasks.complete_task(ctx, task[:id], { ok: true })
    { task_id: task[:id] }
  end
end

class RgTryReceiveThenSleep < Shikibu::Workflow
  workflow_name 'rg_try_receive_then_sleep'

  def execute
    subscribe 'rg-poll', mode: :broadcast
    msg = try_receive('rg-poll')
    sleep 1
    { got: msg&.data }
  end
end

class RgWaitTaskTimeout < Shikibu::Workflow
  workflow_name 'rg_wait_task_timeout'

  def execute
    task_id = Shikibu::Tasks.post_task(ctx, 'rg-jobs', { n: 1 })
    Shikibu::Tasks.wait_task(ctx, task_id, timeout: 30)
    { timed_out: false }
  rescue Shikibu::MessageTimeoutError
    { timed_out: true }
  end
end

class RgWaitTaskDone < Shikibu::Workflow
  workflow_name 'rg_wait_task_done'

  def execute(task_id:)
    { state: Shikibu::Tasks.wait_task(ctx, task_id, timeout: 30)[:state] }
  end
end

RSpec.describe 'Replay safety of kernel calls' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'replay-test', auto_migrate: true) }
  let(:storage) { app.storage }

  before do
    Shikibu.clear_registry!
    [RgPublishThenSleep, RgRegistryThenSleep, RgClaimThenSleep, RgTryReceiveThenSleep,
     RgWaitTaskTimeout, RgWaitTaskDone].each { |w| app.register(w) }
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

  def plain_instance(instance_id)
    storage.save_workflow_definition(workflow_name: 'rg_plain', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: instance_id, workflow_name: 'rg_plain', source_hash: 'h',
                            owner_service: 't', input_data: {})
  end

  it 'does not republish on replay' do
    iid = app.start_workflow(RgPublishThenSleep)
    expire_timer(iid)
    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('completed')
    expect(storage.db[:channel_messages].where(channel: 'rg-orders').count).to eq(1)
    expect(storage.db[:channel_messages].where(channel: 'rg-direct:rg-somebody').count).to eq(1)
  end

  it 'registry, monitor and capability calls replay their recorded outcome' do
    plain_instance('rg-target')
    iid = app.start_workflow(RgRegistryThenSleep, target: 'rg-target')
    storage.update_instance_status('rg-target', 'completed')
    expect(storage.emit_actor_down_for_terminated).to eq(1)

    expire_timer(iid)
    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('completed')
    out = app.get_result(iid)[:output]
    expect(out[:me]).to eq(iid)
    expect(storage.emit_actor_down_for_terminated).to eq(0)
    expect(storage.db[:actor_capabilities].where(target: 'rg-cap-target').count).to eq(1)
    expect(storage.db[:actor_capabilities].where(id: out[:cap_id]).count).to eq(1)
    expect(Shikibu::Actors.check_capability(Struct.new(:storage).new(storage), 'channel_pub',
                                            'rg-cap-target', out[:token])).to be true
  end

  it 'claim_task replays the claimed task' do
    plain_instance('rg-poster')
    poster = Shikibu::WorkflowContext.new(instance_id: 'rg-poster', workflow_name: 'rg_plain',
                                          worker_id: 'w', storage: storage)
    first = Shikibu::Tasks.post_task(poster, 'rg-build', { n: 1 })
    iid = app.start_workflow(RgClaimThenSleep)
    Shikibu::Tasks.post_task(poster, 'rg-build', { n: 2 })

    expire_timer(iid)
    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('completed')
    expect(app.get_result(iid)[:output][:task_id]).to eq(first)
    expect(storage.get_task(first)[:state]).to eq('done')
  end

  it 'try_receive replays its recorded outcome' do
    iid = app.start_workflow(RgTryReceiveThenSleep)
    storage.publish_message(channel: 'rg-poll', data: { late: true })
    expire_timer(iid)
    app.resume_workflow(iid)
    expect(app.get_result(iid)[:output]).to eq({ got: nil })
  end

  it 'try_receive and read_channel_since honour channel_sub sealing' do
    plain_instance('rg-reader')
    ctx = Shikibu::WorkflowContext.new(instance_id: 'rg-reader', workflow_name: 'rg_plain',
                                       worker_id: 'w', storage: storage)
    storage.grant_capability(capability_id: 'cap-rg-sub', kind: 'channel_sub', target: 'rg-secret',
                             secret_hash: Digest::SHA256.hexdigest('s3cret'), granted_by: 'test')
    Shikibu::Channels.subscribe(ctx, 'rg-secret', mode: :broadcast)
    storage.publish_message(channel: 'rg-secret', data: { secret: 42 })

    expect { Shikibu::Channels.try_receive(ctx, 'rg-secret') }.to raise_error(Shikibu::ChannelPermissionError)
    expect { Shikibu::Tasks.read_channel_since(ctx, 'rg-secret') }.to raise_error(Shikibu::ChannelPermissionError)
    token = 'cap:channel_sub:rg-secret:s3cret'
    expect(Shikibu::Channels.try_receive(ctx, 'rg-secret', capability_token: token).data).to eq({ secret: 42 })
    expect(Shikibu::Tasks.read_channel_since(ctx, 'rg-secret', capability_token: token).size).to eq(1)
  end

  it 'wait_task does not miss a completion that lands while it subscribes' do
    plain_instance('rg-poster')
    poster = Shikibu::WorkflowContext.new(instance_id: 'rg-poster', workflow_name: 'rg_plain',
                                          worker_id: 'w', storage: storage)
    task_id = Shikibu::Tasks.post_task(poster, 'rg-build2', { n: 1 })
    Shikibu::Tasks.claim_task(poster, 'rg-build2')
    allow(Shikibu::Channels).to receive(:subscribe).and_wrap_original do |m, *args, **kw|
      Shikibu::Tasks.complete_task(poster, task_id, { ok: true }) if storage.get_task(task_id)[:state] == 'claimed'
      m.call(*args, **kw)
    end
    iid = app.start_workflow(RgWaitTaskDone, task_id: task_id)
    expect(app.get_result(iid)[:output]).to eq({ state: 'done' })
  end

  it 'wait_task timeout ends the wait once the recorded receive times out' do
    iid = app.start_workflow(RgWaitTaskTimeout)
    expect(app.get_status(iid)).to eq('waiting_for_message')

    sub = storage.db[:channel_subscriptions].where(instance_id: iid).exclude(activity_id: nil).first
    worker = Shikibu::Worker.new(app)
    worker.send(:handle_subscription_timeout, sub)
    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('completed')
    expect(app.get_result(iid)[:output]).to eq({ timed_out: true })
  end
end
