# frozen_string_literal: true

require 'spec_helper'

class RgEventWaiter < Shikibu::Workflow
  workflow_name 'rg_event_waiter'

  def execute(order_id:)
    evt = wait_event('rg.payment.completed')
    { order_id: order_id, got: evt.data }
  end
end

class RgTwoBroadcastReceives < Shikibu::Workflow
  workflow_name 'rg_two_broadcast_receives'

  def execute
    subscribe 'rg-bc', mode: :broadcast
    a = receive('rg-bc')
    b = receive('rg-bc')
    { a: a.data, b: b.data }
  end
end

class RgTwoCompetingReceives < Shikibu::Workflow
  workflow_name 'rg_two_competing_receives'

  def execute
    subscribe 'rg-q', mode: :competing
    a = receive('rg-q')
    b = receive('rg-q')
    { a: a.data, b: b.data }
  end
end

class RgBroadcastPoster < Shikibu::Workflow
  workflow_name 'rg_broadcast_poster'

  def execute(value:)
    publish 'rg-bc', { v: value }
    {}
  end
end

class RgPublishThenFail < Shikibu::Workflow
  workflow_name 'rg_publish_then_fail'

  def execute
    activity(:publish_and_fail, retry_policy: Shikibu::RetryPolicy.none) do
      ctx.publish('rg-bc', { v: 'rolled-back' })
      raise 'boom'
    end
  end
end

class RgCompetingWorker < Shikibu::Workflow
  workflow_name 'rg_competing_worker'

  def execute
    subscribe 'rg-work', mode: :competing
    msg = receive('rg-work') # documented form: the subscription decides the mode
    { got: msg.data }
  end
end

class RgReceiveThenSleep < Shikibu::Workflow
  workflow_name 'rg_receive_then_sleep'

  def execute
    first = wait_event('rg-bc') # implicit subscription: no re-subscribe on replay
    sleep 60
    second = wait_event('rg-bc')
    { first: first.data, second: second.data }
  end
end

RSpec.describe 'Channel delivery regressions' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'delivery-test', auto_migrate: true) }
  let(:storage) { app.storage }

  before do
    Shikibu.clear_registry!
    [RgEventWaiter, RgTwoBroadcastReceives, RgTwoCompetingReceives, RgBroadcastPoster,
     RgPublishThenFail, RgCompetingWorker, RgReceiveThenSleep].each { |w| app.register(w) }
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def plain_ctx(instance_id)
    storage.save_workflow_definition(workflow_name: 'rg_plain', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: instance_id, workflow_name: 'rg_plain', source_hash: 'h',
                            owner_service: 't', input_data: {})
    Shikibu::WorkflowContext.new(instance_id: instance_id, workflow_name: 'rg_plain', worker_id: 'w',
                                 storage: storage)
  end

  def expire_timer(iid)
    storage.append_history(instance_id: iid, activity_id: 'timer:1',
                           event_type: Shikibu::EventType::TIMER_EXPIRED, event_data: {})
    storage.remove_timer(instance_id: iid, timer_id: 'timer:1')
    storage.update_instance_status(iid, Shikibu::Status::RUNNING)
  end

  it 'a broadcast subscriber does not see messages published before it subscribed' do
    app.send_event('rg.payment.completed', { order_id: 'OLD-1' })
    iid = app.start_workflow(RgEventWaiter, order_id: 'NEW-2')
    expect(app.get_status(iid)).to eq('waiting_for_message')

    app.send_event('rg.payment.completed', { order_id: 'NEW-2' }, target_instance_id: iid)
    app.resume_workflow(iid)
    expect(app.get_result(iid)[:output]).to eq({ order_id: 'NEW-2', got: { order_id: 'NEW-2' } })
  end

  it 'publish-time delivery advances the broadcast cursor' do
    iid = app.start_workflow(RgTwoBroadcastReceives)
    app.start_workflow(RgBroadcastPoster, value: 1)
    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('waiting_for_message')

    app.start_workflow(RgBroadcastPoster, value: 2)
    app.resume_workflow(iid)
    expect(app.get_result(iid)[:output]).to eq({ a: { v: 1 }, b: { v: 2 } })
  end

  it 'worker delivery consumes competing messages under the instance lock' do
    iid = app.start_workflow(RgTwoCompetingReceives)
    storage.publish_message(channel: 'rg-q', data: { job: 1 })
    storage.publish_message(channel: 'rg-q', data: { job: 2 })

    holders = []
    allow(storage).to receive(:append_history).and_wrap_original do |m, **kw|
      holders << storage.get_instance(kw[:instance_id])[:locked_by] if kw[:instance_id] == iid
      m.call(**kw)
    end
    worker = Shikibu::Worker.new(app)
    worker.instance_variable_set(:@running, true)
    expect(worker.send(:process_pending_messages)).to eq(1)
    expect(holders).not_to include(nil)

    app.resume_workflow(iid)
    expect(app.get_result(iid)[:output]).to eq({ a: { job: 1 }, b: { job: 2 } })
    expect(storage.db[:channel_messages].where(channel: 'rg-q').count).to eq(0)
    expect(storage.db[:channel_message_claims].count).to eq(0)
  end

  it 'try_receive consumes competing messages' do
    ctx = plain_ctx('rg-consumer-1')
    Shikibu::Channels.subscribe(ctx, 'rg-jobs', mode: :competing)
    storage.publish_message(channel: 'rg-jobs', data: { job: 1 })
    storage.publish_message(channel: 'rg-jobs', data: { job: 2 })
    first = Shikibu::Channels.try_receive(ctx, 'rg-jobs', mode: :competing)
    second = Shikibu::Channels.try_receive(ctx, 'rg-jobs', mode: :competing)
    expect([first&.data, second&.data]).to eq([{ job: 1 }, { job: 2 }])
    expect(storage.db[:channel_messages].where(channel: 'rg-jobs').count).to eq(0)
  end

  it 'receive without a mode honours a competing subscription' do
    storage.publish_message(channel: 'rg-work', data: { job: 1 })
    a = app.start_workflow(RgCompetingWorker)
    b = app.start_workflow(RgCompetingWorker)
    expect(app.get_result(a)[:output]).to eq({ got: { job: 1 } })
    expect(app.get_status(b)).to eq('waiting_for_message')
    expect(storage.get_subscription(instance_id: b, channel: 'rg-work')[:mode]).to eq('competing')
  end

  it 'a requeued receive clears its wait, so a later publish is neither lost nor an early wake-up' do
    iid = app.start_workflow(RgReceiveThenSleep)
    storage.publish_message(channel: 'rg-bc', data: { v: 1 }) # wake-up missed
    expect(storage.requeue_channel_waits_with_pending).to eq(1)
    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('waiting_for_timer')

    app.start_workflow(RgBroadcastPoster, value: 2)
    expect(app.get_status(iid)).to eq('waiting_for_timer')
    expire_timer(iid)
    app.resume_workflow(iid)
    expect(app.get_result(iid)[:output]).to eq({ first: { v: 1 }, second: { v: 2 } })
  end

  it 'wakes waiting subscribers only after the publishing transaction commits' do
    iid = app.start_workflow(RgTwoBroadcastReceives)
    in_tx = []
    allow(storage).to receive(:deliver_channel_message).and_wrap_original do |m, **kw|
      in_tx << storage.in_transaction?
      m.call(**kw)
    end
    expect { app.start_workflow(RgPublishThenFail) }.to raise_error(RuntimeError, 'boom')
    expect(in_tx).to be_empty
    expect(app.get_status(iid)).to eq('waiting_for_message')
    expect(storage.db[:channel_messages].where(channel: 'rg-bc').count).to eq(0)

    app.start_workflow(RgBroadcastPoster, value: 1)
    expect(in_tx).to eq([false])
    expect(app.get_status(iid)).to eq('running')
  end
end
