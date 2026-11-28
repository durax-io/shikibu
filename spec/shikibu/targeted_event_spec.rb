# frozen_string_literal: true

require 'spec_helper'

# Targeted events (SEMANTICS §3c): an event for one instance
# (send_event(target_instance_id:), the CloudEvents attribute
# shikibuinstanceid) is stored on the instance's direct channel
# "{type}:{instance}", so no other instance receives it, and wait_event in
# the target receives it like the events of its type.

class TePayWait < Shikibu::Workflow
  workflow_name 'te_pay_wait'

  def execute
    [wait_event('te.paid').data[:n]]
  end
end

class TeLateWait < Shikibu::Workflow
  workflow_name 'te_late_wait'

  def execute
    sleep 60
    [wait_event('te.late').data[:n]]
  end
end

class TeOrderedWaits < Shikibu::Workflow
  workflow_name 'te_ordered_waits'

  def execute
    subscribe 'te.order', mode: :broadcast # before the events, so the untargeted one counts
    sleep 60
    [wait_event('te.order').data[:n], wait_event('te.order').data[:n]]
  end
end

class TeTimeoutWait < Shikibu::Workflow
  workflow_name 'te_timeout_wait'

  def execute
    wait_event('te.slow', timeout: 60)
    [0]
  rescue Shikibu::MessageTimeoutError
    [-1, wait_event('te.next').data[:n]]
  end
end

class TeUpgradedWait < Shikibu::Workflow
  workflow_name 'te_upgraded_wait'

  class << self
    attr_accessor :before_the_upgrade
  end

  def execute
    # Before the upgrade, wait_event was a receive on the event type alone.
    event = self.class.before_the_upgrade ? receive('te.upgraded') : wait_event('te.upgraded')
    [event.data[:n]]
  end
end

class TeDirectWait < Shikibu::Workflow
  workflow_name 'te_direct_wait'

  def execute
    sleep 60
    subscribe 'te.direct', mode: :direct
    [receive('te.direct', mode: :direct).data[:n]]
  end
end

RSpec.describe 'Targeted events' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'targeted-test', auto_migrate: true) }
  let(:storage) { app.storage }
  let(:worker) { Shikibu::Worker.new(app) }

  before do
    Shikibu.clear_registry!
    [TePayWait, TeLateWait, TeOrderedWaits, TeTimeoutWait, TeUpgradedWait, TeDirectWait].each { |w| app.register(w) }
    worker.instance_variable_set(:@running, true)
  end

  after do
    TeUpgradedWait.before_the_upgrade = nil
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def send_paid(type, number, target = nil)
    app.send_event(type, { n: number }, target_instance_id: target)
  end

  # What the worker does next: deliver pending messages, fire the timers
  # that are due, and resume the instance if it runs again.
  def advance(instance_id, expire_timers: false)
    if expire_timers
      storage.db[:workflow_timer_subscriptions].where(instance_id: instance_id)
             .update(expires_at: Time.now.utc - 1)
      storage.find_expired_timers.each { |timer| worker.fire_timer(timer) }
    end
    worker.send(:process_pending_messages)
    app.resume_workflow(instance_id) if app.get_status(instance_id) == 'running'
  end

  def result_of(instance_id)
    expect(app.get_status(instance_id)).to eq('completed')
    app.get_result(instance_id)[:output]
  end

  def wait_on(instance_id, channel)
    storage.get_subscription(instance_id: instance_id, channel: channel)&.slice(:activity_id, :timeout_at)
  end

  it 'reaches its target and no other waiter of the type' do
    a = app.start_workflow(TePayWait)
    b = app.start_workflow(TePayWait)
    expect([app.get_status(a), app.get_status(b)]).to eq(%w[waiting_for_message waiting_for_message])

    send_paid('te.paid', 1, a)
    expect(storage.db[:channel_messages].where(channel: 'te.paid').count).to eq(0)
    advance(a)
    expect(result_of(a)).to eq([1])

    storage.requeue_channel_waits_with_pending
    advance(b)
    expect(app.get_status(b)).to eq('waiting_for_message')

    send_paid('te.paid', 2)
    advance(b)
    expect(result_of(b)).to eq([2])
  end

  it 'keeps a targeted event that arrives before the wait' do
    iid = app.start_workflow(TeLateWait)
    expect(app.get_status(iid)).to eq('waiting_for_timer')

    send_paid('te.late', 7, iid)
    advance(iid, expire_timers: true)
    expect(result_of(iid)).to eq([7])
  end

  [[false, true], [true, false]].each do |targeted|
    it "takes the oldest of the events on its two channels first (targeted: #{targeted})" do
      iid = app.start_workflow(TeOrderedWaits)
      targeted.each_with_index { |to_it, i| send_paid('te.order', i + 1, to_it ? iid : nil) }
      advance(iid, expire_timers: true)
      expect(result_of(iid)).to eq([1, 2])
    end
  end

  it 'registers the wait on both channels and ends it on both when it times out' do
    iid = app.start_workflow(TeTimeoutWait)
    slow = wait_on(iid, 'te.slow')
    expect(slow[:activity_id]).not_to be_nil
    expect(slow[:timeout_at]).not_to be_nil
    expect(wait_on(iid, "te.slow:#{iid}")).to eq(activity_id: slow[:activity_id], timeout_at: nil)

    storage.db[:channel_subscriptions].where(instance_id: iid, channel: 'te.slow').update(timeout_at: Time.now.utc - 1)
    storage.find_timed_out_subscriptions.each { |sub| worker.send(:handle_subscription_timeout, sub) }
    expect([wait_on(iid, 'te.slow'), wait_on(iid, "te.slow:#{iid}")])
      .to all(eq(activity_id: nil, timeout_at: nil))
    advance(iid)
    expect(app.get_status(iid)).to eq('waiting_for_message')

    send_paid('te.slow', 1, iid) # too late: not recorded into the wait that timed out
    send_paid('te.next', 2, iid)
    advance(iid)
    expect(result_of(iid)).to eq([-1, 2])
  end

  it 'resumes an instance that waits on the type alone, and its wait_event reads the event' do
    TeUpgradedWait.before_the_upgrade = true
    iid = app.start_workflow(TeUpgradedWait)
    expect(wait_on(iid, "te.upgraded:#{iid}")).to be_nil

    TeUpgradedWait.before_the_upgrade = false
    send_paid('te.upgraded', 5, iid)
    expect(app.get_status(iid)).to eq('running')
    advance(iid)
    expect(result_of(iid)).to eq([5])
  end

  it 'leaves an instance whose wait covers its direct channel to the delivery' do
    iid = app.start_workflow(TePayWait)
    expect(storage.resume_wait_on_channel_alone(instance_id: iid, channel: 'te.paid', worker_id: 'w')).to be(false)
    expect(app.get_status(iid)).to eq('waiting_for_message')
  end

  it 'gives a direct subscription the targeted events sent before it' do
    iid = app.start_workflow(TeDirectWait)
    send_paid('te.direct', 3, iid)
    advance(iid, expire_timers: true)
    expect(result_of(iid)).to eq([3])
  end
end
