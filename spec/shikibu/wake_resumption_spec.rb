# frozen_string_literal: true

require 'spec_helper'

class WakeBroadcastReceiver < Shikibu::Workflow
  workflow_name 'wake_broadcast_receiver'

  def execute
    subscribe 'wake-race', mode: :broadcast
    receive('wake-race')
    { done: true }
  end
end

RSpec.describe 'Resumption wake on a missed channel wait' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'wake-test', auto_migrate: true) }
  let(:storage) { app.storage }

  before do
    Shikibu.clear_registry!
    app.register(WakeBroadcastReceiver)
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  # A message that lands between the receive's own pending-message check and
  # the wait registration means no wait is registered and the instance stays
  # 'running' with its lock released. The engine must wake the resumption
  # loop itself instead of leaving the instance to the loop's next poll,
  # which backs off to a minute on an idle worker.
  it 'wakes the resumption loop when the wait is not registered' do
    wakes = []
    original_wake = app.method(:wake_resumption)
    allow(app).to receive(:wake_resumption) do
      wakes << 1
      original_wake.call
    end

    original_register = storage.method(:register_channel_wait)
    allow(storage).to receive(:register_channel_wait) do |**kwargs|
      # The message lands inside the registration window, after the
      # receive's own check: the registration sees it and refuses the wait.
      storage.publish_message(channel: kwargs[:channel], data: { n: 1 })
      original_register.call(**kwargs)
    end

    iid = app.start_workflow(WakeBroadcastReceiver, instance_id: 'wake-race-instance')

    instance = storage.get_instance(iid)
    expect(instance[:status]).to eq('running')
    expect(instance[:locked_by]).to be_nil
    expect(wakes.length).to eq(1)
  end
end
