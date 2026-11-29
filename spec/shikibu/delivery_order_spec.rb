# frozen_string_literal: true

require 'spec_helper'

# SEMANTICS §3: a delivery hands the waiting subscriber the oldest message it
# may receive on the channels of its wait, whichever publish woke it. The
# wakes of two publishes run after their commits, in either order: a wake
# that delivered its own message would hand a competing or direct subscriber
# the later message first, and a wait_event the later event of its two
# channels.

class DoCompetingReceives < Shikibu::Workflow
  workflow_name 'do_competing_receives'

  def execute(count:)
    subscribe 'do-q', mode: :competing
    Array.new(count) { receive('do-q').data[:n] }
  end
end

class DoDirectReceives < Shikibu::Workflow
  workflow_name 'do_direct_receives'

  def execute
    subscribe 'do-d', mode: :direct
    Array.new(2) { receive('do-d', mode: :direct).data[:n] }
  end
end

class DoEventWaits < Shikibu::Workflow
  workflow_name 'do_event_waits'

  def execute
    Array.new(2) { wait_event('do.evt').data[:n] }
  end
end

RSpec.describe 'Delivery of the oldest message to a waiting subscriber' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'delivery-order', auto_migrate: true) }
  let(:storage) { app.storage }

  before do
    Shikibu.clear_registry!
    [DoCompetingReceives, DoDirectReceives, DoEventWaits].each { |w| app.register(w) }
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  # A message on channel, published without a wake: the test runs the wakes
  def publish(channel, number)
    storage.publish_message(channel: channel, data: { n: number })
  end

  # The wake that the publish of message_id makes for instance_id
  def wake(instance_id, channel, message_id)
    storage.deliver_channel_message(instance_id: instance_id, channel: channel, message_id: message_id,
                                    worker_id: 'waker')
  end

  # The messages recorded as received, in history order: [channel, n]
  def received(instance_id)
    storage.get_history(instance_id)
           .select { |e| e[:event_type] == Shikibu::EventType::CHANNEL_MESSAGE_RECEIVED }
           .map { |e| [e[:data][:channel], e[:data][:data][:n]] }
  end

  def result_of(instance_id)
    expect(app.get_status(instance_id)).to eq('completed')
    app.get_result(instance_id)[:output]
  end

  it 'gives a competing subscriber the older message when the wake of the later one runs first' do
    iid = app.start_workflow(DoCompetingReceives, count: 2)
    first = publish('do-q', 1)
    second = publish('do-q', 2)

    expect(wake(iid, 'do-q', second)).not_to be_nil
    expect(received(iid)).to eq([['do-q', 1]])
    # The wake of the first message comes while the subscriber runs
    expect(wake(iid, 'do-q', first)).to be_nil

    app.resume_workflow(iid)
    expect(result_of(iid)).to eq([1, 2])
    expect(received(iid)).to eq([['do-q', 1], ['do-q', 2]])
    expect(storage.db[:channel_messages].where(channel: 'do-q').count).to eq(0)
  end

  it 'delivers nothing for a wake of a message already received, and the next message next' do
    iid = app.start_workflow(DoCompetingReceives, count: 3)
    first = publish('do-q', 1)
    second = publish('do-q', 2)
    wake(iid, 'do-q', second)
    app.resume_workflow(iid) # takes the other message, then waits again
    expect(app.get_status(iid)).to eq('waiting_for_message')

    # The wake of the first message comes once the subscriber waits again
    expect(wake(iid, 'do-q', first)).to be_nil
    expect(app.get_status(iid)).to eq('waiting_for_message')
    expect(storage.get_subscription(instance_id: iid, channel: 'do-q')[:activity_id]).to eq('receive:do-q:3')

    third = publish('do-q', 3)
    expect(wake(iid, 'do-q', third)).not_to be_nil
    app.resume_workflow(iid)
    expect(result_of(iid)).to eq([1, 2, 3])
  end

  it 'gives a direct subscriber the older message when the wake of the later one runs first' do
    iid = app.start_workflow(DoDirectReceives)
    mailbox = "do-d:#{iid}"
    first = publish(mailbox, 1)
    second = publish(mailbox, 2)

    expect(wake(iid, mailbox, second)).not_to be_nil
    expect(wake(iid, mailbox, first)).to be_nil
    app.resume_workflow(iid)
    expect(result_of(iid)).to eq([1, 2])
    expect(received(iid)).to eq([[mailbox, 1], [mailbox, 2]])
  end

  it 'gives a competing subscriber the first message it can claim' do
    iid = app.start_workflow(DoCompetingReceives, count: 1)
    other = app.start_workflow(DoCompetingReceives, count: 1) # a live instance holding a fresh claim
    held = publish('do-q', 1)
    publish('do-q', 2)
    third = publish('do-q', 3)
    expect(storage.claim_message(message_id: held, instance_id: other)).to be(true)

    expect(wake(iid, 'do-q', third)).not_to be_nil
    app.resume_workflow(iid)
    expect(result_of(iid)).to eq([2])
    expect(storage.db[:channel_messages].where(channel: 'do-q').order(:id).select_map(:message_id))
      .to eq([held, third])
  end

  # wait_event waits on the event type and on the instance's direct channel
  # (SEMANTICS §3c); a delivery on either takes the oldest message of both.
  [%i[typed targeted], %i[targeted typed]].each do |older, newer|
    it "gives a wait_event the #{older} event that is older when the wake of the #{newer} one runs first" do
      iid = app.start_workflow(DoEventWaits)
      channels = { typed: 'do.evt', targeted: "do.evt:#{iid}" }
      publish(channels[older], 1)
      later = publish(channels[newer], 2)

      expect(wake(iid, channels[newer], later)).not_to be_nil
      expect(received(iid)).to eq([[channels[older], 1]])
      channels.each_value do |channel|
        expect(storage.get_subscription(instance_id: iid, channel: channel)[:activity_id]).to be_nil
      end
      expect(app.get_status(iid)).to eq('running')

      app.resume_workflow(iid)
      expect(result_of(iid)).to eq([1, 2])
      expect(received(iid)).to eq([[channels[older], 1], [channels[newer], 2]])
    end
  end
end
