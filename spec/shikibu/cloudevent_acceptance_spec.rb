# frozen_string_literal: true

require 'spec_helper'
require 'rack/mock'

# Accepting incoming CloudEvents (SEMANTICS §3c): the endpoint answers 202
# once the event is stored, its channel message and an instance of the
# workflow that handles its type. Errors after that do not change the
# answer; an event that cannot be stored gets a retryable 500.

class CeAcceptedOrder < Shikibu::Workflow
  workflow_name 'ce.accepted_order'
  event_handler true

  def execute(order_id:)
    { order_id: order_id }
  end
end

class CeFailingOrder < Shikibu::Workflow
  workflow_name 'ce.failing_order'
  event_handler true

  def execute(order_id:)
    raise "order #{order_id} cannot be processed"
  end
end

RSpec.describe 'CloudEvents ingress acceptance' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'ce-test', auto_migrate: true) }
  let(:storage) { app.storage }
  let(:rack) { Rack::MockRequest.new(Shikibu::Middleware::RackApp.new) }
  let(:unreachable) { Sequel::DatabaseConnectionError.new('database unreachable') }

  before do
    Shikibu.clear_registry!
    [CeAcceptedOrder, CeFailingOrder].each { |w| app.register(w) }
    Shikibu.app = app
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def post_event(type, data, **attributes)
    event = { id: 'e1', source: 'test', specversion: '1.0', type: type, data: data, **attributes }
    rack.post('/events', 'CONTENT_TYPE' => 'application/cloudevents+json', input: JSON.generate(event))
  end

  def messages(channel)
    storage.db[:channel_messages].where(channel: channel).count
  end

  def statuses(workflow_name)
    storage.db[:workflow_instances].where(workflow_name: workflow_name).map(:status)
  end

  it 'stores the event and an instance of its workflow before the answer' do
    res = post_event('ce.accepted_order', { order_id: 'o-1' })
    expect(res.status).to eq(202)
    expect(messages('ce.accepted_order')).to eq(1)
    expect(statuses('ce.accepted_order')).to eq(['completed'])
  end

  it 'accepts an event whose workflow fails in its first run' do
    res = nil
    expect { res = post_event('ce.failing_order', { order_id: 'o-2' }) }
      .to output(/Error in the first run of ce.failing_order/).to_stderr
    expect(res.status).to eq(202)
    expect(statuses('ce.failing_order')).to eq(['failed'])
  end

  it 'starts the workflow without input when the data is not an object' do
    res = nil
    expect { res = post_event('ce.accepted_order', [1, 2]) }.to output(/ArgumentError/).to_stderr
    expect(res.status).to eq(202)
    expect(statuses('ce.accepted_order')).to eq(['failed'])
  end

  it 'leaves a new instance that a worker claimed first to that worker' do
    allow(storage).to receive(:try_acquire_lock).and_return(false)
    res = nil
    expect { res = post_event('ce.accepted_order', { order_id: 'o-3' }) }.not_to output.to_stderr
    expect(res.status).to eq(202)
    expect(statuses('ce.accepted_order')).to eq(['running'])
  end

  it 'accepts a targeted event whose delivery fails and keeps its message' do
    allow(storage).to receive(:deliver_channel_message).and_raise(unreachable)
    res = nil
    expect { res = post_event('ce.payment', { amount: 1 }, shikibuinstanceid: 'target-1') }
      .to output(/Error delivering message .* to target-1/).to_stderr
    expect(res.status).to eq(202)
    # On the target's direct channel: no other instance receives it
    expect(messages('ce.payment:target-1')).to eq(1)
    expect(messages('ce.payment')).to eq(0)
  end

  it 'answers a retryable 500 when the event cannot be stored' do
    allow(storage).to receive(:publish_message).and_raise(unreachable)
    res = post_event('ce.accepted_order', { order_id: 'o-4' })
    expect(res.status).to eq(500)
    expect(JSON.parse(res.body)).to eq(
      'error' => 'database unreachable', 'error_type' => 'Sequel::DatabaseConnectionError', 'retryable' => true
    )
    expect(statuses('ce.accepted_order')).to be_empty
  end

  it 'answers a retryable 500 when the instance of its workflow cannot be stored' do
    allow(storage).to receive(:create_instance).and_raise(unreachable)
    res = post_event('ce.accepted_order', { order_id: 'o-5' })
    expect(res.status).to eq(500)
    expect(JSON.parse(res.body)).to include('retryable' => true)
  end

  it 'refuses a malformed event, not to be retried' do
    res = rack.post('/events', 'CONTENT_TYPE' => 'application/cloudevents+json', input: '{"type": ')
    expect(res.status).to eq(400)
    expect(JSON.parse(res.body)).to include('error_type' => 'BadRequest', 'retryable' => false)
  end

  it 'refuses an event without a type, not to be retried' do
    res = post_event(nil, { order_id: 'o-6' })
    expect(res.status).to eq(400)
    expect(JSON.parse(res.body)).to include('error_type' => 'BadRequest', 'retryable' => false)
    expect(storage.db[:channel_messages].count).to eq(0)
  end

  # Binary content mode: the attributes are ce-* headers, the body is the data.
  def post_binary(type, body, **attributes)
    env = { 'CONTENT_TYPE' => 'application/json', 'HTTP_CE_SPECVERSION' => '1.0', 'HTTP_CE_ID' => 'b1',
            'HTTP_CE_SOURCE' => 'test', 'HTTP_CE_TYPE' => type, input: body }
    attributes.each { |name, value| env["HTTP_CE_#{name.upcase}"] = value }
    rack.post('/events', env)
  end

  def stored_metadata(channel)
    JSON.parse(storage.db[:channel_messages].where(channel: channel).get(:metadata))
  end

  it 'reads a binary-mode event: its attributes from the ce-* headers, its data from the body' do
    res = post_binary('ce.accepted_order', '{"order_id":"o-7"}', subject: 'orders', region: 'eu')
    expect(res.status).to eq(202)
    expect(statuses('ce.accepted_order')).to eq(['completed'])
    expect(stored_metadata('ce.accepted_order')).to include(
      'ce_id' => 'b1', 'ce_subject' => 'orders', 'ce_extensions' => { 'region' => 'eu' },
      'ce_datacontenttype' => 'application/json'
    )
  end

  it 'reads the body of a request in neither content mode as a structured event' do
    event = { id: 'e7', source: 'test', specversion: '1.0', type: 'ce.accepted_order', data: { order_id: 'o-8' } }
    res = rack.post('/events', 'CONTENT_TYPE' => 'application/json', input: JSON.generate(event))
    expect(res.status).to eq(202)
    expect(statuses('ce.accepted_order')).to eq(['completed'])
  end

  it 'starts no workflow for a targeted event, in either content mode' do
    responses = [post_event('ce.accepted_order', { order_id: 'o-9' }, shikibuinstanceid: 'target-2'),
                 post_binary('ce.accepted_order', '{"order_id":"o-10"}', shikibuinstanceid: 'target-2')]
    expect(responses.map(&:status)).to eq([202, 202])
    expect(messages('ce.accepted_order:target-2')).to eq(2)
    expect(statuses('ce.accepted_order')).to be_empty
  end

  it 'refuses an event without a required attribute, not to be retried' do
    full = { id: 'e8', source: 'test', specversion: '1.0', type: 'ce.accepted_order', data: {} }
    %i[specversion id source].each do |name|
      res = rack.post('/events', 'CONTENT_TYPE' => 'application/cloudevents+json',
                                 input: JSON.generate(full.except(name)))
      expect(res.status).to eq(400)
      expect(JSON.parse(res.body)).to include('error' => "Invalid CloudEvent: missing #{name}", 'retryable' => false)
    end
    res = rack.post('/events', 'CONTENT_TYPE' => 'application/json', 'HTTP_CE_SPECVERSION' => '1.0',
                               'HTTP_CE_SOURCE' => 'test', 'HTTP_CE_TYPE' => 'ce.accepted_order', input: '{}')
    expect(JSON.parse(res.body)).to include('error' => 'Invalid CloudEvent: missing id')
    expect(storage.db[:channel_messages].count).to eq(0)
  end

  it 'refuses the batched content mode' do
    res = rack.post('/events', 'CONTENT_TYPE' => 'application/cloudevents-batch+json', input: '[]')
    expect(res.status).to eq(400)
    expect(JSON.parse(res.body)['error']).to include('batched')
  end
end
