# frozen_string_literal: true

require 'spec_helper'
require 'rack/mock'

# The stored form of a CloudEvent (SEMANTICS §3c): the endpoints of Shikibu,
# Edda and Romancy store an event as one channel message, its data the
# event's data and its metadata the event's attributes under ce_ keys, so an
# event that one runtime stored reaches a workflow of another.

class CfWaitAny < Shikibu::Workflow
  workflow_name 'cf_wait_any'

  def execute(event_type:)
    event = wait_event(event_type)
    { data: event.data, cloudevent: event.cloudevent }
  end
end

RSpec.describe 'Stored CloudEvents' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'cf-test', auto_migrate: true) }
  let(:storage) { app.storage }
  let(:worker) { Shikibu::Worker.new(app) }
  let(:rack) { Rack::MockRequest.new(Shikibu::Middleware::RackApp.new) }

  before do
    Shikibu.clear_registry!
    app.register(CfWaitAny)
    Shikibu.app = app
    worker.instance_variable_set(:@running, true)
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def stored(channel)
    row = storage.db[:channel_messages].where(channel: channel).first
    [JSON.parse(row[:data]), JSON.parse(row[:metadata])]
  end

  def post(event)
    rack.post('/events', 'CONTENT_TYPE' => 'application/cloudevents+json', input: JSON.generate(event))
  end

  it 'stores an event as its data, with its attributes under ce_ keys' do
    res = post(specversion: '1.0', id: 'evt-1', source: 'shop', type: 'cf.stored',
               time: '2026-11-28T10:00:00.5+09:00', subject: 'order-1',
               dataschema: 'https://example.com/order.json', datacontenttype: 'application/json',
               region: 'eu', capabilitytoken: 'not-kept', data: { n: 7 })
    expect(res.status).to eq(202)
    data, metadata = stored('cf.stored')
    expect(data).to eq('n' => 7)
    # source_service and published_at are Shikibu's own keys.
    expect(metadata.except('source_service', 'published_at')).to eq(
      'ce_specversion' => '1.0', 'ce_id' => 'evt-1', 'ce_source' => 'shop', 'ce_type' => 'cf.stored',
      'ce_time' => '2026-11-28T10:00:00.5+09:00', 'ce_subject' => 'order-1',
      'ce_dataschema' => 'https://example.com/order.json', 'ce_datacontenttype' => 'application/json',
      'ce_extensions' => { 'region' => 'eu' }
    )

    expect(post(specversion: '1.0', id: 'evt-2', source: 'shop', type: 'cf.bare').status).to eq(202)
    data, metadata = stored('cf.bare')
    expect(data).to be_nil
    expect(metadata.except('source_service', 'published_at')).to eq(
      'ce_specversion' => '1.0', 'ce_id' => 'evt-2', 'ce_source' => 'shop', 'ce_type' => 'cf.bare'
    )
  end

  it 'reads in wait_event an event that another runtime stored' do
    iid = app.start_workflow(CfWaitAny, event_type: 'cf.shipped')
    expect(app.get_status(iid)).to eq('waiting_for_message')

    # As Romancy and Edda store it: data of any JSON type.
    storage.publish_message(channel: 'cf.shipped', data: [1, 2, 3], metadata: {
                              ce_specversion: '1.0', ce_id: 'go-1', ce_source: 'warehouse', ce_type: 'cf.shipped',
                              ce_time: '2026-11-28T01:02:03.456789Z', ce_dataschema: 'https://example.com/s.json',
                              ce_extensions: { region: 'eu' }
                            })
    worker.send(:process_pending_messages)
    app.resume_workflow(iid) if app.get_status(iid) == 'running'

    expect(app.get_status(iid)).to eq('completed')
    # The receive's record says that the data is JSON, which Edda needs to
    # replay data that is not an object.
    record = storage.db[:workflow_history].where(instance_id: iid, event_type: 'ChannelMessageReceived')
                    .get(:event_data)
    expect(JSON.parse(record)).to include('data' => [1, 2, 3], 'data_type' => 'json')
    expect(app.get_result(iid)[:output]).to eq(
      data: [1, 2, 3],
      cloudevent: { specversion: '1.0', id: 'go-1', source: 'warehouse', type: 'cf.shipped',
                    time: '2026-11-28T01:02:03.456789Z', dataschema: 'https://example.com/s.json',
                    extensions: { region: 'eu' } }
    )
  end

  it 'reads the attributes of an event that an earlier version stored' do
    message = Shikibu::Channels::Message.new(
      id: 'm1', channel: 'cf.old', data: { n: 1 },
      metadata: { id: 'old-1', type: 'cf.old', source: 'legacy', specversion: '1.0', data: { n: 1 },
                  region: 'eu', source_service: 'svc', published_at: '2026-11-28T00:00:00Z' }
    )
    expect(message.cloudevent).to eq(
      specversion: '1.0', id: 'old-1', source: 'legacy', type: 'cf.old', extensions: { region: 'eu' }
    )
  end

  it 'has no attributes on a message published from workflow code' do
    message = Shikibu::Channels::Message.new(id: 'm2', channel: 'cf.plain', data: { n: 2 },
                                             metadata: { source_service: 'svc', published_at: 'now' })
    expect(message.cloudevent).to be_nil
  end
end
