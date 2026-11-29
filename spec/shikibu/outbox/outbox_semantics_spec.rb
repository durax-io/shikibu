# frozen_string_literal: true

require 'rack/mock'

# The outbox stores JSON or bytes and its relayer sends them in a structured
# CloudEvent that Shikibu's own ingress reads back as the same data
# (SEMANTICS §3d).
RSpec.describe 'Outbox data semantics' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'outbox-test', auto_migrate: true) }
  let(:storage) { app.storage }
  let(:relayer) { Shikibu::Outbox::Relayer.new(storage: storage, broker_url: 'http://broker.example.com/events') }
  let(:rack) { Rack::MockRequest.new(Shikibu::Middleware::RackApp.new) }

  before do
    Shikibu.clear_registry!
    Shikibu.app = app
  end

  after do
    app.shutdown if app.running?
    storage.close
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def pending_event(event_id)
    events = storage.get_pending_outbox_events(limit: 100)
    event = events.find { |row| row[:event_id] == event_id }
    expect(event).not_to be_nil
    event
  end

  def capture_cloud_event(event)
    captured = nil
    http = instance_double(Net::HTTP)
    allow(Net::HTTP).to receive(:new).with('broker.example.com', 80).and_return(http)
    allow(http).to receive(:use_ssl=)
    allow(http).to receive(:open_timeout=)
    allow(http).to receive(:read_timeout=)
    allow(http).to receive(:request) do |request|
      captured = request
      Net::HTTPOK.new('1.1', '200', 'OK')
    end

    relayer.send(:send_cloud_event, event)
    expect(captured).not_to be_nil
    expect(captured['Content-Type']).to eq('application/cloudevents+json')
    captured
  end

  def request_body(event)
    JSON.parse(capture_cloud_event(event).body)
  end

  def relayed_response(event)
    request = capture_cloud_event(event)
    rack.post('/events', 'CONTENT_TYPE' => 'application/cloudevents+json', input: request.body)
  end

  def stored_message(channel)
    row = storage.db[:channel_messages].where(channel: channel).first
    expect(row).not_to be_nil
    storage.deserialize_channel_message(row)
  end

  it 'sends a JSON hash stored through SQLite as data with application/json' do
    storage.add_outbox_event(
      event_id: 'evt-json',
      event_type: 'order.created',
      event_source: 'order-service',
      event_data: { 'order_id' => '123' }
    )

    body = request_body(pending_event('evt-json'))
    expect(body['specversion']).to eq('1.0')
    expect(body['id']).to eq('evt-json')
    expect(body['type']).to eq('order.created')
    expect(body['source']).to eq('order-service')
    expect(body['datacontenttype']).to eq('application/json')
    expect(body['time']).to match(/\A\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z\z/)
    expect(body['data']).to eq('order_id' => '123')
    expect(body).not_to have_key('data_base64')
  end

  it 'stores binary strings as bytes and sends them as data_base64' do
    bytes = "\xFF\x00abc".b
    storage.add_outbox_event(
      event_id: 'evt-binary',
      event_type: 'blob.created',
      event_source: 'blob-service',
      event_data: bytes
    )

    raw = storage.db[:outbox_events].where(event_id: 'evt-binary').first
    expect(raw[:data_type]).to eq(Shikibu::DataType::BINARY)
    expect(raw[:event_data]).to be_nil
    expect(raw[:event_data_binary].to_s.b).to eq(bytes)
    expect(raw[:content_type]).to eq('application/octet-stream')

    event = pending_event('evt-binary')
    expect(event[:data]).to eq(bytes)
    expect(event[:data].encoding).to eq(Encoding::BINARY)

    body = request_body(event)
    expect(body['datacontenttype']).to eq('application/octet-stream')
    expect(body['data_base64']).to eq([bytes].pack('m0'))
    expect(body).not_to have_key('data')
  end

  it 'sends JSON data with a non-JSON content type as text' do
    storage.add_outbox_event(
      event_id: 'evt-text-string',
      event_type: 'text.string',
      event_source: 'test',
      event_data: 'plain text',
      content_type: 'text/plain'
    )
    storage.add_outbox_event(
      event_id: 'evt-text-object',
      event_type: 'text.object',
      event_source: 'test',
      event_data: { 'a' => 1 },
      content_type: 'text/plain'
    )

    events = storage.get_pending_outbox_events(limit: 100)
    string_body = request_body(events.find { |event| event[:event_id] == 'evt-text-string' })
    object_body = request_body(events.find { |event| event[:event_id] == 'evt-text-object' })

    expect(string_body['datacontenttype']).to eq('text/plain')
    expect(string_body['data']).to eq('plain text')
    expect(object_body['datacontenttype']).to eq('text/plain')
    expect(object_body['data']).to eq('{"a":1}')
  end

  it 'reads a legacy row with an empty data_type as JSON' do
    storage.db[:outbox_events].insert(
      event_id: 'evt-legacy-empty-type',
      event_type: 'legacy.created',
      event_source: 'legacy',
      data_type: '',
      event_data: JSON.generate('legacy' => true),
      status: Shikibu::OutboxStatus::PENDING
    )

    body = request_body(pending_event('evt-legacy-empty-type'))
    expect(body['datacontenttype']).to eq('application/json')
    expect(body['data']).to eq('legacy' => true)
  end

  it 'stores and sends an explicit content_type' do
    storage.add_outbox_event(
      event_id: 'evt-vendor-json',
      event_type: 'vendor.created',
      event_source: 'test',
      event_data: { 'a' => 1 },
      content_type: 'application/vnd.example+json; charset=utf-8'
    )

    raw = storage.db[:outbox_events].where(event_id: 'evt-vendor-json').first
    expect(raw[:content_type]).to eq('application/vnd.example+json; charset=utf-8')

    body = request_body(pending_event('evt-vendor-json'))
    expect(body['datacontenttype']).to eq('application/vnd.example+json; charset=utf-8')
    expect(body['data']).to eq('a' => 1)
  end

  it 'applies max_age_hours to timestamps read through SQLite' do
    storage.add_outbox_event(event_id: 'evt-expired', event_type: 'expired.event',
                             event_source: 'test', event_data: {})
    storage.add_outbox_event(event_id: 'evt-recent', event_type: 'recent.event',
                             event_source: 'test', event_data: {})
    storage.db[:outbox_events].where(event_id: 'evt-expired')
           .update(created_at: Time.now.utc - (25 * 3600))
    max_age_relayer = Shikibu::Outbox::Relayer.new(
      storage: storage,
      broker_url: 'http://broker.example.com/events',
      max_age_hours: 24
    )

    events = storage.get_pending_outbox_events(limit: 100)
    expired = events.find { |event| event[:event_id] == 'evt-expired' }
    recent = events.find { |event| event[:event_id] == 'evt-recent' }

    expect(max_age_relayer.send(:expired?, expired)).to be true
    expect(max_age_relayer.send(:expired?, recent)).to be false
  end

  it 'round-trips bytes, JSON and text through the relayer and ingress' do
    bytes = "\xFF\x00abc".b
    json_value = { 'order_id' => '123', 'nested' => { 'ok' => true } }

    storage.add_outbox_event(event_id: 'evt-round-binary', event_type: 'round.binary',
                             event_source: 'test', event_data: bytes)
    storage.add_outbox_event(event_id: 'evt-round-json', event_type: 'round.json',
                             event_source: 'test', event_data: json_value)
    storage.add_outbox_event(event_id: 'evt-round-text', event_type: 'round.text',
                             event_source: 'test', event_data: 'plain text', content_type: 'text/plain')

    events = storage.get_pending_outbox_events(limit: 100)
    responses = %w[evt-round-binary evt-round-json evt-round-text].map do |event_id|
      relayed_response(events.find { |event| event[:event_id] == event_id })
    end
    expect(responses.map(&:status)).to eq([202, 202, 202])

    binary = stored_message('round.binary')
    expect(binary[:data_type]).to eq(Shikibu::DataType::BINARY)
    expect(binary[:data]).to eq(bytes)
    expect(binary[:data].encoding).to eq(Encoding::BINARY)

    json = stored_message('round.json')
    expect(json[:data_type]).to eq(Shikibu::DataType::JSON)
    expect(JSON.parse(JSON.generate(json[:data]))).to eq(json_value)

    text = stored_message('round.text')
    expect(text[:data_type]).to eq(Shikibu::DataType::JSON)
    expect(text[:data]).to eq('plain text')
    expect(text[:data].encoding).to eq(Encoding::UTF_8)
  end
end
