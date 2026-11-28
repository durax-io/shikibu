# frozen_string_literal: true

require 'spec_helper'
require 'rack/mock'

# A channel message's data is JSON or bytes, in a binary message (SEMANTICS
# §3), which Ruby receives and publishes as a String in the binary encoding.
# The CloudEvents endpoint stores an event's data by its datacontenttype,
# whichever content mode the event came in (SEMANTICS §3c).

# What a test workflow reports of data it received.
module EdReport
  def self.of(data)
    return { encoding: data.encoding.name, hex: data.unpack1('H*') } if data.is_a?(String)

    { value: data }
  end
end

class EdWaitThrice < Shikibu::Workflow
  workflow_name 'ed_wait_thrice'

  def execute(event_type:)
    Array.new(3) { EdReport.of(wait_event(event_type).data) }
  end
end

class EdPublishBytes < Shikibu::Workflow
  workflow_name 'ed_publish_bytes'

  def execute
    publish('ed.out.bytes', "\xff\x00".b)
    publish('ed.out.empty', ''.b)
    publish('ed.out.text', 'hi')
    { published: true }
  end
end

class EdTryReceive < Shikibu::Workflow
  workflow_name 'ed_try_receive'

  def execute(channel:)
    subscribe(channel, mode: :competing)
    first = try_receive(channel, mode: :competing)
    rows = Shikibu::Tasks.read_channel_after(ctx, "#{channel}.log", 0)
    # A wait, so that the next run replays the two steps above
    wait_event("#{channel}.go")
    { first: EdReport.of(first.data), rows: rows.map { |row| EdReport.of(row[:data_binary]) } }
  end
end

RSpec.describe 'Event and message data' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'ed-test', auto_migrate: true) }
  let(:storage) { app.storage }
  let(:worker) { Shikibu::Worker.new(app) }
  let(:rack) { Rack::MockRequest.new(Shikibu::Middleware::RackApp.new) }

  before do
    Shikibu.clear_registry!
    [EdWaitThrice, EdPublishBytes, EdTryReceive].each { |w| app.register(w) }
    Shikibu.app = app
    worker.instance_variable_set(:@running, true)
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def post_structured(type, **members)
    event = { specversion: '1.0', id: "e-#{type}", source: 'test', type: type }.merge(members)
    rack.post('/events', 'CONTENT_TYPE' => 'application/cloudevents+json', input: JSON.generate(event))
  end

  def post_binary(type, content_type, body)
    env = { 'HTTP_CE_SPECVERSION' => '1.0', 'HTTP_CE_ID' => "b-#{type}", 'HTTP_CE_SOURCE' => 'test',
            'HTTP_CE_TYPE' => type, input: body }
    env['CONTENT_TYPE'] = content_type if content_type
    rack.post('/events', env)
  end

  # How a test reports a stored message's data.
  def stored(channel)
    rows = storage.db[:channel_messages].where(channel: channel).all
    expect(rows.size).to eq(1)
    row = rows.first
    return "bytes #{row[:data_binary].unpack1('H*')}" if row[:data_type] == 'binary' && row[:data].nil?

    "json #{row[:data]}"
  end

  def deliver(iid)
    worker.send(:process_pending_messages)
    app.resume_workflow(iid) if app.get_status(iid) == 'running'
  end

  def records(iid)
    storage.db[:workflow_history].where(instance_id: iid, event_type: 'ChannelMessageReceived')
           .order(:id).select_map(:event_data).map { |data| JSON.parse(data) }
  end

  it 'stores the data of an event by its datacontenttype, in either content mode' do
    accepted = [
      post_binary('b.octets', 'application/octet-stream', "\xff\x00".b),
      post_binary('b.text', 'text/plain', '42'),
      post_binary('b.text.latin1', 'text/plain; charset=iso-8859-1', "caf\xe9".b),
      post_binary('b.untyped.text', nil, 'hello'),
      post_binary('b.untyped.json', nil, '{"a": 1}'),
      post_binary('b.vendor.json', 'application/vnd.example+json', '{"a": 1}'),
      post_binary('b.empty', 'application/octet-stream', ''),
      post_structured('s.vendor.json', datacontenttype: 'application/vnd.example+json', data: { a: 1 }),
      post_structured('s.json.string', datacontenttype: 'application/json', data: '{"a": 1}'),
      post_structured('s.xml', datacontenttype: 'application/xml', data: '<a/>'),
      post_structured('s.text', datacontenttype: 'text/plain', data: '42'),
      post_structured('s.base64', data_base64: ["\xff\x00".b].pack('m0')),
      post_structured('s.base64.json', datacontenttype: 'application/json', data_base64: ['{"n":3}'].pack('m0')),
      post_structured('s.base64.text', datacontenttype: 'text/plain', data_base64: ['hi'].pack('m0'))
    ]
    expect(accepted.map(&:status)).to all(eq(202))

    expect({
             'b.octets' => stored('b.octets'), 'b.text' => stored('b.text'),
             'b.text.latin1' => stored('b.text.latin1'), 'b.untyped.text' => stored('b.untyped.text'),
             'b.untyped.json' => stored('b.untyped.json'), 'b.vendor.json' => stored('b.vendor.json'),
             'b.empty' => stored('b.empty'), 's.vendor.json' => stored('s.vendor.json'),
             's.json.string' => stored('s.json.string'), 's.xml' => stored('s.xml'), 's.text' => stored('s.text'),
             's.base64' => stored('s.base64'), 's.base64.json' => stored('s.base64.json'),
             's.base64.text' => stored('s.base64.text')
           }).to eq(
             'b.octets' => 'bytes ff00', 'b.text' => 'json "42"', 'b.text.latin1' => 'bytes 636166e9',
             'b.untyped.text' => 'bytes 68656c6c6f', 'b.untyped.json' => 'json {"a":1}',
             'b.vendor.json' => 'json {"a":1}', 'b.empty' => 'json null', 's.vendor.json' => 'json {"a":1}',
             's.json.string' => 'json "{\"a\": 1}"', 's.xml' => 'bytes 3c612f3e', 's.text' => 'json "42"',
             's.base64' => 'bytes ff00', 's.base64.json' => 'json {"n":3}', 's.base64.text' => 'json "hi"'
           )
  end

  it 'refuses data that is not what its datacontenttype says, and stores nothing' do
    refused = [
      post_structured('r.text.number', datacontenttype: 'text/plain', data: 42),
      post_binary('r.not.json', 'application/json', 'not json'),
      post_structured('r.bad.base64', data_base64: '*not base64*')
    ]
    expect(refused.map(&:status)).to all(eq(400))
    expect(JSON.parse(refused.first.body)).to include('error_type' => 'BadRequest', 'retryable' => false)
    expect(storage.db[:channel_messages].where(channel: %w[r.text.number r.not.json r.bad.base64]).count).to eq(0)
  end

  it 'delivers bytes to wait_event, records them in base64 and replays them as bytes' do
    iid = app.start_workflow(EdWaitThrice, event_type: 'ed.blob')
    expect(app.get_status(iid)).to eq('waiting_for_message')

    # Delivered into the wait, then taken from the channel by the instance
    post_binary('ed.blob', 'application/octet-stream', "\xff\x00".b)
    post_binary('ed.blob', 'application/octet-stream', "\x01\x02".b)
    deliver(iid)
    expect(app.get_status(iid)).to eq('waiting_for_message')
    post_binary('ed.blob', 'text/plain', 'hi')
    deliver(iid)

    expect(app.get_status(iid)).to eq('completed')
    expect(app.get_result(iid)[:output]).to eq([
                                                 { encoding: 'ASCII-8BIT', hex: 'ff00' },
                                                 { encoding: 'ASCII-8BIT', hex: '0102' },
                                                 { encoding: 'UTF-8', hex: '6869' }
                                               ])
    expect(records(iid).map { |r| r.slice('data_type', 'data') }).to eq([
                                                                          { 'data_type' => 'binary', 'data' => '/wA=' },
                                                                          { 'data_type' => 'binary', 'data' => 'AQI=' },
                                                                          { 'data_type' => 'json', 'data' => 'hi' }
                                                                        ])
  end

  it 'replays the records of bytes that Romancy and Edda write' do
    iid = app.start_workflow(EdWaitThrice, event_type: 'ed.foreign')
    sub = storage.get_subscription(instance_id: iid, channel: 'ed.foreign')
    # Romancy's record names the channel channel_name and its id is the row id
    romancy = { id: 7, channel_name: 'ed.foreign', created_at: '2026-11-28T01:02:03Z',
                data_type: 'binary', data: '/wA=', metadata: nil }
    edda = { id: 'uuid-2', channel: 'ed.foreign', data: 'AQI=', data_type: 'binary', metadata: {},
             published_at: '2026-11-28T01:02:04Z' }
    shikibu = { channel: 'ed.foreign', message_id: 'm-3', data: [1], data_type: 'json', metadata: {} }
    [romancy, edda, shikibu].each_with_index do |record, i|
      storage.db[:workflow_history].insert(instance_id: iid, activity_id: "receive:ed.foreign:#{i + 1}",
                                           event_type: 'ChannelMessageReceived', data_type: 'json',
                                           event_data: JSON.generate(record))
    end
    storage.db[:channel_subscriptions].where(instance_id: iid).update(activity_id: nil, timeout_at: nil)
    storage.db[:workflow_instances].where(instance_id: iid).update(status: 'running')
    app.resume_workflow(iid)

    expect(sub[:activity_id]).to eq('receive:ed.foreign:1')
    expect(app.get_status(iid)).to eq('completed')
    expect(app.get_result(iid)[:output]).to eq([
                                                 { encoding: 'ASCII-8BIT', hex: 'ff00' },
                                                 { encoding: 'ASCII-8BIT', hex: '0102' },
                                                 { value: [1] }
                                               ])
  end

  it 'publishes a String in the binary encoding as bytes, other data as JSON' do
    iid = app.start_workflow(EdPublishBytes)
    expect(app.get_status(iid)).to eq('completed')
    expect(stored('ed.out.bytes')).to eq('bytes ff00')
    expect(stored('ed.out.empty')).to eq('bytes ')
    expect(stored('ed.out.text')).to eq('json "hi"')
  end

  it 'records bytes in try_receive and read_channel_after, and replays them as bytes' do
    iid = app.start_workflow(EdTryReceive, channel: 'ed.jobs')
    expect(app.get_status(iid)).to eq('completed').or eq('waiting_for_message')
    # The first run found nothing: start over with messages on the channels
    storage.db[:workflow_history].where(instance_id: iid).delete
    storage.publish_message(channel: 'ed.jobs', data: "\xff\x00".b)
    storage.publish_message(channel: 'ed.jobs.log', data: "\x01\x02".b)
    storage.publish_message(channel: 'ed.jobs.log', data: { n: 1 })
    storage.db[:channel_subscriptions].where(instance_id: iid).update(activity_id: nil, timeout_at: nil)
    storage.db[:workflow_instances].where(instance_id: iid).update(status: 'running')
    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('waiting_for_message')

    post_structured('ed.jobs.go', data: {})
    deliver(iid)
    expect(app.get_status(iid)).to eq('completed')
    expect(app.get_result(iid)[:output]).to eq(
      first: { encoding: 'ASCII-8BIT', hex: 'ff00' },
      rows: [{ encoding: 'ASCII-8BIT', hex: '0102' }, { value: nil }]
    )
  end
end
