# frozen_string_literal: true

require 'spec_helper'

class InteropRequestWorkflow < Shikibu::Workflow
  workflow_name 'interop_request_wf'

  def execute
    request = receive_request('interop')
    request.respond({ n: request.data[:n] + 1 })
    { done: true }
  end
end

RSpec.describe 'Shared protocol interop' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'interop-test', auto_migrate: true) }
  let(:storage) { app.storage }

  before do
    Shikibu.clear_registry!
    app.register(InteropRequestWorkflow)
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def insert_message(channel:, message_id:, data:, data_type: 'json')
    row = {
      channel: channel,
      message_id: message_id,
      data_type: data_type,
      metadata: nil,
      published_at: Time.now.utc
    }
    if data_type == 'binary'
      row[:data_binary] = Sequel.blob(data)
    else
      row[:data] = data
    end
    storage.db[:channel_messages].insert(row)
  end

  def plain_instance(instance_id)
    storage.save_workflow_definition(workflow_name: 'interop_plain', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: instance_id, workflow_name: 'interop_plain', source_hash: 'h',
                            owner_service: 'test', input_data: {})
  end

  it 'processes a hand-written romancy-shaped request message' do
    iid = app.start_workflow(InteropRequestWorkflow, instance_id: 'interop-request')
    insert_message(channel: "durax.request.interop:#{iid}", message_id: 'romancy-request-row',
                   data: '{"id":"rom-req","data":{"n":2}}')

    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('completed')
    rows = storage.channel_messages_after("durax.reply:#{iid}:rom-req", 0)
    expect(rows.map { |row| row[:data] }).to eq(
      ['{"state":"accepted"}', '{"state":"done","data":{"n":3}}']
    )
  end

  it 'skips malformed hand-written request rows, including non-objects and missing data' do
    iid = app.start_workflow(InteropRequestWorkflow, instance_id: 'interop-malformed')
    channel = "durax.request.interop:#{iid}"
    insert_message(channel: channel, message_id: 'bad-nonobject', data: '[]')
    insert_message(channel: channel, message_id: 'bad-no-data', data: '{"id":"bad-no-data"}')
    insert_message(channel: channel, message_id: 'good', data: '{"id":"good","data":{"n":4}}')

    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('completed')
    expect(storage.channel_messages_after("durax.reply:#{iid}:good", 0).length).to eq(2)
    expect(storage.channel_messages_after("durax.reply:#{iid}:bad-no-data", 0)).to be_empty
  end

  it 'reads hand-written romancy-shaped replies, skips unreadable rows, and honors the first final state' do
    plain_instance('interop-caller')
    reply = 'durax.reply:interop-caller:rom-reply'
    insert_message(channel: reply, message_id: 'binary-row', data: "\xff\x00".b, data_type: 'binary')
    insert_message(channel: reply, message_id: 'malformed-row', data: 'not json')
    insert_message(channel: reply, message_id: 'accepted-row', data: '{"state":"accepted"}')
    insert_message(channel: reply, message_id: 'done-row', data: '{"state":"done","data":{"ok":true}}')
    insert_message(channel: reply, message_id: 'later-row', data: '{"state":"rejected","reason":"later"}')

    expect(app.request('interop-caller', 'interop', { 'n' => 1 }, request_id: 'rom-reply', timeout: 0.5))
      .to eq({ ok: true })
    expect(storage.channel_messages_after('durax.request.interop:interop-caller', 0)).to be_empty
  end

  it 'reads a hand-written value file at the shared actor-FS path' do
    plain_instance('interop-values')
    storage.fs_put('/actor/interop-values/.durax/values/shared-key', '{"shared":true}', 'interop-values', 0)

    expect(app.get_value('interop-values', 'shared-key')).to eq({ shared: true })
  end
end
