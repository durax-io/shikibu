# frozen_string_literal: true

require 'spec_helper'
require 'digest'

class ExternalDirectWorkflow < Shikibu::Workflow
  workflow_name 'external_direct_wf'

  def execute
    subscribe 'approval', mode: :direct
    message = receive('approval', mode: :direct)
    data = message.data
    data = data.bytes if data.is_a?(String) && data.encoding == Encoding::BINARY
    { data: data }
  end
end

class ExternalWaitEventWorkflow < Shikibu::Workflow
  workflow_name 'external_wait_event_wf'

  def execute
    event = wait_event('approval-event')
    { data: event.data }
  end
end

class ExternalBroadcastWorkflow < Shikibu::Workflow
  workflow_name 'external_broadcast_wf'

  def execute
    subscribe 'news-external', mode: :broadcast
    { data: receive('news-external').data }
  end
end

class ExternalMailboxWorkflow < Shikibu::Workflow
  workflow_name 'external_mailbox_wf'

  def execute
    wait_event('gate.external')
    subscribe 'approval', mode: :direct
    { data: receive('approval', mode: :direct).data }
  end
end

class ExternalCompetingWorkflow < Shikibu::Workflow
  workflow_name 'external_competing_wf'

  def execute
    subscribe 'jobs-external', mode: :competing
    { data: receive('jobs-external').data }
  end
end

RSpec.describe 'Messages from outside workflows' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'external-test', auto_migrate: true) }
  let(:storage) { app.storage }

  before do
    Shikibu.clear_registry!
    [ExternalDirectWorkflow, ExternalWaitEventWorkflow, ExternalBroadcastWorkflow,
     ExternalCompetingWorkflow, ExternalMailboxWorkflow].each { |workflow| app.register(workflow) }
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def plain_instance(instance_id, status: 'running')
    storage.save_workflow_definition(workflow_name: 'external_plain', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: instance_id, workflow_name: 'external_plain', source_hash: 'h',
                            owner_service: 'test', input_data: {})
    storage.update_instance_status(instance_id, status) unless status == 'running'
  end

  it 'sends JSON data to a waiting instance direct channel' do
    iid = app.start_workflow(ExternalDirectWorkflow, instance_id: 'external-direct')
    expect(app.get_status(iid)).to eq('waiting_for_message')

    message_id = app.send_to_workflow(iid, 'approval', { approved: true, note: 'lgtm' }, metadata: { caller: 'test' })
    expect(message_id).to be_a(String)
    # A waiting direct consumer claims and consumes the stored message as
    # part of delivery; the receive outcome is in history instead.
    expect(storage.channel_messages_after("approval:#{iid}", 0)).to be_empty
    received = storage.get_history(iid).find { |event| event[:event_type] == 'ChannelMessageReceived' }
    expect(received[:data][:data]).to eq({ approved: true, note: 'lgtm' })
    expect(received[:data][:metadata][:caller]).to eq('test')

    app.resume_workflow(iid)
    expect(app.get_result(iid)[:output]).to eq({ data: { approved: true, note: 'lgtm' } })
  end

  it 'sends bytes as a binary channel message' do
    iid = app.start_workflow(ExternalDirectWorkflow, instance_id: 'external-bytes')
    bytes = [255, 0, 97].pack('C*')
    app.send_to_workflow(iid, 'approval', bytes)
    received = storage.get_history(iid).find { |event| event[:event_type] == 'ChannelMessageReceived' }
    expect(received[:data][:data_type]).to eq('binary')
    expect(received[:data][:data].to_s.unpack1('m0')).to eq(bytes)

    app.resume_workflow(iid)
    expect(app.get_result(iid)[:output]).to eq({ data: [255, 0, 97] })
  end

  it 'reaches wait_event through the instance direct channel' do
    iid = app.start_workflow(ExternalWaitEventWorkflow, instance_id: 'external-event')
    expect(app.get_status(iid)).to eq('waiting_for_message')

    app.send_to_workflow(iid, 'approval-event', { ok: true })
    app.resume_workflow(iid)
    expect(app.get_result(iid)[:output]).to eq({ data: { ok: true } })
  end

  it 'a direct channel is a mailbox before the subscription' do
    iid = app.start_workflow(ExternalMailboxWorkflow, instance_id: 'external-mailbox')
    expect(app.get_status(iid)).to eq('waiting_for_message')

    # The workflow subscribes to approval only after the gate event, but the
    # direct channel keeps the message sent now.
    app.send_to_workflow(iid, 'approval', 'sent early')
    app.send_to_workflow(iid, 'gate.external', 'open')
    app.resume_workflow(iid)
    expect(app.get_result(iid)[:output]).to eq({ data: 'sent early' })
  end

  it 'publishes to every broadcast subscriber' do
    first = app.start_workflow(ExternalBroadcastWorkflow, instance_id: 'external-bc-1')
    second = app.start_workflow(ExternalBroadcastWorkflow, instance_id: 'external-bc-2')
    app.publish_to_channel('news-external', 'hello all')

    [first, second].each do |iid|
      app.resume_workflow(iid)
      expect(app.get_result(iid)[:output]).to eq({ data: 'hello all' })
    end
  end

  it 'publishes to exactly one competing subscriber' do
    first = app.start_workflow(ExternalCompetingWorkflow, instance_id: 'external-comp-1')
    second = app.start_workflow(ExternalCompetingWorkflow, instance_id: 'external-comp-2')
    app.publish_to_channel('jobs-external', 'job-1')

    statuses = [app.get_status(first), app.get_status(second)]
    expect(statuses.count('running')).to eq(1)
    expect(statuses.count('waiting_for_message')).to eq(1)
    delivered = [first, second].find { |iid| app.get_status(iid) == 'running' }
    app.resume_workflow(delivered)
    expect(app.get_result(delivered)[:output]).to eq({ data: 'job-1' })
  end

  it 'refuses unknown and terminal targets and stores nothing' do
    plain_instance('external-completed', status: 'completed')
    plain_instance('external-failed', status: 'failed')
    plain_instance('external-cancelled', status: 'cancelled')

    expect { app.send_to_workflow('missing-external', 'approval', 'x') }
      .to raise_error(Shikibu::WorkflowNotFoundError)
    expect { app.send_to_workflow('external-completed', 'approval', 'x') }
      .to raise_error(Shikibu::WorkflowAlreadyCompletedError)
    expect { app.send_to_workflow('external-failed', 'approval', 'x') }
      .to raise_error(Shikibu::WorkflowAlreadyFailedError)
    expect { app.send_to_workflow('external-cancelled', 'approval', 'x') }
      .to raise_error(Shikibu::WorkflowAlreadyCancelledError)

    expect(storage.channel_messages_after('approval:missing-external', 0)).to be_empty
    expect(storage.channel_messages_after('approval:external-completed', 0)).to be_empty
    expect(storage.channel_messages_after('approval:external-failed', 0)).to be_empty
    expect(storage.channel_messages_after('approval:external-cancelled', 0)).to be_empty
  end

  it 'validates arguments before storing anything' do
    plain_instance('external-valid-target')
    expect { app.send_to_workflow('external-valid-target', '', 'x') }.to raise_error(Shikibu::InvalidArgumentError)
    expect { app.send_to_workflow('', 'approval', 'x') }.to raise_error(Shikibu::InvalidArgumentError)
    expect { app.publish_to_channel('', 'x') }.to raise_error(Shikibu::InvalidArgumentError)
    cyclic = []
    cyclic << cyclic
    expect { app.publish_to_channel('bad-data', cyclic) }.to raise_error(Shikibu::InvalidArgumentError)

    expect(storage.channel_messages_after(':external-valid-target', 0)).to be_empty
    expect(storage.channel_messages_after('approval:', 0)).to be_empty
    expect(storage.channel_messages_after('', 0)).to be_empty
    expect(storage.channel_messages_after('bad-data', 0)).to be_empty
  end

  it 'enforces a sealed channel and accepts a valid capability token' do
    secret = 'external-secret'
    storage.grant_capability(capability_id: 'cap-external', kind: 'channel_pub', target: 'sealed-external',
                             secret_hash: Digest::SHA256.hexdigest(secret))

    expect { app.publish_to_channel('sealed-external', 'secret') }.to raise_error(Shikibu::ChannelPermissionError)
    expect(storage.channel_messages_after('sealed-external', 0)).to be_empty

    app.publish_to_channel('sealed-external', 'secret', capability_token: secret)
    expect(storage.channel_messages_after('sealed-external', 0).length).to eq(1)
  end

  it 'joins the caller transaction and wakes only after commit' do
    iid = app.start_workflow(ExternalDirectWorkflow, instance_id: 'external-tx')
    storage.transaction do
      app.send_to_workflow(iid, 'approval', 'rolled back')
      raise Sequel::Rollback
    end
    expect(storage.channel_messages_after("approval:#{iid}", 0)).to be_empty
    expect(app.get_status(iid)).to eq('waiting_for_message')

    storage.transaction do
      app.send_to_workflow(iid, 'approval', 'committed')
    end
    # Committing the transaction ran the wake; delivery consumed the direct message.
    expect(storage.channel_messages_after("approval:#{iid}", 0)).to be_empty
    expect(app.get_status(iid)).to eq('running')
    app.resume_workflow(iid)
    expect(app.get_result(iid)[:output]).to eq({ data: 'committed' })
  end
end
