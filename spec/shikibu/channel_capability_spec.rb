# frozen_string_literal: true

class CapSealedWorkflow < Shikibu::Workflow
  workflow_name 'cap_sealed_workflow'

  def execute(pub:, sub:)
    subscribe 'cap-wf', mode: :broadcast
    publish('cap-wf', { n: 1 }, capability_token: pub)
    publish('cap-wf', { n: 2 }, capability_token: pub)
    first = receive('cap-wf', capability_token: sub)
    second = try_receive('cap-wf', capability_token: sub)
    send_to('cap-wf-peer', 'cap-wf', { n: 3 }, capability_token: pub)
    { first: first.data, second: second&.data }
  end
end

RSpec.describe 'Channel capability enforcement' do
  let(:storage) { Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: true) }
  let(:instance_id) { 'cap-test-instance' }
  let(:ctx) do
    Shikibu::WorkflowContext.new(
      instance_id: instance_id,
      workflow_name: 'test_workflow',
      worker_id: 'worker-1',
      storage: storage
    )
  end

  before do
    storage.save_workflow_definition(workflow_name: 'test_workflow', source_hash: 'abc123',
                                     source_code: 'def execute; end')
    storage.create_instance(
      instance_id: instance_id,
      workflow_name: 'test_workflow',
      source_hash: 'abc123',
      owner_service: 'test-service',
      input_data: {}
    )
  end

  after do
    storage.close
    TestDatabase.cleanup
  end

  def grant(kind, target, secret: 's3cret')
    storage.grant_capability(
      capability_id: "cap-test-#{kind}-#{target}",
      kind: kind,
      target: target,
      secret_hash: Digest::SHA256.hexdigest(secret),
      granted_by: 'test'
    )
    "cap:#{kind}:#{target}:#{secret}"
  end

  it 'open channel allows anonymous publish' do
    msg_id = Shikibu::Channels.publish(ctx, 'open-ch', { n: 1 })
    expect(msg_id).not_to be_nil
  end

  it 'sealed publish requires a token' do
    token = grant('channel_pub', 'sealed-pub')

    expect { Shikibu::Channels.publish(ctx, 'sealed-pub', { n: 1 }) }
      .to raise_error(Shikibu::ChannelPermissionError, /sealed/)
    expect { Shikibu::Channels.publish(ctx, 'sealed-pub', { n: 1 }, capability_token: 'cap:channel_pub:sealed-pub:wrong') }
      .to raise_error(Shikibu::ChannelPermissionError, /invalid/)

    msg_id = Shikibu::Channels.publish(ctx, 'sealed-pub', { n: 1 }, capability_token: token)
    expect(msg_id).not_to be_nil
  end

  it 'sealed receive requires a token' do
    grant('channel_sub', 'sealed-sub')

    expect { Shikibu::Channels.receive(ctx, 'sealed-sub', timeout: 1) }
      .to raise_error(Shikibu::ChannelPermissionError)
  end

  it 'sealed send_to requires a token for the logical channel' do
    grant('channel_pub', 'sealed-direct')

    expect { Shikibu::Channels.send_to(ctx, 'some-instance', 'sealed-direct', { n: 1 }) }
      .to raise_error(Shikibu::ChannelPermissionError)
  end

  it 'sealing one channel does not affect others' do
    grant('channel_pub', 'other-ch')

    msg_id = Shikibu::Channels.publish(ctx, 'plain-ch', { n: 1 })
    expect(msg_id).not_to be_nil
  end

  it 'a seal also covers the physical names under the channel' do
    pub = grant('channel_pub', 'sealed-l')
    expect { Shikibu::Channels.publish(ctx, 'sealed-l:victim', { n: 1 }) }
      .to raise_error(Shikibu::ChannelPermissionError, /sealed/)
    expect(Shikibu::Channels.publish(ctx, 'sealed-l:victim', { n: 1 }, capability_token: pub)).not_to be_nil
    expect(Shikibu::Channels.publish(ctx, 'sealed-lx', { n: 1 })).not_to be_nil # no ':' boundary

    grant('channel_sub', 'sealed-l')
    expect { Shikibu::Channels.receive(ctx, 'sealed-l:victim', timeout: 1) }
      .to raise_error(Shikibu::ChannelPermissionError)
  end

  it 'revoking the last grant re-opens the channel' do
    grant('channel_pub', 'temp-ch')

    expect { Shikibu::Channels.publish(ctx, 'temp-ch', { n: 1 }) }
      .to raise_error(Shikibu::ChannelPermissionError)

    storage.revoke_capability('cap-test-channel_pub-temp-ch')
    msg_id = Shikibu::Channels.publish(ctx, 'temp-ch', { n: 1 })
    expect(msg_id).not_to be_nil
  end

  it 'workflow code passes tokens through publish, send_to, receive and try_receive' do
    pub = grant('channel_pub', 'cap-wf')
    sub = grant('channel_sub', 'cap-wf')
    Shikibu.clear_registry!
    app = Shikibu::App.new(database_url: TestDatabase.url, service_name: 'cap-wf', auto_migrate: true)
    app.register(CapSealedWorkflow)

    iid = app.start_workflow(CapSealedWorkflow, pub: pub, sub: sub)
    expect(app.get_result(iid)[:output]).to eq({ first: { n: 1 }, second: { n: 2 } })
    expect(storage.db[:channel_messages].where(channel: 'cap-wf:cap-wf-peer').count).to eq(1)
  ensure
    app&.shutdown
    Shikibu.clear_registry!
  end
end
