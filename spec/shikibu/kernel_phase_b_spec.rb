# frozen_string_literal: true

require 'spec_helper'
require 'rack/mock'
require 'openssl'

class PbRevokeOther < Shikibu::Workflow
  workflow_name 'pb_revoke_other'

  def execute(cap_id:, name:)
    refused = %i[revoke_capability unregister_name].to_h do |op|
      arg = op == :revoke_capability ? cap_id : name
      [op, begin
        Shikibu::Actors.public_send(op, ctx, arg)
        'allowed'
      rescue Shikibu::NotOwnerError
        'not_owner'
      end]
    end
    sleep 1
    refused
  end
end

class PbIssue < Shikibu::Workflow
  workflow_name 'pb_issue'

  def execute
    token, cap_id = Shikibu::Actors.issue_capability(ctx, 'channel_pub', 'pb-ch')
    sleep 1
    { token: token, cap_id: cap_id }
  end
end

class PbDirectSubscribe < Shikibu::Workflow
  workflow_name 'pb_direct_subscribe'

  def execute(channel:)
    subscribe channel, mode: :broadcast
    { subscribed: true }
  rescue Shikibu::ChannelPermissionError
    { subscribed: false }
  end
end

class PbPlain < Shikibu::Workflow
  workflow_name 'pb_plain'

  def execute
    {}
  end
end

RSpec.describe 'Phase B kernel rules' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'pb-test', auto_migrate: true) }
  let(:storage) { app.storage }
  let(:history_events) { ->(iid) { storage.db[:workflow_history].where(instance_id: iid).order(:id).all } }

  before do
    Shikibu.clear_registry!
    [PbRevokeOther, PbIssue, PbDirectSubscribe, PbPlain].each { |w| app.register(w) }
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def plain_instance(instance_id)
    storage.save_workflow_definition(workflow_name: 'pb_plain', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: instance_id, workflow_name: 'pb_plain', source_hash: 'h',
                            owner_service: 't', input_data: {})
    ctx_for(instance_id)
  end

  def ctx_for(instance_id)
    Shikibu::WorkflowContext.new(instance_id: instance_id, workflow_name: 'pb_plain', worker_id: 'w',
                                 storage: storage)
  end

  def grant(kind, target, id: nil, secret: 'pb-secret', expires_at: nil, created_at: nil)
    id ||= "cap-pb-#{kind}-#{target}-#{SecureRandom.hex(3)}"
    storage.grant_capability(capability_id: id, kind: kind, target: target,
                             secret_hash: Digest::SHA256.hexdigest(secret), granted_by: 'test',
                             expires_at: expires_at)
    storage.db[:actor_capabilities].where(id: id).update(created_at: created_at) if created_at
    "cap:#{kind}:#{target}:#{secret}"
  end

  def expire_timer(iid)
    storage.append_history(instance_id: iid, activity_id: 'timer:1',
                           event_type: Shikibu::EventType::TIMER_EXPIRED, event_data: {})
    storage.remove_timer(instance_id: iid, timer_id: 'timer:1')
    storage.update_instance_status(iid, Shikibu::Status::RUNNING)
  end

  describe 'S7a expiry does not unseal' do
    it 'keeps an expired only-grant: the channel stays sealed for both tokenless and expired-token publish' do
      ctx = plain_instance('pb-pub')
      token = grant('channel_pub', 'pb-sealed', id: 'cap-only', expires_at: Time.now.utc - 60)

      storage.delete_expired_capabilities
      expect(storage.db[:actor_capabilities].where(id: 'cap-only').count).to eq(1)
      expect { Shikibu::Channels.publish(ctx, 'pb-sealed', { n: 1 }) }
        .to raise_error(Shikibu::ChannelPermissionError)
      expect { Shikibu::Channels.publish(ctx, 'pb-sealed', { n: 1 }, capability_token: token) }
        .to raise_error(Shikibu::ChannelPermissionError)
    end

    it 'deletes an expired grant that has a live sibling' do
      grant('channel_pub', 'pb-sib', id: 'cap-old', expires_at: Time.now.utc - 60)
      grant('channel_pub', 'pb-sib', id: 'cap-live', secret: 'other')

      expect(storage.delete_expired_capabilities).to eq(1)
      expect(storage.db[:actor_capabilities].where(target: 'pb-sib').select_map(:id)).to eq(['cap-live'])
    end

    it 'keeps the newest of several expired grants and drops the older ones' do
      grant('channel_pub', 'pb-new', id: 'cap-a', secret: 'a', expires_at: Time.now.utc - 60,
                                     created_at: Time.now.utc - 300)
      grant('channel_pub', 'pb-new', id: 'cap-b', secret: 'b', expires_at: Time.now.utc - 60,
                                     created_at: Time.now.utc - 100)

      storage.delete_expired_capabilities
      expect(storage.db[:actor_capabilities].where(target: 'pb-new').select_map(:id)).to eq(['cap-b'])
    end

    it 'keeps the larger id when created_at ties' do
      stamp = Time.now.utc - 100
      grant('channel_pub', 'pb-tie', id: 'cap-1', secret: 'a', expires_at: Time.now.utc - 60, created_at: stamp)
      grant('channel_pub', 'pb-tie', id: 'cap-2', secret: 'b', expires_at: Time.now.utc - 60, created_at: stamp)

      storage.delete_expired_capabilities
      expect(storage.db[:actor_capabilities].where(target: 'pb-tie').select_map(:id)).to eq(['cap-2'])
    end

    it 'treats kinds and targets separately' do
      grant('channel_pub', 'pb-k', id: 'cap-pub', expires_at: Time.now.utc - 60)
      grant('channel_sub', 'pb-k', id: 'cap-sub', expires_at: Time.now.utc - 60)
      grant('channel_pub', 'pb-k2', id: 'cap-pub2', expires_at: Time.now.utc - 60)

      expect(storage.delete_expired_capabilities).to eq(0)
    end
  end

  describe 'S7b ownership of revoke and unregister' do
    it 'refuses another instance and leaves the row; the owner succeeds' do
      plain_instance('owner-1')
      storage.grant_capability(capability_id: 'cap-own', kind: 'channel_pub', target: 'pb-own',
                               secret_hash: 'x', granted_by: 'owner-1')
      storage.register_actor_name('pb-name', 'owner-1')

      expect { storage.revoke_own_capability('cap-own', 'intruder') }.to raise_error(Shikibu::NotOwnerError)
      expect { storage.unregister_own_actor_name('pb-name', 'intruder') }.to raise_error(Shikibu::NotOwnerError)
      expect(storage.db[:actor_capabilities].where(id: 'cap-own').count).to eq(1)
      expect(storage.whereis_actor('pb-name')).to eq('owner-1')

      storage.revoke_own_capability('cap-own', 'owner-1')
      storage.unregister_own_actor_name('pb-name', 'owner-1')
      expect(storage.db[:actor_capabilities].where(id: 'cap-own').count).to eq(0)
      expect(storage.whereis_actor('pb-name')).to be_nil
    end

    it 'treats an unknown capability and an unbound name as a no-op' do
      expect { storage.revoke_own_capability('cap-nope', 'x') }.not_to raise_error
      expect { storage.unregister_own_actor_name('pb-unbound', 'x') }.not_to raise_error
    end

    it 'records the refusal with code not_owner and replays it' do
      plain_instance('someone-else')
      storage.grant_capability(capability_id: 'cap-held', kind: 'channel_pub', target: 'pb-held',
                               secret_hash: 'x', granted_by: 'someone-else')
      storage.register_actor_name('pb-held-name', 'someone-else')

      iid = app.start_workflow(PbRevokeOther, cap_id: 'cap-held', name: 'pb-held-name')
      codes = history_events.call(iid).map { |row| row[:event_data].to_s[/not_owner/] }.compact
      expect(codes.size).to eq(2)

      # The recorded refusal is returned even though the grant is now ours
      storage.db[:actor_capabilities].where(id: 'cap-held').update(granted_by: iid)
      expire_timer(iid)
      app.resume_workflow(iid)
      expect(app.get_result(iid)[:output]).to eq({ revoke_capability: 'not_owner', unregister_name: 'not_owner' })
      expect(storage.db[:actor_capabilities].where(id: 'cap-held').count).to eq(1)
      expect(storage.whereis_actor('pb-held-name')).to eq('someone-else')
    end
  end

  describe 'S7c capability key' do
    let(:key) { 'pb-key' }
    let(:keyed_app) do
      Shikibu::App.new(database_url: TestDatabase.url, service_name: 'pb-keyed', auto_migrate: true,
                       capability_key: key)
    end

    before do
      Shikibu.clear_registry!
      keyed_app.register(PbIssue)
    end

    after { keyed_app.shutdown }

    it 'derives the secret by HMAC and keeps it out of history; a replay returns the same token' do
      iid = keyed_app.start_workflow(PbIssue)
      grant_row = keyed_app.storage.db[:actor_capabilities].where(target: 'pb-ch').first
      secret = OpenSSL::HMAC.hexdigest('SHA256', key, grant_row[:id])
      expect(grant_row[:id]).to start_with('cap-')
      expect(grant_row[:secret_hash]).to eq(Digest::SHA256.hexdigest(secret))

      rows = keyed_app.storage.db[:workflow_history].where(instance_id: iid).all
      expect(rows.map { |r| r[:event_data].to_s }.join).not_to include(secret)
      expect(rows.map { |r| r[:event_data].to_s }.join).to include('derived')

      expire_timer_in(keyed_app.storage, iid)
      keyed_app.resume_workflow(iid)
      token = keyed_app.get_result(iid)[:output][:token]
      expect(token).to eq("cap:channel_pub:pb-ch:#{secret}")
      expect(keyed_app.storage.check_capability('channel_pub', 'pb-ch', Digest::SHA256.hexdigest(secret))).to be true
    end

    def expire_timer_in(store, iid)
      store.append_history(instance_id: iid, activity_id: 'timer:1',
                           event_type: Shikibu::EventType::TIMER_EXPIRED, event_data: {})
      store.remove_timer(instance_id: iid, timer_id: 'timer:1')
      store.update_instance_status(iid, Shikibu::Status::RUNNING)
    end
  end

  describe 'S7c key from the environment' do
    around do |example|
      old = ENV.fetch('DURAX_CAPABILITY_KEY', nil)
      ENV['DURAX_CAPABILITY_KEY'] = 'env-key'
      example.run
    ensure
      ENV['DURAX_CAPABILITY_KEY'] = old
    end

    it 'falls back to DURAX_CAPABILITY_KEY and lets the option win' do
      env_app = Shikibu::App.new(database_url: TestDatabase.url, service_name: 'pb-env', auto_migrate: true)
      expect(env_app.capability_key).to eq('env-key')
      opt_app = Shikibu::App.new(database_url: TestDatabase.url, service_name: 'pb-env2', auto_migrate: true,
                                 capability_key: 'opt')
      expect(opt_app.capability_key).to eq('opt')
      [env_app, opt_app].each(&:shutdown)
    end

    it 'ignores an empty variable' do
      ENV['DURAX_CAPABILITY_KEY'] = ''
      expect(Shikibu::App.new(database_url: TestDatabase.url, auto_migrate: true).capability_key).to be_nil
    end
  end

  describe 'S7c without a key' do
    it 'keeps the token in the recorded step as before' do
      iid = app.start_workflow(PbIssue)
      token = storage.db[:workflow_history].where(instance_id: iid).all
                     .map { |r| r[:event_data].to_s }.join[/cap:channel_pub:pb-ch:\h+/]
      expect(token).not_to be_nil
      expire_timer(iid)
      app.resume_workflow(iid)
      expect(app.get_result(iid)[:output][:token]).to eq(token)
    end
  end

  describe 'S7d CloudEvents ingress respects seals' do
    let(:rack) { Rack::MockRequest.new(Shikibu::Middleware::RackApp.new) }

    before { Shikibu.app = app }

    def post_structured(event)
      rack.post('/events', 'CONTENT_TYPE' => 'application/cloudevents+json',
                           input: JSON.generate({ specversion: '1.0', **event }))
    end

    def stored(channel)
      storage.db[:channel_messages].where(channel: channel).all
    end

    it 'refuses a sealed channel without a token and stores nothing' do
      grant('channel_pub', 'pb.sealed')
      res = post_structured(id: '1', source: 's', type: 'pb.sealed', specversion: '1.0', data: { a: 1 })
      expect(res.status).to eq(403)
      body = JSON.parse(res.body)
      expect(body).to include('error_type' => 'Forbidden', 'retryable' => false)
      expect(body['error']).to be_a(String)
      expect(stored('pb.sealed')).to be_empty
    end

    it 'refuses a bad token' do
      grant('channel_pub', 'pb.sealed')
      res = post_structured(id: '1', source: 's', type: 'pb.sealed', data: { a: 1 }, capabilitytoken: 'wrong')
      expect(res.status).to eq(403)
      expect(stored('pb.sealed')).to be_empty
    end

    it 'accepts a valid token and does not store it' do
      token = grant('channel_pub', 'pb.sealed')
      res = post_structured(id: '1', source: 's', type: 'pb.sealed', data: { a: 1 }, capabilitytoken: token)
      expect(res.status).to eq(202)
      rows = stored('pb.sealed')
      expect(rows.size).to eq(1)
      expect(rows.first.to_s).not_to include('capabilitytoken')
      expect(rows.first.to_s).not_to include(token)
    end

    it 'accepts a valid token in the binary-mode header' do
      token = grant('channel_pub', 'pb.sealed')
      res = rack.post('/events', 'CONTENT_TYPE' => 'application/json', 'HTTP_CE_SPECVERSION' => '1.0',
                                 'HTTP_CE_ID' => '1', 'HTTP_CE_SOURCE' => 's', 'HTTP_CE_TYPE' => 'pb.sealed',
                                 'HTTP_CE_CAPABILITYTOKEN' => token, input: '{"a":1}')
      expect(res.status).to eq(202)
      expect(stored('pb.sealed').first.to_s).not_to include(token)
    end

    it 'applies the seal to a targeted event through the instance channel' do
      grant('channel_pub', 'pb.targeted')
      res = post_structured(id: '1', source: 's', type: 'pb.targeted', shikibuinstanceid: 'someone', data: {})
      expect(res.status).to eq(403)
    end

    it 'accepts events on an open channel without a token' do
      res = post_structured(id: '1', source: 's', type: 'pb.open', data: { a: 1 })
      expect(res.status).to eq(202)
      expect(stored('pb.open').size).to eq(1)
    end
  end

  describe 'S8 cursor reads' do
    let(:ctx) { plain_instance('pb-reader') }

    def publish_three
      %w[a b c].map { |n| storage.publish_message(channel: 'pb-cur', data: { n: n }) }
    end

    it 'read_channel_since returns messages after a known cursor, all from nil or empty' do
      ids = publish_three
      expect(Shikibu::Tasks.read_channel_since(ctx, 'pb-cur').size).to eq(3)
      expect(Shikibu::Tasks.read_channel_since(ctx, 'pb-cur', '').size).to eq(3)
      rest = Shikibu::Tasks.read_channel_since(ctx, 'pb-cur', ids[0])
      expect(rest.map { |m| m[:message_id] }).to eq(ids[1..])
    end

    it 'read_channel_since raises cursor-not-found for an unknown, deleted or foreign cursor' do
      ids = publish_three
      other = storage.publish_message(channel: 'pb-other', data: {})
      expect { Shikibu::Tasks.read_channel_since(ctx, 'pb-cur', 'nope') }.to raise_error(Shikibu::CursorNotFoundError)
      expect { Shikibu::Tasks.read_channel_since(ctx, 'pb-cur', other) }.to raise_error(Shikibu::CursorNotFoundError)
      storage.db[:channel_messages].where(message_id: ids[0]).delete
      expect { Shikibu::Tasks.read_channel_since(ctx, 'pb-cur', ids[0]) }.to raise_error(Shikibu::CursorNotFoundError)
    end

    it 'read_channel_after reads by numeric id, works after the cursor message is gone, and 0 reads all' do
      ids = publish_three
      rows = Shikibu::Tasks.read_channel_after(ctx, 'pb-cur', 0)
      expect(rows.map { |m| m[:message_id] }).to eq(ids)
      expect(rows.first).to include(:id, :message_id)
      expect(rows.first[:id]).to be_a(Integer)

      storage.db[:channel_messages].where(message_id: ids[1]).delete
      later = Shikibu::Tasks.read_channel_after(ctx, 'pb-cur', rows[1][:id])
      expect(later.map { |m| m[:message_id] }).to eq([ids[2]])
      expect(storage.channel_messages_after('pb-cur', rows[0][:id]).map { |m| m[:message_id] }).to eq([ids[2]])
    end

    it 'read_channel_after honours channel_sub sealing and rejects a non-integer cursor' do
      publish_three
      token = grant('channel_sub', 'pb-cur')
      expect { Shikibu::Tasks.read_channel_after(ctx, 'pb-cur', 0) }.to raise_error(Shikibu::ChannelPermissionError)
      expect(Shikibu::Tasks.read_channel_after(ctx, 'pb-cur', 0, capability_token: token).size).to eq(3)
      expect { Shikibu::Tasks.read_channel_after(ctx, 'pb-cur', 'x', capability_token: token) }
        .to raise_error(Shikibu::InvalidArgumentError)
    end

    it 'records the refusal as a step outcome' do
      ctx
      locked = Shikibu::WorkflowContext.new(instance_id: 'pb-reader', workflow_name: 'pb_plain', worker_id: 'w',
                                            lock_id: lock_for('pb-reader'), storage: storage)
      expect { Shikibu::Tasks.read_channel_since(locked, 'pb-cur', 'nope') }.to raise_error(Shikibu::CursorNotFoundError)
      row = storage.db[:workflow_history].where(instance_id: 'pb-reader').first
      expect(row[:event_data].to_s).to include('cursor_not_found')
    end
  end

  def lock_for(instance_id)
    lock_id = "pb-worker##{SecureRandom.hex(4)}"
    storage.try_acquire_lock(instance_id, lock_id)
    lock_id
  end

  describe 'K4 direct channels are private' do
    let(:me) { plain_instance('pb-me') }

    before { plain_instance('pb-victim') }

    it 'refuses subscribe, receive, try_receive and cursor reads of another instance\'s direct channel' do
      expect { Shikibu::Channels.subscribe(me, 'jobs:pb-victim') }.to raise_error(Shikibu::ChannelPermissionError)
      expect { Shikibu::Channels.receive(me, 'jobs:pb-victim', timeout: 1) }
        .to raise_error(Shikibu::ChannelPermissionError)
      expect { Shikibu::Channels.try_receive(me, 'jobs:pb-victim') }.to raise_error(Shikibu::ChannelPermissionError)
      expect { Shikibu::Tasks.read_channel_since(me, 'jobs:pb-victim') }
        .to raise_error(Shikibu::ChannelPermissionError)
      expect { Shikibu::Tasks.read_channel_after(me, 'jobs:pb-victim', 0) }
        .to raise_error(Shikibu::ChannelPermissionError)
    end

    it 'allows the caller\'s own direct channel and names whose suffix is not an instance' do
      expect { Shikibu::Channels.subscribe(me, 'jobs:pb-me') }.not_to raise_error
      expect { Shikibu::Channels.try_receive(me, 'jobs:pb-me') }.not_to raise_error
      expect { Shikibu::Channels.subscribe(me, 'jobs:nobody') }.not_to raise_error
      expect { Shikibu::Channels.try_receive(me, 'jobs:nobody') }.not_to raise_error
      expect(Shikibu::Tasks.read_channel_after(me, 'jobs:nobody', 0)).to eq([])
    end

    it 'checks every split point of a colon-bearing instance id' do
      plain_instance('b:c')
      expect { Shikibu::Channels.try_receive(me, 'a:b:c') }.to raise_error(Shikibu::ChannelPermissionError)
      plain_instance('c')
      expect { Shikibu::Channels.try_receive(me, 'a:b:nothing:c') }.to raise_error(Shikibu::ChannelPermissionError)
    end

    it 'still allows sending to another instance\'s direct channel' do
      expect { Shikibu::Channels.send_to(me, 'pb-victim', 'jobs', { n: 1 }) }.not_to raise_error
      expect { Shikibu::Channels.publish(me, 'jobs:pb-victim', { n: 2 }) }.not_to raise_error
      expect(storage.db[:channel_messages].where(channel: 'jobs:pb-victim').count).to eq(2)
    end

    it 'records a refused subscribe from workflow code' do
      iid = app.start_workflow(PbDirectSubscribe, channel: 'jobs:pb-victim')
      expect(app.get_result(iid)[:output]).to eq({ subscribed: false })
      expect(history_events.call(iid).map { |r| r[:event_data].to_s }.join).to include('channel_forbidden')
    end

    it 'records a refused receive from a locked context' do
      me
      locked = Shikibu::WorkflowContext.new(instance_id: 'pb-me', workflow_name: 'pb_plain', worker_id: 'w',
                                            lock_id: lock_for('pb-me'), storage: storage)
      expect { Shikibu::Channels.receive(locked, 'jobs:pb-victim', timeout: 1) }
        .to raise_error(Shikibu::ChannelPermissionError)
      expect(history_events.call('pb-me').map { |r| r[:event_data].to_s }.join).to include('channel_forbidden')
    end
  end

  describe 'K3 claims filter on registered workflows' do
    it 'claims only instances of the given workflow names' do
      %w[wf-a wf-b].each do |name|
        storage.save_workflow_definition(workflow_name: name, source_hash: 'h', source_code: '')
        storage.create_instance(instance_id: "pb-#{name}", workflow_name: name, source_hash: 'h',
                                owner_service: 't', input_data: {})
      end
      lock_id = "pb-worker##{SecureRandom.hex(4)}"

      claimed = storage.claim_resumable_workflows(worker_id: lock_id, limit: 10, workflow_names: ['wf-a'])
      expect(claimed.map { |r| r[:instance_id] }).to eq(['pb-wf-a'])
      expect(storage.get_instance('pb-wf-a')[:locked_by]).to eq(lock_id)
      expect(storage.get_instance('pb-wf-b')[:locked_by]).to be_nil
      expect(storage.claim_resumable_workflows(worker_id: lock_id, limit: 10, workflow_names: [])).to eq([])
    end
  end
end
