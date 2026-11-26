# frozen_string_literal: true

require 'spec_helper'
require 'digest'

RSpec.describe 'Capabilities' do
  let(:storage) do
    Shikibu::Storage::SequelStorage.new('sqlite::memory:', auto_migrate: true)
  end
  let(:hash_of) { ->(s) { Digest::SHA256.hexdigest(s) } }

  it 'grants, checks, and revokes' do
    storage.grant_capability(
      capability_id: 'cap-1', kind: 'channel_pub', target: 'orders',
      secret_hash: hash_of.call('sekret')
    )
    expect(storage.check_capability('channel_pub', 'orders', hash_of.call('sekret'))).to be true
    expect(storage.check_capability('channel_pub', 'orders', hash_of.call('wrong'))).to be false
    expect(storage.check_capability('channel_sub', 'orders', hash_of.call('sekret'))).to be false
    expect(storage.check_capability('channel_pub', 'other', hash_of.call('sekret'))).to be false

    storage.revoke_capability('cap-1')
    expect(storage.check_capability('channel_pub', 'orders', hash_of.call('sekret'))).to be false
    storage.revoke_capability('cap-1') # idempotent
  end

  it 'rejects expired grants' do
    storage.grant_capability(
      capability_id: 'cap-x', kind: 'channel_pub', target: 'orders',
      secret_hash: hash_of.call('s2'), expires_at: Time.now.utc - 3600
    )
    expect(storage.check_capability('channel_pub', 'orders', hash_of.call('s2'))).to be false
  end

  it 'issues and verifies tokens via the public API' do
    storage.save_workflow_definition(
      workflow_name: 'wf', source_hash: 'wf-hash', source_code: 'def execute; end'
    )
    storage.create_instance(
      instance_id: 'cap-wf-1', workflow_name: 'wf', source_hash: 'wf-hash',
      owner_service: 'test', input_data: {}
    )
    ctx = Struct.new(:storage, :instance_id).new(storage, 'cap-wf-1')
    token, cap_id = Shikibu::Actors.issue_capability(ctx, 'channel_pub', 'orders')
    expect(cap_id).to start_with('cap-')
    kind, target, secret = token.split(':').last(3)
    expect(kind).to eq('channel_pub')
    expect(target).to eq('orders')
    expect(Shikibu::Actors.check_capability(ctx, 'channel_pub', 'orders', token)).to be true
    expect(Shikibu::Actors.check_capability(ctx, 'channel_pub', 'orders', secret)).to be true
    expect(Shikibu::Actors.check_capability(ctx, 'channel_pub', 'orders', 'bogus')).to be false
    expect { Shikibu::Actors.issue_capability(ctx, 'root', 'everything') }
      .to raise_error(ArgumentError, /unknown capability kind/)
  end
end
