# frozen_string_literal: true

require 'spec_helper'
require 'digest'

RSpec.describe 'Blob store' do
  let(:storage) do
    Shikibu::Storage::SequelStorage.new('sqlite::memory:', auto_migrate: true)
  end

  it 'stores and retrieves content-addressed blobs' do
    data = "payload-bytes-\x00\x01-binary".dup.force_encoding('BINARY')
    hash = Digest::SHA256.hexdigest(data)
    storage.put_blob(hash, data, created_by: 'wf-1')
    storage.put_blob(hash, data, created_by: 'wf-1') # idempotent
    expect(storage.get_blob(hash)).to eq data
    expect(storage.get_blob('missing')).to be_nil
  end

  it 'stores/loads payloads via the public API' do
    ctx = Struct.new(:storage, :instance_id).new(storage, 'blob-wf-1')
    ref = Shikibu::Blobs.store_payload(ctx, 'payload-bytes')
    expect(ref).to start_with('blob:sha256:')
    expect(Shikibu::Blobs.load_payload(ctx, ref)).to eq 'payload-bytes'
    expect(Shikibu::Blobs.load_payload(ctx, ref.delete_prefix('blob:sha256:'))).to eq 'payload-bytes'
    expect { Shikibu::Blobs.load_payload(ctx, 'blob:sha256:deadbeef') }
      .to raise_error(KeyError, /blob not found/)
  end
end

RSpec.describe 'Blob stat + expired capability sweep' do
  let(:storage) { Shikibu::Storage::SequelStorage.new('sqlite::memory:', auto_migrate: true) }

  it 'returns blob metadata' do
    storage.put_blob('h1', 'abcd', created_by: 'wf-9')
    info = storage.get_blob_info('h1')
    expect(info[:size_bytes]).to eq 4
    expect(info[:created_by]).to eq 'wf-9'
    expect(storage.get_blob_info('nope')).to be_nil
  end

  it 'sweeps only expired grants' do
    h = ->(s) { Digest::SHA256.hexdigest(s) }
    storage.grant_capability(capability_id: 'c1', kind: 'k', target: 't1',
                             secret_hash: h.call('s1'), expires_at: Time.now.utc - 60)
    # c1 goes only because c1b, a live sibling, supersedes it (an expired only-grant would stay)
    storage.grant_capability(capability_id: 'c1b', kind: 'k', target: 't1',
                             secret_hash: h.call('s1b'), expires_at: Time.now.utc + 60)
    storage.grant_capability(capability_id: 'c2', kind: 'k', target: 't2',
                             secret_hash: h.call('s2'), expires_at: Time.now.utc + 60)
    storage.grant_capability(capability_id: 'c3', kind: 'k', target: 't3',
                             secret_hash: h.call('s3'))
    expect(storage.delete_expired_capabilities).to eq 1
    expect(storage.check_capability('k', 't2', h.call('s2'))).to be true
    expect(storage.check_capability('k', 't3', h.call('s3'))).to be true
  end
end
