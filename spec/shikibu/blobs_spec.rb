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
