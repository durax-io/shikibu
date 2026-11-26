# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'Actor FS' do
  let(:storage) { Shikibu::Storage::SequelStorage.new('sqlite::memory:', auto_migrate: true) }
  let(:ctx_class) do
    Struct.new(:storage, :instance_id, :replaying, :current_activity_id) do
      def replaying? = self[:replaying]
    end
  end
  let(:ctx) { ctx_class.new(storage, 'actor-a', false, 'act-1') }

  it 'CAS roundtrip at storage level' do
    expect(storage.fs_get('/shared/x')).to be_nil
    storage.fs_put('/shared/x', 'v1', 'wf-1', 0)
    expect { storage.fs_put('/shared/x', 'x', 'wf-1', 0) }.to raise_error(Shikibu::FSConflictError)
    obj = storage.fs_get('/shared/x')
    expect(obj[:data]).to eq 'v1'
    expect(obj[:version]).to eq 1
    expect { storage.fs_put('/shared/x', 'v2', 'wf-1', 9) }.to raise_error(Shikibu::FSConflictError)
    storage.fs_put('/shared/x', 'v2', 'wf-1', 1)
    expect(storage.fs_get('/shared/x')[:version]).to eq 2
    expect { storage.fs_delete('/shared/x', 1) }.to raise_error(Shikibu::FSConflictError)
    storage.fs_delete('/shared/x', 2)
    expect(storage.fs_get('/shared/x')).to be_nil
  end

  it 'rejects ops outside activities and during replay' do
    idle = ctx_class.new(storage, 'actor-a', false, nil)
    expect { Shikibu::FS.write(idle, '/actor/actor-a/f', 'd', 0) }
      .to raise_error(Shikibu::FSOutsideActivityError)
    replay = ctx_class.new(storage, 'actor-a', true, 'act-1')
    expect { Shikibu::FS.read(replay, '/shared/f') }
      .to raise_error(Shikibu::FSOutsideActivityError)
  end

  it 'enforces ownership and shared-space capabilities' do
    other = ctx_class.new(storage, 'actor-b', false, 'act-1')
    Shikibu::FS.write(ctx, '/actor/actor-a/notes', 'n', 0)
    data, ver = Shikibu::FS.read(ctx, '/actor/actor-a/notes')
    expect([data, ver]).to eq ['n', 1]
    expect { Shikibu::FS.write(other, '/actor/actor-a/notes', 'x', 1) }
      .to raise_error(Shikibu::FSForbiddenError)
    expect { Shikibu::FS.read(other, '/actor/actor-a/notes') }
      .to raise_error(Shikibu::FSForbiddenError)
    expect { Shikibu::FS.write(ctx, '/shared/doc', 's', 0) }
      .to raise_error(Shikibu::FSForbiddenError)
    storage.save_workflow_definition(workflow_name: 'wf', source_hash: 'wf-hash', source_code: 'def execute; end')
    storage.create_instance(
      instance_id: 'actor-a', workflow_name: 'wf', source_hash: 'wf-hash',
      owner_service: 'test', input_data: {}
    )
    token, = Shikibu::Actors.issue_capability(ctx, 'fs_write', '/shared/')
    Shikibu::FS.write(ctx, '/shared/doc', 's', 0, capability_token: token)
    data, = Shikibu::FS.read(other, '/shared/doc')
    expect(data).to eq 's'
    expect { Shikibu::FS.write(ctx, '/etc/passwd', 'x', 0) }
      .to raise_error(Shikibu::FSForbiddenError)
  end
end

RSpec.describe 'FS.list' do
  let(:storage) { Shikibu::Storage::SequelStorage.new('sqlite::memory:', auto_migrate: true) }
  let(:ctx_class) do
    Struct.new(:storage, :instance_id, :replaying, :current_activity_id) do
      def replaying? = self[:replaying]
    end
  end
  let(:ctx) { ctx_class.new(storage, 'actor-a', false, 'act-1') }
  let(:other) { ctx_class.new(storage, 'actor-b', false, 'act-1') }

  it 'lists metadata under prefix with permission checks' do
    storage.fs_put('/actor/actor-a/x.txt', 'a', 'actor-a', 0)
    storage.fs_put('/actor/actor-a/y.txt', 'b', 'actor-a', 0)
    storage.fs_put('/actor/actor-b/z.txt', 'c', 'actor-b', 0)
    storage.fs_put('/shared/pub/p.txt', 'd', 'actor-a', 0)

    lst = Shikibu::FS.list(ctx, '/actor/actor-a/')
    expect(lst.map { |o| o[:path] }).to eq ['/actor/actor-a/x.txt', '/actor/actor-a/y.txt']
    expect(lst[0][:version]).to eq 1
    expect(lst[0]).not_to have_key(:data)

    expect(Shikibu::FS.list(ctx, '/shared/').size).to eq 1
    expect { Shikibu::FS.list(ctx, '/actor/actor-b/') }
      .to raise_error(Shikibu::FSForbiddenError)
    expect { Shikibu::FS.list(ctx, '/etc/') }
      .to raise_error(Shikibu::FSForbiddenError)

    # LIKE metachars in prefix are matched literally
    storage.fs_put('/shared/100%/real', 'x', 'actor-a', 0)
    expect(Shikibu::FS.list(ctx, '/shared/100%/').map { |o| o[:path] })
      .to eq ['/shared/100%/real']
  end
end
