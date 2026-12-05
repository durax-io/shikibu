# frozen_string_literal: true

RSpec.describe 'SequelStorage#release_locks_of_worker' do
  let(:storage) { Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: true) }
  let(:hex) { '0123456789abcdef' }

  after do
    storage.close
    TestDatabase.cleanup
  end

  def seed_instance(instance_id, framework: 'ruby')
    storage.save_workflow_definition(workflow_name: 'release-test', source_hash: 'hash', source_code: '')
    storage.create_instance(instance_id: instance_id, workflow_name: 'release-test', source_hash: 'hash',
                            owner_service: 'test', input_data: {}, framework: framework)
  end

  def lock_instance(instance_id, holder, framework: 'ruby')
    seed_instance(instance_id, framework: framework)
    raise "lock not acquired for #{instance_id}" unless storage.try_acquire_lock(instance_id, holder, timeout: 3600)
  end

  def locked_by(instance_id)
    storage.get_instance(instance_id)[:locked_by]
  end

  it 'releases exactly the lock identities belonging to the worker id and the named system lock' do
    normal = "w1##{hex}"
    cancel = "w1#cancel-#{hex}"
    restart = "w1#restart-#{hex}"

    lock_instance('release-normal', normal)
    lock_instance('release-cancel', cancel)
    lock_instance('release-restart', restart)
    lock_instance('keep-go', "w1##{hex}", framework: 'go')
    lock_instance('keep-longer-prefix', "w1x##{hex}")
    lock_instance('keep-extra-sha', "w1#b##{hex}")
    lock_instance('keep-plain', 'w1')
    lock_instance('keep-other-worker', "w2##{hex}")
    lock_instance('keep-case', "W1##{hex}")
    lock_instance('keep-wildcard-worker', "w%_##{hex}")

    raise 'leader lock not acquired' unless storage.try_acquire_system_lock('shikibu_leader', normal, timeout: 3600)
    raise 'other lock not acquired' unless storage.try_acquire_system_lock('other_lock', normal, timeout: 3600)

    released = storage.release_locks_of_worker('w1', system_locks: ['shikibu_leader'])

    expect(released).to eq(3)
    %w[release-normal release-cancel release-restart].each do |instance_id|
      row = storage.get_instance(instance_id)
      expect(row[:locked_by]).to be_nil
      expect(row[:locked_at]).to be_nil
      expect(row[:lock_expires_at]).to be_nil
    end

    expected_holders = {
      'keep-go' => normal,
      'keep-longer-prefix' => "w1x##{hex}",
      'keep-extra-sha' => "w1#b##{hex}",
      'keep-plain' => 'w1',
      'keep-other-worker' => "w2##{hex}",
      'keep-case' => "W1##{hex}",
      'keep-wildcard-worker' => "w%_##{hex}"
    }
    expected_holders.each do |instance_id, holder|
      expect(locked_by(instance_id)).to eq(holder)
    end

    expect(storage.db[:system_locks].where(lock_name: 'shikibu_leader').count).to eq(0)
    expect(storage.db[:system_locks].where(lock_name: 'other_lock').first[:locked_by]).to eq(normal)
  end

  it 'treats percent and underscore in the worker id as literal characters' do
    matching = "w%_##{hex}"
    wrong_but_like_match = "waa##{hex}"
    other = "w%_##{hex.reverse}"

    lock_instance('wildcard-release', matching)
    lock_instance('wildcard-keep-like', wrong_but_like_match)
    lock_instance('wildcard-release-other', other)

    released = storage.release_locks_of_worker('w%_', system_locks: [])

    expect(released).to eq(2)
    expect(locked_by('wildcard-release')).to be_nil
    expect(locked_by('wildcard-release-other')).to be_nil
    expect(locked_by('wildcard-keep-like')).to eq(wrong_but_like_match)
  end
end
