# frozen_string_literal: true

# Epoch-fencing regression: a lock-holder identity is "worker_id#epoch".
# Once a new holder owns the lock, writes under the old identity are rejected.

RSpec.describe 'Epoch fencing' do
  let(:storage) { Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: true) }

  let(:iid) { "wf-#{SecureRandom.hex(6)}" }
  let(:other_iid) { "wf-#{SecureRandom.hex(6)}" }

  after do
    storage.close
    TestDatabase.cleanup
  end

  before do
    storage.save_workflow_definition(
      workflow_name: 'wf', source_hash: 'h1', source_code: 'def execute; end'
    )
    storage.create_instance(
      instance_id: iid, workflow_name: 'wf', source_hash: 'h1',
      owner_service: 'test', input_data: {}
    )
  end

  def identity(worker = 'worker-A')
    "#{worker}##{SecureRandom.hex(8)}"
  end

  it 'rejects status writes from a stale epoch' do
    epoch_a = identity('worker-A')
    epoch_b = identity('worker-B')

    expect(storage.try_acquire_lock(iid, epoch_a)).to be true
    storage.release_lock(iid, epoch_a)
    expect(storage.try_acquire_lock(iid, epoch_b)).to be true

    expect { storage.update_instance_status(iid, Shikibu::Status::FAILED, lock_id: epoch_a) }
      .to raise_error(Shikibu::LockLostError)
    expect { storage.update_instance_status(iid, Shikibu::Status::RUNNING, lock_id: epoch_b) }
      .not_to raise_error
  end

  it 'rejects history appends from a stale epoch' do
    epoch_a = identity('worker-A')
    expect(storage.try_acquire_lock(iid, epoch_a)).to be true
    storage.release_lock(iid, epoch_a)
    expect(storage.try_acquire_lock(iid, identity('worker-B'))).to be true

    expect do
      storage.append_history(instance_id: iid, activity_id: 'a:1',
                             event_type: 'ActivityCompleted', event_data: { r: 1 },
                             lock_id: epoch_a)
    end.to raise_error(Shikibu::LockLostError)
  end

  it 'treats re-acquisition by the same worker as a new holder' do
    epoch_one = identity('worker-A')
    epoch_two = identity('worker-A')

    expect(storage.try_acquire_lock(iid, epoch_one)).to be true
    storage.release_lock(iid, epoch_one)
    expect(storage.try_acquire_lock(iid, epoch_two)).to be true

    expect { storage.update_instance_status(iid, 'failed', lock_id: epoch_one) }
      .to raise_error(Shikibu::LockLostError)
  end

  it 'claim_resumable_workflows claims and locks atomically' do
    storage.update_instance_status(iid, 'running')
    storage.create_instance(instance_id: other_iid, workflow_name: 'wf', source_hash: 'h1', owner_service: 'test',
                            input_data: {})
    storage.update_instance_status(other_iid, 'running')

    epoch = identity('worker-A')
    claimed = storage.claim_resumable_workflows(worker_id: epoch, limit: 10)
    expect(claimed.map { |r| r[:instance_id] }).to contain_exactly(iid, other_iid)

    # Already locked under our epoch — a second claimer gets nothing
    expect(storage.claim_resumable_workflows(worker_id: identity('worker-B'), limit: 10)).to eq([])

    storage.release_lock(iid, epoch)
    claimed2 = storage.claim_resumable_workflows(worker_id: identity('worker-B'), limit: 10)
    expect(claimed2.map { |r| r[:instance_id] }).to eq([iid])
  end
end
