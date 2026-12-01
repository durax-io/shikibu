# frozen_string_literal: true

require 'spec_helper'

class RgLeaseSleeper < Shikibu::Workflow
  workflow_name 'rg_lease_sleeper'

  def execute
    sleep 1
    { woke: true }
  end
end

class RgResumableBlocker < Shikibu::Workflow
  workflow_name 'rg_resumable_blocker'

  class << self
    attr_accessor :started, :release
  end

  def execute
    self.class.started << ctx.instance_id
    self.class.release.pop
    { done: true }
  end
end

# Leases, claims and the stale sweep must agree on UTC regardless of the
# host time zone, and a worker must resume an instance under the lock
# identity it claimed it with.
RSpec.describe 'Resume under claimed lease' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'lease-test', auto_migrate: true) }
  let(:storage) { app.storage }

  before do
    Shikibu.clear_registry!
    RgResumableBlocker.started = Queue.new
    RgResumableBlocker.release = Queue.new
    app.register(RgLeaseSleeper)
    app.register(RgResumableBlocker)
  end

  after do
    10.times { RgResumableBlocker.release << true }
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def expire_timer(iid)
    storage.append_history(instance_id: iid, activity_id: 'timer:1',
                           event_type: Shikibu::EventType::TIMER_EXPIRED, event_data: {})
    storage.remove_timer(instance_id: iid, timer_id: 'timer:1')
    storage.update_instance_status(iid, Shikibu::Status::RUNNING)
  end

  def lease_within?(iid, min_s, max_s)
    now = Time.now.utc
    storage.db[:workflow_instances]
           .where(instance_id: iid)
           .where { (lock_expires_at > now + min_s) & (lock_expires_at < now + max_s) }
           .one?
  end

  it 'resumes a claimed instance under the claim lock identity' do
    iid = app.start_workflow(RgLeaseSleeper)
    expire_timer(iid)

    lock_id = "worker-x##{SecureRandom.hex(8)}"
    claimed = storage.claim_resumable_workflows(worker_id: lock_id, limit: 10)
    expect(claimed.map { |r| r[:instance_id] }).to include(iid)

    app.resume_workflow(iid, lock_id: lock_id)
    expect(app.get_status(iid)).to eq('completed')
    expect(storage.get_instance(iid)[:locked_by]).to be_nil
  end

  it 'does not run a claimed instance whose lease another worker took over' do
    iid = app.start_workflow(RgLeaseSleeper)
    expire_timer(iid)
    lock_id = "worker-x##{SecureRandom.hex(8)}"
    storage.claim_resumable_workflows(worker_id: lock_id, limit: 10)
    storage.db[:workflow_instances].where(instance_id: iid).update(locked_by: 'worker-y#e2')

    expect { app.resume_workflow(iid, lock_id: lock_id) }.to raise_error(Shikibu::LockNotAcquiredError)
    expect(app.get_status(iid)).to eq('running')
    expect(storage.get_instance(iid)[:locked_by]).to eq('worker-y#e2')
  end

  it 'worker resumption loop completes a claimed instance promptly' do
    iid = app.start_workflow(RgLeaseSleeper)
    expire_timer(iid)
    app.start

    deadline = Time.now + 10
    sleep 0.2 while app.get_status(iid) != 'completed' && Time.now < deadline
    expect(app.get_status(iid)).to eq('completed')
  end

  it 'leases only the resumable instance the worker is running' do
    ids = %w[blocked-a blocked-b blocked-c]
    ids.each { |iid| app.create_workflow(RgResumableBlocker, instance_id: iid) }

    app.start
    first = RgResumableBlocker.started.pop(timeout: 5)
    raise 'the first resumed run did not start' unless first

    unstarted = ids - [first]
    expect(unstarted.map { |iid| storage.get_instance(iid)[:locked_by] }).to all(be_nil)

    ids.length.times { RgResumableBlocker.release << true }
    deadline = Time.now + 10
    sleep 0.1 while ids.any? { |iid| app.get_status(iid) != 'completed' } && Time.now < deadline
    expect(ids.map { |iid| app.get_status(iid) }).to eq(%w[completed completed completed])
  end

  it 'stamps every lease in UTC and a fresh claim cannot be stolen' do
    iid = app.start_workflow(RgLeaseSleeper)
    expire_timer(iid)

    claim = "worker-a##{SecureRandom.hex(8)}"
    storage.claim_resumable_workflows(worker_id: claim, limit: 10)
    expect(lease_within?(iid, 200, 400)).to be true
    expect(storage.try_acquire_lock(iid, "worker-b##{SecureRandom.hex(8)}")).to be false

    storage.release_lock(iid, claim)
    holder = "worker-c##{SecureRandom.hex(8)}"
    expect(storage.try_acquire_lock(iid, holder, timeout: 300)).to be true
    expect(lease_within?(iid, 200, 400)).to be true
    expect(storage.refresh_lock(iid, holder, timeout: 600)).to be true
    expect(lease_within?(iid, 500, 700)).to be true
    expect(storage.lock_held_by?(iid, holder)).to be true
    expect(storage.find_stale_locked_workflows(stale_threshold_seconds: 300)).to be_empty
  end

  it 'force-releases a stale lease only for the holder seen by the sweep' do
    iid = app.start_workflow(RgLeaseSleeper)
    expire_timer(iid)
    stale = "worker-dead##{SecureRandom.hex(8)}"
    storage.try_acquire_lock(iid, stale)
    # Another worker re-acquires after the sweep's scan saw the stale holder
    storage.release_lock(iid, stale)
    fresh = "worker-new##{SecureRandom.hex(8)}"
    storage.try_acquire_lock(iid, fresh)

    expect(storage.force_release_lock(iid, stale)).to be false
    expect(storage.get_instance(iid)[:locked_by]).to eq(fresh)
    expect(storage.force_release_lock(iid, fresh)).to be true
    expect(storage.get_instance(iid)[:locked_by]).to be_nil
  end
end
