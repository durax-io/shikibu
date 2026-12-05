# frozen_string_literal: true

class ExclusiveEchoWorkflow < Shikibu::Workflow
  workflow_name 'exclusive_echo'

  def execute
    activity(:echo, retry_policy: Shikibu::RetryPolicy.none) { 'echo-done' }
    { done: true }
  end
end

RSpec.describe 'exclusive_worker_id' do
  before { Shikibu.clear_registry! }

  after do
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def wait_until(timeout: 3, interval: 0.02)
    deadline = Time.now + timeout
    until yield
      raise 'timed out waiting for condition' if Time.now > deadline

      sleep interval
    end
  end

  def seed_locked_instance(instance_id, holder)
    storage = Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: true)
    begin
      storage.save_workflow_definition(workflow_name: ExclusiveEchoWorkflow.workflow_name,
                                       source_hash: ExclusiveEchoWorkflow.source_hash,
                                       source_code: ExclusiveEchoWorkflow.source_code)
      storage.create_instance(instance_id: instance_id, workflow_name: ExclusiveEchoWorkflow.workflow_name,
                              source_hash: ExclusiveEchoWorkflow.source_hash, owner_service: 'test', input_data: {})
      raise 'instance lock not acquired' unless storage.try_acquire_lock(instance_id, holder, timeout: 3600)
    ensure
      storage.close
    end
  end

  def seed_leader_lock(holder)
    storage = Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: true)
    begin
      raise 'leader lock not acquired' unless storage.try_acquire_system_lock('shikibu_leader', holder, timeout: 3600)
    ensure
      storage.close
    end
  end

  def new_app(exclusive_worker_id: nil)
    kwargs = {
      database_url: TestDatabase.url,
      service_name: 'exclusive-test',
      auto_migrate: true,
      workflow_poll_interval: 0.02,
      message_check_interval: 0.02,
      timer_check_interval: 0.02,
      stale_lock_interval: 0.02
    }
    kwargs[:exclusive_worker_id] = exclusive_worker_id if exclusive_worker_id
    Shikibu::App.new(**kwargs).tap { |app| app.register(ExclusiveEchoWorkflow) }
  end

  it 'takes back instance and leader locks of the same exclusive id at start' do
    first_identity = "m1##{SecureRandom.hex(8)}"
    leader_identity = "m1##{SecureRandom.hex(8)}"
    seed_locked_instance('exclusive-instance', first_identity)
    seed_leader_lock(leader_identity)

    app = new_app(exclusive_worker_id: 'm1')
    begin
      expect(app.worker_id).to eq('m1')
      app.start

      wait_until(timeout: 5) { app.get_status('exclusive-instance') == Shikibu::Status::COMPLETED }
      wait_until(timeout: 5) { app.worker.leader? }
      expect(app.get_result('exclusive-instance')[:output]).to eq(done: true)
    ensure
      app.shutdown
    end

    second_identity = "m1##{SecureRandom.hex(8)}"
    second_leader_identity = "m1##{SecureRandom.hex(8)}"
    seed_locked_instance('plain-instance', second_identity)
    seed_leader_lock(second_leader_identity)

    plain_app = new_app
    begin
      plain_app.start
      sleep 0.4

      row = plain_app.storage.get_instance('plain-instance')
      expect(row[:status]).to eq(Shikibu::Status::RUNNING)
      expect(row[:locked_by]).to eq(second_identity)
      expect(plain_app.worker.leader?).to be(false)
    ensure
      plain_app.shutdown
    end
  end

  it 'rejects an empty exclusive worker id or one containing a hash' do
    ['', 'bad#id'].each do |worker_id|
      app = nil
      begin
        expect do
          app = new_app(exclusive_worker_id: worker_id)
        end.to raise_error(ArgumentError, /exclusive_worker_id (cannot be empty|must not contain '#')/)
      ensure
        app&.shutdown
      end
    end
  end

  it 'holds the leader lock under a per-process worker_id-prefixed identity' do
    app = new_app
    begin
      app.start
      wait_until(timeout: 5) { app.worker.leader? }

      row = app.storage.db[:system_locks].where(lock_name: 'shikibu_leader').first
      expect(row).not_to be_nil
      expect(row[:locked_by]).to match(/\A#{Regexp.escape(app.worker_id)}#[0-9a-f]{16}\z/)
    ensure
      app.shutdown
    end
  end
end
