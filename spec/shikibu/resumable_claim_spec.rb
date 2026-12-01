# frozen_string_literal: true

require 'spec_helper'
require 'timeout'

# SEMANTICS §1: concurrent resumption claims take disjoint batches. The
# running rows of a batch come first (oldest first), then the recurred rows
# (oldest first); on MySQL the one-status claim names idx_instances_claim so
# it reads in that order and locks only the rows it claims.
RSpec.describe 'Resumable workflow claiming' do
  let(:storage) { Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: true) }

  after do
    storage.close
    TestDatabase.cleanup
  end

  def seed_instance(instance_id:, status:, updated_at:, workflow_name: 'claimable', framework: 'ruby', locked_by: nil)
    storage.save_workflow_definition(workflow_name: workflow_name, source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: instance_id, workflow_name: workflow_name, source_hash: 'h',
                            owner_service: 'test', input_data: {}, status: status, framework: framework)
    updates = { updated_at: updated_at }
    if locked_by
      updates.merge!(locked_by: locked_by, locked_at: updated_at, lock_expires_at: updated_at + 300,
                     lock_timeout_seconds: 300)
    end
    storage.db[:workflow_instances].where(instance_id: instance_id).update(updates)
  end

  def ids_of(rows)
    rows.map { |row| row[:instance_id] }
  end

  it 'claims running before recurred, oldest first, up to the limit, and leases the rows' do
    base = Time.utc(2026, 1, 1)
    [
      ['recurred-first', Shikibu::Status::RECURRED, base + 5],
      ['running-second', Shikibu::Status::RUNNING, base + 20],
      ['recurred-second', Shikibu::Status::RECURRED, base + 6],
      ['running-first', Shikibu::Status::RUNNING, base + 10],
      ['running-third', Shikibu::Status::RUNNING, base + 30]
    ].each do |instance_id, status, updated_at|
      seed_instance(instance_id: instance_id, status: status, updated_at: updated_at)
    end

    rows = storage.claim_resumable_workflows(worker_id: 'worker-a#1', limit: 4)

    expect(ids_of(rows)).to eq(%w[running-first running-second running-third recurred-first])
    expect(rows.first.keys).to contain_exactly(:instance_id, :workflow_name, :source_hash)
    ids_of(rows).each do |instance_id|
      expect(storage.get_instance(instance_id)[:locked_by]).to eq('worker-a#1')
    end

    rest = storage.claim_resumable_workflows(worker_id: 'worker-b#1', limit: 4)
    expect(ids_of(rest)).to eq(%w[recurred-second])
    expect(storage.get_instance('recurred-second')[:locked_by]).to eq('worker-b#1')
  end

  it 'does not claim another framework, an unregistered workflow name, or a locked instance' do
    base = Time.utc(2026, 1, 1)
    seed_instance(instance_id: 'go-instance', status: Shikibu::Status::RUNNING, updated_at: base,
                  framework: 'go')
    seed_instance(instance_id: 'other-name', status: Shikibu::Status::RUNNING, updated_at: base + 1,
                  workflow_name: 'other')
    seed_instance(instance_id: 'locked-instance', status: Shikibu::Status::RUNNING, updated_at: base + 2,
                  locked_by: 'holder#1')
    seed_instance(instance_id: 'wanted-instance', status: Shikibu::Status::RUNNING, updated_at: base + 3)

    rows = storage.claim_resumable_workflows(worker_id: 'worker#1', limit: 10, workflow_names: ['claimable'])

    expect(ids_of(rows)).to eq(%w[wanted-instance])
    expect(storage.get_instance('go-instance')[:locked_by]).to be_nil
    expect(storage.get_instance('other-name')[:locked_by]).to be_nil
    expect(storage.get_instance('locked-instance')[:locked_by]).to eq('holder#1')
  end

  def claim_sql_for(host)
    db = Sequel.mock(host: host)
    if host == 'mysql'
      db.server_version = 80_400
      db.instance_variable_set(:@is_mariadb, false)
    end
    mock_storage = Shikibu::Storage::SequelStorage.allocate
    mock_storage.instance_variable_set(:@db, db)
    mock_storage.send(:resumable_claim_dataset, status: Shikibu::Status::RUNNING, limit: 7,
                                                workflow_names: ['wf-a']).sql
  end

  it 'puts the MySQL claim index hint directly after SELECT and nowhere else' do
    mysql_sql = claim_sql_for('mysql')
    expect(mysql_sql).to eq(
      'SELECT /*+ INDEX(workflow_instances idx_instances_claim) */ instance_id, `workflow_name`, `source_hash` ' \
      'FROM `workflow_instances` WHERE ((`status` = \'running\') AND (`locked_by` IS NULL) AND ' \
      '(`framework` = \'ruby\') AND (`workflow_name` IN (\'wf-a\'))) ORDER BY `updated_at` LIMIT 7 ' \
      'FOR UPDATE SKIP LOCKED'
    )

    expect(claim_sql_for('postgres')).not_to include('/*+ INDEX(')
    expect(claim_sql_for('postgres')).to end_with('FOR UPDATE SKIP LOCKED')
    expect(claim_sql_for('sqlite')).not_to include('/*+ INDEX(')
    expect(claim_sql_for('sqlite')).not_to include('FOR UPDATE SKIP LOCKED')
  end

  describe 'on PostgreSQL and MySQL' do
    before do
      skip 'PostgreSQL and MySQL only: SQLite has one writer' if storage.db.database_type == :sqlite
    end

    it 'gives a concurrent claim a disjoint batch while the first claim transaction stays open' do
      base = Time.utc(2026, 1, 1)
      ids = (0...10).map { |index| format('conc-%02d', index) }
      ids.each_with_index do |instance_id, index|
        seed_instance(instance_id: instance_id, status: Shikibu::Status::RUNNING, updated_at: base + index)
      end

      ready = Queue.new
      finish = Queue.new
      thread = Thread.new do
        storage.db.transaction do
          rows = storage.claim_resumable_workflows(worker_id: 'a#1', limit: 2)
          ready << ids_of(rows)
          finish.pop(timeout: 10)
          raise Sequel::Rollback
        end
        :finished
      rescue StandardError => e
        e
      end

      first_batch = nil
      second_batch = nil
      claim_error = nil
      begin
        first_batch = ready.pop(timeout: 10)
        raise 'the open-transaction claim did not signal' if first_batch.nil?

        second_batch = Timeout.timeout(5) do
          ids_of(storage.claim_resumable_workflows(worker_id: 'b#1', limit: 2))
        end
      rescue StandardError => e
        claim_error = e
      ensure
        finish << :finish
        finished = !thread.join(10).nil?
        unless finished
          thread.kill
          thread.join(2)
        end
      end

      raise 'the open-transaction claim did not finish' unless finished

      thread_error = thread.value
      raise thread_error if thread_error.is_a?(StandardError)
      raise claim_error if claim_error

      expect(first_batch).to eq(ids.first(2))
      expect(second_batch).to eq(ids[2, 2])
      expect(second_batch & first_batch).to be_empty
    end
  end
end
