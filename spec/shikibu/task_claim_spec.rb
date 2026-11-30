# frozen_string_literal: true

require 'spec_helper'
require 'concurrent'

# SEMANTICS §4: a claim takes the oldest open task of its channel in
# (created_at, id) order. On PostgreSQL and MySQL the pick locks its row with
# FOR UPDATE SKIP LOCKED in the claimant's transaction, so concurrent claims
# take different tasks; a row whose claim is still open is skipped.
RSpec.describe 'Task claiming' do
  let(:storage) { Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: true) }

  after do
    storage.close
    TestDatabase.cleanup
  end

  def new_storage
    Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: false)
  end

  def insert_task(task_id:, channel:, created_at:)
    storage.db[:actor_tasks].insert(
      id: task_id, channel: channel, data: '{}', state: 'open',
      created_at: created_at, updated_at: created_at
    )
  end

  # Claim in a new storage object, hence on a database connection of this
  # thread's own, inside a transaction that optionally stays open after it.
  def fresh_storage_claim(channel, claimant, barrier: nil, hold: 0)
    thread_storage = new_storage
    thread_storage.transaction do
      barrier&.wait(10)
      task = thread_storage.claim_task(channel, claimant)
      sleep(hold) if hold.positive?
      task
    end
  rescue StandardError => e
    e
  ensure
    thread_storage&.close
  end

  it 'claims open tasks in (created_at, id) order and returns nil once none is left' do
    suffix = SecureRandom.hex(4)
    channel = "tasks:order:#{suffix}"
    base = Time.utc(2026, 1, 1)
    ordered_ids = %W[#{suffix}-first #{suffix}-a #{suffix}-z #{suffix}-later]
    [
      [ordered_ids[2], base + 10],
      [ordered_ids[3], base + 20],
      [ordered_ids[1], base + 10],
      [ordered_ids[0], base]
    ].each do |task_id, created_at|
      insert_task(task_id: task_id, channel: channel, created_at: created_at)
    end

    claimed = ordered_ids.each_index.map do |index|
      storage.claim_task(channel, "wf-order-#{index}")
    end

    expect(claimed.map { |task| task[:id] }).to eq(ordered_ids)
    expect(storage.claim_task(channel, 'wf-order-late')).to be_nil
  end

  it 'rolls back the claim when its task notice cannot be inserted' do
    skip 'SQLite-specific failure injection' unless storage.db.database_type == :sqlite

    suffix = SecureRandom.hex(4)
    channel = "tasks:atomic:#{suffix}"
    task_id = "task-#{suffix}"
    storage.post_task(task_id: task_id, channel: channel, data: '{}')
    storage.db.run(
      'CREATE TRIGGER fail_task_notice BEFORE INSERT ON channel_messages ' \
      "BEGIN SELECT RAISE(FAIL, 'forced notice failure'); END"
    )

    expect { storage.claim_task(channel, 'wf-atomic') }
      .to raise_error(Sequel::DatabaseError, /forced notice failure/)
    row = storage.get_task(task_id)
    expect(row[:state]).to eq('open')
    expect(row[:claimed_by]).to be_nil
    expect(row[:attempts]).to eq(0)
  end

  describe 'on PostgreSQL and MySQL' do
    before do
      skip 'PostgreSQL and MySQL only: SQLite has one writer' if storage.db.database_type == :sqlite
    end

    it 'gives six concurrent claimants six different tasks' do
      suffix = SecureRandom.hex(4)
      channel = "tasks:conc:#{suffix}"
      base = Time.utc(2026, 1, 1)
      (0...10).each do |index|
        insert_task(task_id: format('task-%02d', index), channel: channel, created_at: base)
      end

      claimants = 6
      barrier = Concurrent::CyclicBarrier.new(claimants)
      threads = Array.new(claimants) do |index|
        Thread.new do
          fresh_storage_claim(channel, "claimant-#{index}", barrier: barrier, hold: 0.3)
        end
      end

      expect(threads.map { |thread| thread.join(10) }).to all(be_truthy)
      results = threads.map(&:value)
      expect(results.select { |result| result.is_a?(StandardError) }).to be_empty
      expect(results).to all(be_a(Hash))
      expect(results.map { |task| task[:id] }.uniq.size).to eq(claimants)
      expect(results.map { |task| task[:claimed_by] })
        .to match_array((0...claimants).map { |index| "claimant-#{index}" })
    end

    # Hold task_id in a transaction of a connection of its own, as a claim in
    # progress does before it publishes its notice (with the notice, the claim
    # below would wait for this transaction at the insert lock of the notice
    # channel). Returns the thread and the queue whose first token rolls the
    # transaction back.
    def hold_row(task_id)
      locked = Queue.new
      release = Queue.new
      thread = Thread.new do
        holder = new_storage
        holder.db.transaction do
          holder.db[:actor_tasks].where(id: task_id, state: 'open')
                .update(state: 'claimed', claimed_by: 'holder')
          locked << true
          release.pop
          raise Sequel::Rollback
        end
      ensure
        holder&.close
      end
      raise 'the holder did not lock its task' if locked.pop(timeout: 10).nil?

      [thread, release]
    end

    it 'skips a task that a claim in progress holds instead of waiting for it' do
      suffix = SecureRandom.hex(4)
      channel = "tasks:skip:#{suffix}"
      base = Time.utc(2026, 1, 1)
      task_ids = %W[#{suffix}-1 #{suffix}-2]
      task_ids.each { |task_id| insert_task(task_id: task_id, channel: channel, created_at: base) }

      holder, release = hold_row(task_ids[0])
      contender = Thread.new { fresh_storage_claim(channel, 'contender') }
      # A claim that waited for the held task would still be waiting here.
      finished = contender.join(5)
      release << :rollback
      holder.join(10)
      contender.join(10)

      expect(finished).not_to be_nil, 'the claim waited for the task that a claim in progress holds'
      result = contender.value
      raise result if result.is_a?(StandardError)

      expect(result[:id]).to eq(task_ids[1])
      expect(storage.get_task(task_ids[0])[:state]).to eq('open')
    end
  end
end
