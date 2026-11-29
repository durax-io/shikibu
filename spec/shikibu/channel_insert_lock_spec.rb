# frozen_string_literal: true

require 'spec_helper'

# SEMANTICS §3: the ids of one channel commit in id order. Every insert into
# channel_messages takes the channel's insert lock in its transaction, before
# the row gets its id, and keeps it until the transaction ends; an insert
# outside a transaction runs in a short transaction of its own. A reader that
# moves a position over a channel then never passes a message that commits
# later. PostgreSQL takes an advisory lock, MySQL the row of the channel in
# channel_publish_locks; SQLite needs none (one connection writes at a time).
# Run on PostgreSQL and MySQL with spec/support/multidb.rb.
RSpec.describe 'Channel insert locks' do
  # How long an insert may run before the test takes it to be waiting for
  # an open transaction
  def blocked_for = 0.3

  let(:storage) { Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: true) }

  before { skip 'PostgreSQL and MySQL only: SQLite has one writer' if storage.db.database_type == :sqlite }

  after do
    storage.close
    TestDatabase.cleanup
  end

  def create(instance_id)
    storage.save_workflow_definition(workflow_name: 'cl_plain', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: instance_id, workflow_name: 'cl_plain', source_hash: 'h',
                            owner_service: 't', input_data: {})
    instance_id
  end

  def plain_ctx(instance_id)
    Shikibu::WorkflowContext.new(instance_id: instance_id, workflow_name: 'cl_plain', worker_id: 'w',
                                 storage: storage)
  end

  # Run block on a thread of its own; the thread's value is the block's
  # value, or the error it raised
  def concurrently(&block)
    Thread.new do
      block.call
    rescue StandardError => e
      e
    end
  end

  # A transaction on a thread of its own that runs insert and then stays
  # open until the returned proc is called, which commits it
  def open_transaction(&insert)
    inserted = Queue.new
    commit = Queue.new
    thread = concurrently do
      storage.transaction do
        insert.call
        inserted << :inserted
        commit.pop
      end
    end
    raise "the open transaction failed: #{thread.value.inspect}" unless inserted.pop(timeout: 10)

    lambda do
      commit << :commit
      value = thread.value
      raise value if value.is_a?(StandardError)
    end
  end

  # Inserts that take the insert lock, and plain inserts that take none, as
  # every insert did before the lock
  def locked_insert(channel, text)
    storage.publish_message(channel: channel, data: text)
  end

  def plain_insert(channel, text)
    storage.db[:channel_messages].insert(channel: channel, message_id: SecureRandom.uuid, data_type: 'json',
                                         data: JSON.generate(text), published_at: Time.now.utc)
  end

  # Take the messages pending for ctx on channel, as its receive does
  def take_all(ctx, channel, mode)
    taken = []
    while (message = Shikibu::Channels.try_receive(ctx, channel, mode: mode))
      taken << message.data
    end
    taken
  end

  # The kernel's readers of a channel. Each sets itself up on a channel
  # named after base and returns the channel and a poll, which takes what the
  # reader can take now and returns the data of the messages it took, in
  # order.
  def broadcast_receive(base)
    ctx = plain_ctx(create("#{base}-sub"))
    Shikibu::Channels.subscribe(ctx, base, mode: :broadcast)
    [base, -> { take_all(ctx, base, :broadcast) }]
  end

  # The instance waits in receive, and a poll is the wake that a publish
  # makes; the woken run takes what else is pending and waits again.
  def delivery_to_a_waiter(base)
    iid = create("#{base}-waiter")
    Shikibu::Channels.subscribe(plain_ctx(iid), base, mode: :broadcast)
    waits = 0
    wait = lambda do
      holder = "run##{SecureRandom.hex(8)}"
      raise 'lock not acquired' unless storage.try_acquire_lock(iid, holder)

      waits += 1
      registered = storage.register_channel_wait(instance_id: iid, worker_id: holder, channel: base,
                                                 mode: 'broadcast', activity_id: "receive:#{base}:#{waits}")
      raise 'a message was pending at the registration' unless registered
    end
    wait.call
    poll = lambda do
      taken = []
      while (delivered = storage.deliver_channel_message(instance_id: iid, channel: base, worker_id: 'waker'))
        record = storage.get_history(iid).find { |e| e[:activity_id] == delivered[:activity_id] }
        taken << record[:data][:data]
        taken.concat(take_all(plain_ctx(iid), base, :broadcast))
        wait.call
      end
      taken
    end
    [base, poll]
  end

  # It subscribes at its first poll, in the middle of the race: its cursor
  # starts at the channel's MAX(id).
  def subscription_start(base)
    ctx = plain_ctx(create("#{base}-late"))
    subscribed = false
    poll = lambda do
      Shikibu::Channels.subscribe(ctx, base, mode: :broadcast) unless subscribed
      subscribed = true
      take_all(ctx, base, :broadcast)
    end
    [base, poll]
  end

  # It reads by row id, as a read_channel_after caller does, keeping the id
  # of the last message it read.
  def read_after_id(base)
    last = 0
    poll = lambda do
      storage.channel_messages_after(base, last).map do |row|
        last = row[:id]
        JSON.parse(row[:data])
      end
    end
    [base, poll]
  end

  # Claims, not a position: nothing is lost, without the lock in commit order
  def competing_receive(base)
    ctx = plain_ctx(create("#{base}-worker"))
    Shikibu::Channels.subscribe(ctx, base, mode: :competing)
    [base, -> { take_all(ctx, base, :competing) }]
  end

  # The reader, and what it takes when the inserts take no lock
  readers = {
    broadcast_receive: %w[b],
    delivery_to_a_waiter: %w[b],
    # It subscribes after B's commit, A's message commits after that, and
    # its cursor starts past it
    subscription_start: [],
    read_after_id: %w[b],
    competing_receive: %w[b a]
  }

  # Transaction A inserts "a" and stays open; B inserts "b" and commits. The
  # reader polls once while A is open (after B's commit, unless B waits for
  # A) and once after both committed. Returns what the reader took and
  # whether B waited for A.
  def late_commit(reader, base, &insert)
    channel, poll = send(reader, base)
    commit_a = open_transaction { insert.call(channel, 'a') }
    b = concurrently { storage.transaction { insert.call(channel, 'b') } }
    b_waited = b.join(blocked_for).nil?
    taken = poll.call
    commit_a.call
    raise 'B still waits after A committed' unless b.join(10)
    raise b.value if b.value.is_a?(StandardError)

    [taken + poll.call, b_waited]
  end

  readers.each_with_index do |(reader, unlocked), index|
    it "keeps the ids of a channel in commit order for a #{reader.to_s.tr('_', ' ')}" do
      taken, b_waited = late_commit(reader, "late-#{index}") { |channel, text| locked_insert(channel, text) }
      expect(taken).to eq(%w[a b])
      expect(b_waited).to be(true), 'B inserted into the channel while A, which inserted into it first, was open'
    end

    # The same race with inserts that take no lock: every reader that keeps a
    # position loses a. A competing reader keeps none and loses nothing.
    it "loses a message to a #{reader.to_s.tr('_', ' ')} without the lock (control)" do
      taken, b_waited = late_commit(reader, "plain-#{index}") { |channel, text| plain_insert(channel, text) }
      expect(b_waited).to be(false)
      expect(taken).to eq(unlocked)
    end
  end

  def max_id(channel)
    storage.db[:channel_messages].where(channel: channel).max(:id) || 0
  end

  # Every insert path takes the channel's insert lock: it waits for an open
  # transaction that inserted into its channel, and takes a larger id. Each
  # inserts into base:tasks, where task notices go.
  holders = {
    'a publish' => ->(s, base) { s.publish_message(channel: "#{base}:tasks", data: 'held') },
    'a binary publish' => ->(s, base) { s.publish_message(channel: "#{base}:tasks", data: "\xff\x00".b) },
    'a task notice' => ->(s, base) { s.post_task(task_id: "#{base}-held", channel: base, data: '{}') }
  }
  inserters = {
    'a publish' => ->(s, base) { s.publish_message(channel: "#{base}:tasks", data: 'next') },
    'a binary publish' => ->(s, base) { s.publish_message(channel: "#{base}:tasks", data: "\x01".b) },
    'a publish in a transaction' => lambda { |s, base|
      s.transaction { s.publish_message(channel: "#{base}:tasks", data: 'next') }
    },
    'a task notice' => ->(s, base) { s.post_task(task_id: "#{base}-next", channel: base, data: '{}') },
    'a CloudEvent' => lambda { |_s, base|
      app = Shikibu::App.new(database_url: TestDatabase.url, service_name: 'cl-events', use_listen_notify: false)
      app.send_event("#{base}:tasks", { n: 1 })
      app.storage.close
    },
    'a DOWN' => ->(s, _base) { raise 'no DOWN sent' unless s.emit_actor_down_for_terminated == 1 }
  }
  pairs = holders.keys.map { |holder| [holder, 'a publish'] } +
          inserters.keys.drop(1).map { |inserter| ['a publish', inserter] }

  pairs.each_with_index do |(holder, inserter), index|
    it "makes #{inserter} wait for an open transaction that holds its channel (#{holder})" do
      base = "ins-#{index}"
      if inserter == 'a DOWN'
        create("#{base}-watcher")
        create("#{base}-target")
        storage.monitor_actor("#{base}-watcher", "#{base}-target", "#{base}:tasks")
        storage.update_instance_status("#{base}-target", Shikibu::Status::COMPLETED)
      end
      held = nil
      commit = open_transaction do
        holders[holder].call(storage, base)
        held = max_id("#{base}:tasks")
      end

      insert = concurrently { inserters[inserter].call(storage, base) }
      finished = insert.join(blocked_for)
      commit.call
      expect(finished).to be_nil, "#{inserter} ended (#{insert.value.inspect}) while its channel was held"
      expect(insert.join(10)).not_to be_nil
      expect(insert.value).not_to be_a(StandardError)
      expect(max_id("#{base}:tasks")).to be > held
    end
  end

  # SEMANTICS §9: two transactions that publish to two channels in opposite
  # orders deadlock on the channels' insert locks. The database aborts one
  # with an error shikibu takes for a write conflict, and the other goes on.
  # The victim's transaction is over: a later publish in it raises the same
  # error, a later statement commits nothing, and the transaction ends with
  # the error instead of committing (on MySQL, which rolled the transaction
  # back, the later statements would commit one by one).
  it 'aborts one of two transactions that publish to two channels in opposite orders' do
    holding = { 'dl-x' => Queue.new, 'dl-y' => Queue.new }
    outcome = {}
    threads = { 'dl-x' => 'dl-y', 'dl-y' => 'dl-x' }.map do |first, second|
      concurrently do
        storage.transaction do
          storage.publish_message(channel: first, data: 1)
          holding[first] << true
          holding[second].pop(timeout: 10)
          begin
            storage.publish_message(channel: second, data: 2)
            outcome[first] = :published
          rescue Sequel::DatabaseError => e
            outcome[first] = e
            outcome[:again] = begin
              storage.publish_message(channel: 'dl-z', data: 3)
            rescue Sequel::DatabaseError => again
              again
            end
            begin
              plain_insert('dl-z', 4)
            rescue Sequel::DatabaseError
              nil # PostgreSQL refuses statements in an aborted transaction
            end
          end
        end
        :committed
      end
    end
    ends = threads.map { |thread| thread.join(30) && thread.value }

    expect(ends).to all(be_truthy)
    victims = outcome.select { |channel, result| %w[dl-x dl-y].include?(channel) && result != :published }
    expect(victims.size).to eq(1), "outcome: #{outcome.inspect}"
    victim_channel, conflict = victims.first
    expect(storage.send(:write_conflict?, conflict)).to be(true), "#{conflict.class}: #{conflict.message}"
    expect(outcome[:again]).to equal(conflict)
    expect(ends).to contain_exactly(:committed, equal(conflict))
    expect(outcome[(%w[dl-x dl-y] - [victim_channel]).first]).to eq(:published)
    expect(%w[dl-x dl-y].map { |channel| storage.db[:channel_messages].where(channel: channel).count }).to eq([1, 1])
    expect(storage.db[:channel_messages].where(channel: 'dl-z').count).to eq(0)
  end

  # A deadlock error as the database driver raises it, wrapped by Sequel
  def deadlock_error
    driver_error = if storage.db.database_type == :postgres
                     PG::TRDeadlockDetected.new('ERROR:  deadlock detected')
                   else
                     Mysql2::Error.new('Deadlock found when trying to get lock; try restarting transaction',
                                       nil, 1213, '40001')
                   end
    Sequel.convert_exception_class(driver_error, Sequel::SerializationFailure)
  end

  # The transaction a deadlock ended is rolled back even when its block
  # leaves without an error (here by break, where Sequel would commit).
  it 'rolls back a transaction that lost a deadlock however its block exits' do
    locks = 0
    allow(storage).to receive(:lock_channel).and_wrap_original do |original, channel|
      locks += 1
      raise deadlock_error if locks == 1

      original.call(channel)
    end

    left = storage.transaction do
      begin
        storage.publish_message(channel: 'exit-x', data: 1)
      rescue Sequel::DatabaseError
        plain_insert('exit-z', 2)
      end
      break :left
    end
    expect(left).to eq(:left)
    expect(storage.db[:channel_messages].where(channel: %w[exit-x exit-z]).count).to eq(0)
  end

  # MySQL keeps a lock row per channel. The message cleanup removes the rows
  # of channels without a message, and the next publish creates its row again.
  it 'removes the lock rows of channels without messages' do
    skip 'only MySQL keeps lock rows' unless storage.db.database_type == :mysql
    lock_rows = -> { storage.db[:channel_publish_locks].order(:channel).select_map(:channel) }

    %w[kept emptied].each { |channel| storage.publish_message(channel: channel, data: 1) }
    expect(lock_rows.call).to eq(%w[emptied kept])
    storage.db[:channel_messages].where(channel: 'emptied').delete
    storage.cleanup_old_channel_messages(retention_days: 7)
    expect(lock_rows.call).to eq(%w[kept])
    storage.publish_message(channel: 'emptied', data: 2)
    expect(lock_rows.call).to eq(%w[emptied kept])
  end
end
