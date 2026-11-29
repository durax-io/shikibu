# frozen_string_literal: true

RSpec.describe 'Actor registry' do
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
    storage.create_instance(
      instance_id: other_iid, workflow_name: 'wf', source_hash: 'h1',
      owner_service: 'test', input_data: {}
    )
  end

  it 'registers, resolves and frees actor names' do
    storage.register_actor_name('order-actor', iid)
    expect(storage.whereis_actor('order-actor')).to eq(iid)
    expect(storage.whereis_actor('nope')).to be_nil

    expect { storage.register_actor_name('order-actor', other_iid) }
      .to raise_error(Shikibu::ActorNameTakenError)

    storage.unregister_actor_name('order-actor')
    storage.register_actor_name('order-actor', other_iid)
    expect(storage.whereis_actor('order-actor')).to eq(other_iid)
  end

  it 'delivers DOWN on terminal and is idempotent' do
    storage.monitor_actor(iid, other_iid, "mon:#{iid}")
    storage.monitor_actor(iid, other_iid, "mon:#{iid}") # idempotent

    expect(storage.emit_actor_down_for_terminated).to eq(0)

    storage.update_instance_status(other_iid, 'completed')
    expect(storage.emit_actor_down_for_terminated).to eq(1)

    rows = storage.instance_variable_get(:@db)[:channel_messages]
                  .where(channel: "mon:#{iid}").all
    expect(rows.size).to eq(1)
    payload = JSON.parse(rows[0][:data])
    expect(payload).to eq('type' => 'DOWN', 'actor' => other_iid, 'status' => 'completed')

    expect(storage.emit_actor_down_for_terminated).to eq(0)

    storage.monitor_actor(iid, other_iid, "mon:#{iid}")
    storage.unmonitor_actor(iid, other_iid)
    expect(storage.emit_actor_down_for_terminated).to eq(0)
  end

  it 'frees the name binding on terminal' do
    storage.register_actor_name('named', other_iid)
    storage.monitor_actor(iid, other_iid, "mon:#{iid}")
    storage.update_instance_status(other_iid, 'failed')
    storage.emit_actor_down_for_terminated
    expect(storage.whereis_actor('named')).to be_nil
  end

  it 'frees the names of every terminated instance, monitored or not' do
    storage.register_actor_name('lonely', other_iid)
    storage.update_instance_status(other_iid, 'cancelled')
    storage.emit_actor_down_for_terminated
    expect(storage.whereis_actor('lonely')).to be_nil
  end

  # Each DOWN takes the insert lock of its channel, which PostgreSQL keeps in
  # a shared table of fixed size until the transaction ends: the sweep runs
  # in transactions of 100 monitors, and frees the target's names with the
  # first of its DOWNs.
  it 'sweeps monitors in transactions of 100, freeing the target names with its DOWNs' do
    storage.register_actor_name('batched', other_iid)
    watchers = Array.new(201) { |i| "#{iid}-w#{i}" }
    watchers.each do |watcher|
      storage.create_instance(instance_id: watcher, workflow_name: 'wf', source_hash: 'h1',
                              owner_service: 'test', input_data: {})
      storage.monitor_actor(watcher, other_iid, "down:#{watcher}")
    end
    storage.update_instance_status(other_iid, 'failed')
    transactions = 0
    allow(storage).to receive(:immediate_transaction).and_wrap_original do |original, *args, &block|
      transactions += 1
      original.call(*args, &block)
    end

    expect(storage.emit_actor_down_for_terminated).to eq(201)
    expect(transactions).to eq(3)
    downs = storage.db[:channel_messages].where(Sequel.like(:channel, "down:#{iid}-w%"))
    expect(downs.select(:channel).distinct.count).to eq(201)
    expect(storage.db[:actor_monitors].count).to eq(0)
    expect(storage.whereis_actor('batched')).to be_nil
    expect(storage.emit_actor_down_for_terminated).to eq(0)
  end

  it 'registration is idempotent for the holder and refuses another without aborting a transaction' do
    storage.register_actor_name('svc', iid)
    storage.register_actor_name('svc', iid)
    storage.transaction do
      expect { storage.register_actor_name('svc', other_iid) }.to raise_error(Shikibu::ActorNameTakenError)
      storage.register_actor_name('svc2', other_iid)
    end
    expect([storage.whereis_actor('svc'), storage.whereis_actor('svc2')]).to eq([iid, other_iid])
  end

  it 'emits each DOWN exactly once when sweeps overlap' do
    storage.monitor_actor(iid, other_iid, "mon:#{iid}")
    storage.update_instance_status(other_iid, 'completed')
    db = storage.db
    monitor_reads = 0
    allow(db).to receive(:[]).and_wrap_original do |m, *args|
      monitor_reads += 1 if args == [:actor_monitors]
      if monitor_reads == 2 && args == [:actor_monitors]
        # A concurrent sweep consumed this monitor and emitted its DOWN
        # after this sweep read it
        m.call(:actor_monitors).delete
        m.call(:channel_messages).insert(channel: "mon:#{iid}", message_id: SecureRandom.uuid,
                                         data_type: 'json', data: '{"type":"DOWN"}', published_at: Time.now.utc)
      end
      m.call(*args)
    end

    expect(storage.emit_actor_down_for_terminated).to eq(0)
    expect(db[:channel_messages].where(channel: "mon:#{iid}").count).to eq(1)
  end
end
