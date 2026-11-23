# frozen_string_literal: true

RSpec.describe 'Actor registry' do
  let(:storage) { Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: true) }
  let(:iid) { "wf-#{SecureRandom.hex(6)}" }
  let(:other_iid) { "wf-#{SecureRandom.hex(6)}" }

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
      .to raise_error(Sequel::DatabaseError)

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
end
