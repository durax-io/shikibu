# frozen_string_literal: true

RSpec.describe 'Competing claim protocol' do
  let(:storage) { Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: true) }

  def make_instance(id, status: 'running')
    begin
      storage.save_workflow_definition(
        workflow_name: 'claim_wf', source_hash: 'h', source_code: 'def execute; end'
      )
    rescue StandardError
      nil
    end
    storage.create_instance(
      instance_id: id, workflow_name: 'claim_wf',
      source_hash: 'h', owner_service: 'test', input_data: {}
    )
    storage.update_instance_status(id, status) unless status == 'running'
    storage.subscribe_to_channel(instance_id: id, channel: 'jobs', mode: 'competing')
    id
  end

  before(:each) do
    @w1 = make_instance('claim-worker-1')
    @w2 = make_instance('claim-worker-2')
    @mid = storage.publish_message(channel: 'jobs', data: { t: 1 })
  end

  after(:each) do
    storage.close
    TestDatabase.cleanup
  end

  it 'hides a fresh claim from other live instances only' do
    expect(storage.claim_message(message_id: @mid, instance_id: @w1)).to be true
    expect(storage.get_next_message(channel: 'jobs', mode: 'competing', instance_id: @w2)).to be_nil
    # owner still sees it (replay drain)
    expect(storage.get_next_message(channel: 'jobs', mode: 'competing', instance_id: @w1)).not_to be_nil
    expect(storage.claim_message(message_id: @mid, instance_id: @w2)).to be false
  end

  it 'is idempotent for the same instance' do
    expect(storage.claim_message(message_id: @mid, instance_id: @w1)).to be true
    expect(storage.claim_message(message_id: @mid, instance_id: @w1)).to be true
  end

  it 'allows takeover of a stale claim' do
    expect(storage.claim_message(message_id: @mid, instance_id: @w1)).to be true
    storage.db[:channel_message_claims]
           .where(message_id: @mid)
           .update(claimed_at: Time.now.utc - 400)
    expect(storage.get_next_message(channel: 'jobs', mode: 'competing', instance_id: @w2)).not_to be_nil
    expect(storage.claim_message(message_id: @mid, instance_id: @w2)).to be true
  end

  it 'allows takeover from a terminal owner' do
    expect(storage.claim_message(message_id: @mid, instance_id: @w1)).to be true
    storage.update_instance_status(@w1, 'completed')
    expect(storage.get_next_message(channel: 'jobs', mode: 'competing', instance_id: @w2)).not_to be_nil
    expect(storage.claim_message(message_id: @mid, instance_id: @w2)).to be true
  end
end

RSpec.describe 'Channel wait registration' do
  let(:storage) { Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: true) }

  before(:each) do
    storage.save_workflow_definition(
      workflow_name: 'wait_wf', source_hash: 'h', source_code: 'def execute; end'
    )
    storage.create_instance(
      instance_id: 'wait-inst', workflow_name: 'wait_wf',
      source_hash: 'h', owner_service: 'test', input_data: {}
    )
    storage.update_instance_status('wait-inst', 'running')
    storage.subscribe_to_channel(instance_id: 'wait-inst', channel: 'jobs', mode: 'competing')
  end

  after(:each) do
    storage.close
    TestDatabase.cleanup
  end

  it 'registers the wait and releases the lock' do
    expect(storage.try_acquire_lock('wait-inst', 'worker-x')).to be true
    registered = storage.register_channel_wait(
      instance_id: 'wait-inst', worker_id: 'worker-x',
      channel: 'jobs', mode: 'competing', activity_id: 'act-1'
    )
    expect(registered).to be true
    inst = storage.get_instance('wait-inst')
    expect(inst[:status]).to eq('waiting_for_message')
    expect(inst[:locked_by]).to be_nil
  end

  it 'skips the wait when a pending message exists' do
    storage.publish_message(channel: 'jobs', data: { early: true })
    expect(storage.try_acquire_lock('wait-inst', 'worker-x')).to be true
    registered = storage.register_channel_wait(
      instance_id: 'wait-inst', worker_id: 'worker-x',
      channel: 'jobs', mode: 'competing', activity_id: 'act-1'
    )
    expect(registered).to be false
    inst = storage.get_instance('wait-inst')
    expect(inst[:status]).to eq('running')
    expect(inst[:locked_by]).to be_nil
  end

  it 'requeues a stranded wait via the sweep' do
    expect(storage.try_acquire_lock('wait-inst', 'worker-x')).to be true
    storage.register_channel_wait(
      instance_id: 'wait-inst', worker_id: 'worker-x',
      channel: 'jobs', mode: 'competing', activity_id: 'act-1'
    )
    storage.publish_message(channel: 'jobs', data: { late: true })
    expect(storage.requeue_channel_waits_with_pending).to eq(1)
    expect(storage.get_instance('wait-inst')[:status]).to eq('running')
  end
end

RSpec.describe 'Outbox stale claim reclaim' do
  let(:storage) { Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: true) }

  after(:each) do
    storage.close
    TestDatabase.cleanup
  end

  it 'reclaims processing events whose claim went stale' do
    storage.add_outbox_event(
      event_id: 'evt-1', event_type: 't', event_source: 's', event_data: { a: 1 }
    )
    events = storage.get_pending_outbox_events
    expect(events.size).to eq(1)
    # claimed -> processing; second fetch excludes it
    expect(storage.get_pending_outbox_events).to be_empty
    # backdate the claim -> reclaimable
    storage.db[:outbox_events]
           .where(event_id: 'evt-1')
           .update(claimed_at: Time.now.utc - 400)
    reclaimed = storage.get_pending_outbox_events
    expect(reclaimed.size).to eq(1)
    expect(reclaimed.first[:event_id]).to eq('evt-1')
  end

  it 'clears claimed_at on publish' do
    storage.add_outbox_event(
      event_id: 'evt-2', event_type: 't', event_source: 's', event_data: { a: 1 }
    )
    storage.get_pending_outbox_events
    storage.mark_outbox_published('evt-2')
    row = storage.db[:outbox_events].where(event_id: 'evt-2').first
    expect(row[:claimed_at]).to be_nil
    expect(row[:published_at]).not_to be_nil
  end
end
