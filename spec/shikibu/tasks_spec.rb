# frozen_string_literal: true

RSpec.describe 'Task primitive + cursor reads' do
  let(:storage) { Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: true) }
  let(:w1) { "wf-#{SecureRandom.hex(6)}" }
  let(:w2) { "wf-#{SecureRandom.hex(6)}" }

  before do
    storage.save_workflow_definition(
      workflow_name: 'wf', source_hash: 'h1', source_code: 'def execute; end'
    )
    [w1, w2].each do |iid|
      storage.create_instance(
        instance_id: iid, workflow_name: 'wf', source_hash: 'h1',
        owner_service: 'test', input_data: {}
      )
    end
  end

  it 'claims and completes tasks with CAS on claimant' do
    storage.post_task(task_id: 't1', channel: 'tasks:x', data: '{"n":1}')
    storage.post_task(task_id: 't2', channel: 'tasks:x', data: '{"n":2}')
    storage.post_task(task_id: 't3', channel: 'tasks:y', data: '{"n":3}')

    task = storage.claim_task('tasks:x', w1)
    expect(task[:id]).to eq('t1')
    expect(task[:state]).to eq('claimed')
    expect(task[:claimed_by]).to eq(w1)

    task2 = storage.claim_task('tasks:x', w2)
    expect(task2[:id]).to eq('t2')

    expect(storage.claim_task('tasks:x', 'wf-other')).to be_nil

    # only claimant may complete
    expect do
      storage.complete_task(task_id: 't1', claimant: w2, result: '{"ok":true}')
    end.to raise_error(Shikibu::TaskConflictError)
    storage.complete_task(task_id: 't1', claimant: w1, result: '{"ok":true}')
    storage.complete_task(task_id: 't2', claimant: w2, result: '{"err":"x"}', failed: true)

    states = storage.list_tasks('tasks:x').map { |t| t[:state] }
    expect(states).to eq(%w[done failed])
    expect(storage.list_tasks('tasks:x', 'open')).to be_empty
    expect(storage.list_tasks('tasks:y', 'open').size).to eq(1)
  end

  it 'reads channel messages since a cursor' do
    ids = (1..3).map do |n|
      storage.publish_message(channel: 'cur', data: { i: n })
    end

    all = storage.channel_messages_since('cur')
    expect(all.size).to eq(3)
    expect(all[0][:message_id]).to eq(ids[0])

    rest = storage.channel_messages_since('cur', ids[0])
    expect(rest.size).to eq(2)
    expect(rest[0][:message_id]).to eq(ids[1])

    expect(storage.channel_messages_since('cur', ids[2])).to be_empty
    # unknown cursor reads all (cursor falls back to unfiltered)
    expect(storage.channel_messages_since('cur', 'no-such-id').size).to eq(3)
  end
end
