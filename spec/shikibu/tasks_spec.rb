# frozen_string_literal: true

RSpec.describe 'Task primitive + cursor reads' do
  let(:storage) { Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: true) }
  let(:w1) { "wf-#{SecureRandom.hex(6)}" }
  let(:w2) { "wf-#{SecureRandom.hex(6)}" }

  after do
    storage.close
    TestDatabase.cleanup
  end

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
    sfx = SecureRandom.hex(4)
    chx = "tasks:x:#{sfx}"
    chy = "tasks:y:#{sfx}"
    storage.post_task(task_id: "t1-#{sfx}", channel: chx, data: '{"n":1}')
    storage.post_task(task_id: "t2-#{sfx}", channel: chx, data: '{"n":2}')
    storage.post_task(task_id: "t3-#{sfx}", channel: chy, data: '{"n":3}')

    task = storage.claim_task(chx, w1)
    expect(task[:id]).to eq("t1-#{sfx}")
    expect(task[:state]).to eq('claimed')
    expect(task[:claimed_by]).to eq(w1)

    task2 = storage.claim_task(chx, w2)
    expect(task2[:id]).to eq("t2-#{sfx}")

    expect(storage.claim_task(chx, 'wf-other')).to be_nil

    # only claimant may complete
    expect do
      storage.complete_task(task_id: "t1-#{sfx}", claimant: w2, result: '{"ok":true}')
    end.to raise_error(Shikibu::TaskConflictError)
    storage.complete_task(task_id: "t1-#{sfx}", claimant: w1, result: '{"ok":true}')
    storage.complete_task(task_id: "t2-#{sfx}", claimant: w2, result: '{"err":"x"}', failed: true)

    states = storage.list_tasks(chx).map { |t| t[:state] }
    expect(states).to eq(%w[done failed])
    expect(storage.list_tasks(chx, 'open')).to be_empty
    expect(storage.list_tasks(chy, 'open').size).to eq(1)
  end

  it 'complete and fail are idempotent for the same claimant and state' do
    ch = "tasks:idem:#{SecureRandom.hex(4)}"
    storage.post_task(task_id: "t-idem-#{ch}", channel: ch, data: '{}')
    storage.claim_task(ch, w1)
    storage.complete_task(task_id: "t-idem-#{ch}", claimant: w1, result: '{"ok":true}')

    expect { storage.complete_task(task_id: "t-idem-#{ch}", claimant: w1, result: '{"ok":true}') }
      .not_to raise_error
    expect { storage.complete_task(task_id: "t-idem-#{ch}", claimant: w1, failed: true) }
      .to raise_error(Shikibu::TaskConflictError)
    expect { storage.complete_task(task_id: "t-idem-#{ch}", claimant: w2) }
      .to raise_error(Shikibu::TaskConflictError)
    notices = storage.db[:channel_messages].where(channel: "#{ch}:tasks").all
    expect(notices.count { |r| JSON.parse(r[:data])['type'] == 'task_state' }).to eq(1)
  end

  it 'reads channel messages since a cursor' do
    ch = "cur:#{SecureRandom.hex(4)}"
    ids = (1..3).map do |n|
      storage.publish_message(channel: ch, data: { i: n })
    end

    all = storage.channel_messages_since(ch)
    expect(all.size).to eq(3)
    expect(all[0][:message_id]).to eq(ids[0])

    rest = storage.channel_messages_since(ch, ids[0])
    expect(rest.size).to eq(2)
    expect(rest[0][:message_id]).to eq(ids[1])

    expect(storage.channel_messages_since(ch, ids[2])).to be_empty
    # an unknown cursor is an error, not the whole channel
    expect { storage.channel_messages_since(ch, 'no-such-id') }.to raise_error(Shikibu::CursorNotFoundError)
  end
end

RSpec.describe 'Task event stream' do
  let(:storage) { Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: true) }
  let(:w1) { "wf-#{SecureRandom.hex(6)}" }

  after do
    storage.close
    TestDatabase.cleanup
  end

  before do
    storage.save_workflow_definition(
      workflow_name: 'wf', source_hash: 'h1', source_code: 'def execute; end'
    )
    storage.create_instance(
      instance_id: w1, workflow_name: 'wf', source_hash: 'h1',
      owner_service: 'test', input_data: {}
    )
  end

  it 'publishes lifecycle notices on {channel}:tasks and get_task reads state' do
    suffix = SecureRandom.hex(4)
    tid = "t-#{suffix}"
    ch = "tasks:ev:#{suffix}"

    storage.post_task(task_id: tid, channel: ch, data: '{"n":1}')
    msgs = storage.channel_messages_since("#{ch}:tasks")
    expect(msgs.size).to eq(1)
    expect(JSON.parse(msgs[0][:data])).to eq(
      'type' => 'task_posted', 'task_id' => tid, 'channel' => ch
    )

    expect(storage.get_task(tid)[:state]).to eq('open')
    expect(storage.get_task("nope-#{suffix}")).to be_nil

    storage.claim_task(ch, w1)
    storage.complete_task(task_id: tid, claimant: w1, result: '{"ok":true}')

    msgs = storage.channel_messages_since("#{ch}:tasks", msgs[0][:message_id])
    expect(msgs.size).to eq(2)
    expect(JSON.parse(msgs[0][:data])['type']).to eq('task_claimed')
    expect(JSON.parse(msgs[1][:data])).to eq(
      'type' => 'task_state', 'task_id' => tid, 'state' => 'done'
    )
  end
end

RSpec.describe 'Orphan task reclaim' do
  let(:storage) { Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: true) }
  let(:w1) { "wf-r1-#{SecureRandom.hex(6)}" }

  after do
    storage.close
    TestDatabase.cleanup
  end

  before do
    storage.save_workflow_definition(
      workflow_name: 'wf', source_hash: 'h1', source_code: 'def execute; end'
    )
    storage.create_instance(
      instance_id: w1, workflow_name: 'wf', source_hash: 'h1',
      owner_service: 'test', input_data: {}
    )
  end

  it 'returns stale claims to open and stamps attempts on claim' do
    sfx = SecureRandom.hex(4)
    ch = "tasks:r:#{sfx}"
    t1 = "tr1-#{sfx}"
    t2 = "tr2-#{sfx}"
    storage.post_task(task_id: t1, channel: ch, data: '{}')
    storage.post_task(task_id: t2, channel: ch, data: '{}')

    expect(storage.claim_task(ch, w1)[:id]).to eq(t1)
    expect(storage.claim_task(ch, "wf-r2-#{sfx}")[:id]).to eq(t2)

    # attempts incremented on claim
    expect(storage.get_task(t1)[:attempts]).to eq(1)

    # fresh claims are not stale
    expect(storage.reclaim_stale_tasks(max_age_seconds: 3600)).to eq(0)

    # backdate t1's claimed_at to simulate an orphaned claim
    storage.db[:actor_tasks].where(id: t1)
           .update(claimed_at: Time.now.utc - 7200)

    expect(storage.reclaim_stale_tasks(max_age_seconds: 3600)).to eq(1)
    t = storage.get_task(t1)
    expect(t[:state]).to eq('open')
    expect(t[:claimed_by]).to be_nil
    # fresh claim untouched
    t2row = storage.get_task(t2)
    expect(t2row[:state]).to eq('claimed')
  end
end
