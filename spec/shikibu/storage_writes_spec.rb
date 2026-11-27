# frozen_string_literal: true

require 'spec_helper'

class SwStringReceiver < Shikibu::Workflow
  workflow_name 'sw_string_receiver'

  def execute
    subscribe 'sw-strings', mode: :competing
    got = Array.new(4) { receive('sw-strings').data }
    sleep 1 # suspend once: the resumed run replays the receives from history
    { got: got }
  end
end

RSpec.describe 'Storage writes and message payloads' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'storage-writes', auto_migrate: true) }
  let(:storage) { app.storage }

  before do
    Shikibu.clear_registry!
    app.register(SwStringReceiver)
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def plain_instance(instance_id)
    storage.save_workflow_definition(workflow_name: 'sw_plain', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: instance_id, workflow_name: 'sw_plain', source_hash: 'h',
                            owner_service: 't', input_data: {})
  end

  it 'delivers string payloads exactly as published, also when replayed' do
    payloads = ['hello', '{"a":1}', '42', '']
    payloads.each { |payload| storage.publish_message(channel: 'sw-strings', data: payload) }

    iid = app.start_workflow(SwStringReceiver)
    expect(app.get_status(iid)).to eq('waiting_for_timer')
    timer = storage.db[:workflow_timer_subscriptions].where(instance_id: iid).first
    expect(Shikibu::Worker.new(app).fire_timer(timer)).to be(true)
    app.resume_workflow(iid)

    expect(app.get_status(iid)).to eq('completed')
    expect(app.get_result(iid)[:output]).to eq({ got: payloads })
  end

  it 'monitoring twice and storing a blob twice are no-ops' do
    plain_instance('sw-watcher')
    plain_instance('sw-target')
    2.times { storage.monitor_actor('sw-watcher', 'sw-target', 'down') }
    expect(storage.db[:actor_monitors].where(watcher_instance_id: 'sw-watcher').count).to eq(1)

    2.times { storage.put_blob('sw-hash', 'payload') }
    expect(storage.db[:payload_blobs].where(hash: 'sw-hash').count).to eq(1)

    2.times { storage.save_workflow_definition(workflow_name: 'sw_def', source_hash: 'h', source_code: 'x') }
    expect(storage.db[:workflow_definitions].where(workflow_name: 'sw_def').count).to eq(1)
  end

  it 'settling an unknown task is not found, an unclaimed one a conflict' do
    expect { storage.complete_task(task_id: 'sw-none', claimant: 'sw-w') }
      .to raise_error(Shikibu::TaskNotFoundError)
    expect { storage.complete_task(task_id: 'sw-none', claimant: 'sw-w', failed: true) }
      .to raise_error(Shikibu::TaskNotFoundError)

    storage.post_task(task_id: 'sw-open', channel: 'sw-tasks', data: '{}')
    expect { storage.complete_task(task_id: 'sw-open', claimant: 'sw-w') }
      .to raise_error(Shikibu::TaskConflictError)
  end
end
