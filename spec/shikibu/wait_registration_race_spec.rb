# frozen_string_literal: true

require 'spec_helper'

# A message published to the channel while a wait registration re-checks for
# pending messages must not be lost. On SQLite the registration's write lock
# makes the publisher commit after it; on PostgreSQL and MySQL (READ
# COMMITTED) the publisher can commit right after the re-check. Either way
# the registration reports a wait, the message stays pending, and the requeue
# backstop sets the instance running again so the next run receives it.
RSpec.describe 'Wait registration race' do
  let(:storage) { Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: true) }

  after do
    storage.close
    TestDatabase.cleanup
  end

  it 'never loses a message published to the channel during the pending re-check' do
    storage.save_workflow_definition(workflow_name: 'wr_plain', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: 'wr-1', workflow_name: 'wr_plain', source_hash: 'h',
                            owner_service: 't', input_data: {})
    expect(storage.try_acquire_lock('wr-1', 'run#1')).to be(true)

    publisher = nil
    allow(storage).to receive(:pending_channel_message?).and_wrap_original do |original, **kw|
      pending = original.call(**kw)
      publisher ||= Thread.new { storage.publish_message(channel: 'wr', data: { n: 1 }) }
      publisher.join(0.3) # inside the window: commits now unless the registration blocks it
      pending
    end

    registered = storage.register_channel_wait(instance_id: 'wr-1', worker_id: 'run#1', channel: 'wr',
                                               mode: Shikibu::ChannelMode::BROADCAST, activity_id: 'receive:1')
    publisher.join
    expect(registered).to be(true)
    expect(storage.get_instance('wr-1')[:status]).to eq('waiting_for_message')

    storage.requeue_channel_waits_with_pending
    expect(storage.get_instance('wr-1')[:status]).to eq('running')
    expect(storage.db[:channel_messages].where(channel: 'wr').count).to eq(1)
  end
end
