# frozen_string_literal: true

RSpec.describe Shikibu::Channels do
  let(:storage) { Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: true) }
  let(:instance_id) { 'channel-test-instance' }
  let(:ctx) do
    Shikibu::WorkflowContext.new(
      instance_id: instance_id,
      workflow_name: 'test_workflow',
      worker_id: 'worker-1',
      storage: storage
    )
  end

  before do
    storage.save_workflow_definition(
      workflow_name: 'test_workflow',
      source_hash: 'abc123',
      source_code: 'def execute; end'
    )

    storage.create_instance(
      instance_id: instance_id,
      workflow_name: 'test_workflow',
      source_hash: 'abc123',
      owner_service: 'test-service',
      input_data: {}
    )
  end

  after do
    storage.close
    TestDatabase.cleanup
  end

  describe Shikibu::Channels::Message do
    it 'holds message data' do
      message = described_class.new(
        id: 'msg-1',
        channel: 'test-channel',
        data: { foo: 'bar' },
        metadata: { source: 'test' },
        published_at: Time.now
      )

      expect(message.id).to eq('msg-1')
      expect(message.channel).to eq('test-channel')
      expect(message.data).to eq({ foo: 'bar' })
      expect(message[:foo]).to eq('bar')
    end

    it 'converts to hash' do
      message = described_class.new(
        id: 'msg-1',
        channel: 'test-channel',
        data: { key: 'value' }
      )

      hash = message.to_h
      expect(hash[:id]).to eq('msg-1')
      expect(hash[:channel]).to eq('test-channel')
      expect(hash[:data]).to eq({ key: 'value' })
    end
  end

  describe Shikibu::Channels::Subscription do
    it 'tracks channel and mode' do
      sub = described_class.new(channel: 'events', mode: :broadcast)

      expect(sub.channel).to eq('events')
      expect(sub.mode).to eq('broadcast')
      expect(sub).to be_broadcast
      expect(sub).not_to be_competing
      expect(sub).not_to be_direct
    end

    it 'detects competing mode' do
      sub = described_class.new(channel: 'tasks', mode: 'competing')

      expect(sub).to be_competing
      expect(sub).not_to be_broadcast
    end

    it 'detects direct mode' do
      sub = described_class.new(channel: 'replies', mode: :direct)

      expect(sub).to be_direct
    end
  end

  describe '.subscribe' do
    it 'creates a subscription in broadcast mode' do
      sub = described_class.subscribe(ctx, 'notifications', mode: :broadcast)

      expect(sub.channel).to eq('notifications')
      expect(sub).to be_broadcast

      subs = described_class.subscriptions(ctx)
      expect(subs.length).to eq(1)
      expect(subs[0].channel).to eq('notifications')
    end

    it 'creates a subscription in competing mode' do
      sub = described_class.subscribe(ctx, 'tasks', mode: :competing)

      expect(sub.channel).to eq('tasks')
      expect(sub).to be_competing
    end

    it 'creates instance-specific channel for direct mode' do
      sub = described_class.subscribe(ctx, 'replies', mode: :direct)

      expect(sub.channel).to eq("replies:#{instance_id}")
      expect(sub).to be_direct
    end

    it 'raises error for invalid mode' do
      expect do
        described_class.subscribe(ctx, 'test', mode: :invalid)
      end.to raise_error(ArgumentError, /Invalid channel mode/)
    end
  end

  describe '.unsubscribe' do
    it 'removes subscription' do
      described_class.subscribe(ctx, 'events', mode: :broadcast)
      expect(described_class.subscriptions(ctx).length).to eq(1)

      described_class.unsubscribe(ctx, 'events')
      expect(described_class.subscriptions(ctx).length).to eq(0)
    end
  end

  describe '.publish' do
    it 'publishes a message to channel' do
      message_id = described_class.publish(ctx, 'events', { type: 'created' })

      expect(message_id).not_to be_nil
    end

    it 'includes source metadata' do
      described_class.publish(ctx, 'events', { type: 'test' }, metadata: { custom: 'value' })

      msg = storage.get_next_message(
        channel: 'events',
        mode: Shikibu::ChannelMode::COMPETING,
        instance_id: 'consumer'
      )

      metadata = msg[:metadata]
      expect(metadata[:source_instance_id]).to eq(instance_id)
      expect(metadata[:source_workflow]).to eq('test_workflow')
      expect(metadata[:custom]).to eq('value')
    end

    it 'immediately wakes a waiting subscriber' do
      subscriber_id = 'waiting-subscriber-instance'
      storage.create_instance(
        instance_id: subscriber_id,
        workflow_name: 'test_workflow',
        source_hash: 'abc123',
        owner_service: 'test-service',
        input_data: {}
      )
      subscriber_ctx = Shikibu::WorkflowContext.new(
        instance_id: subscriber_id,
        workflow_name: 'test_workflow',
        worker_id: 'worker-subscriber',
        storage: storage
      )
      described_class.subscribe(subscriber_ctx, 'events', mode: :broadcast)
      # A registered wait: waiting status plus the wait's activity id
      storage.update_instance_status(subscriber_id, Shikibu::Status::WAITING_FOR_MESSAGE)
      storage.db[:channel_subscriptions]
             .where(instance_id: subscriber_id, channel: 'events')
             .update(activity_id: 'receive:events:1', timeout_at: Time.now + 60)

      described_class.publish(ctx, 'events', { type: 'created' })

      history = storage.get_history(subscriber_id)
      received = history.find { |event| event[:event_type] == Shikibu::EventType::CHANNEL_MESSAGE_RECEIVED }
      expect(received).not_to be_nil
      expect(received[:data][:data]).to eq({ type: 'created' })
      subscription = storage.db[:channel_subscriptions]
                            .where(instance_id: subscriber_id, channel: 'events')
                            .first
      expect(subscription[:activity_id]).to be_nil
    end
  end

  describe '.try_receive' do
    before do
      described_class.subscribe(ctx, 'events', mode: :broadcast)
    end

    it 'returns nil when no message available' do
      message = described_class.try_receive(ctx, 'events', mode: :broadcast)
      expect(message).to be_nil
    end

    it 'returns message when available' do
      # Publish from another instance
      other_ctx = Shikibu::WorkflowContext.new(
        instance_id: 'publisher-instance',
        workflow_name: 'publisher_workflow',
        worker_id: 'worker-2',
        storage: storage
      )

      described_class.publish(other_ctx, 'events', { action: 'update' })

      message = described_class.try_receive(ctx, 'events', mode: :broadcast)
      expect(message).not_to be_nil
      expect(message.data[:action]).to eq('update')
    end
  end

  describe '.receive' do
    it 'returns cached result during replay' do
      # The activity ID will be generated as "receive:events:1"
      activity_id = 'receive:events:1'
      ctx_replaying = Shikibu::WorkflowContext.new(
        instance_id: instance_id,
        workflow_name: 'test_workflow',
        worker_id: 'worker-1',
        storage: storage,
        replaying: true,
        history_cache: {
          activity_id => {
            event_type: Shikibu::EventType::CHANNEL_MESSAGE_RECEIVED,
            data: {
              message_id: 'cached-msg-1',
              channel: 'events',
              data: { cached: true }
            }
          }
        }
      )

      # receive will generate "receive:events:1" internally
      message = described_class.receive(ctx_replaying, 'events')
      expect(message.data[:cached]).to be true
    end

    it 'raises WaitForChannelSignal when no message available' do
      described_class.subscribe(ctx, 'events', mode: :broadcast)

      expect do
        described_class.receive(ctx, 'events', timeout: 60)
      end.to raise_error(Shikibu::WaitForChannelSignal) do |error|
        expect(error.channel).to eq('events')
        expect(error.mode).to eq('broadcast')
        expect(error.timeout_at).not_to be_nil
      end
    end

    it 'returns message immediately when available' do
      described_class.subscribe(ctx, 'events', mode: :broadcast)

      # Publish message first
      other_ctx = Shikibu::WorkflowContext.new(
        instance_id: 'publisher-instance',
        workflow_name: 'publisher_workflow',
        worker_id: 'worker-2',
        storage: storage
      )
      described_class.publish(other_ctx, 'events', { immediate: true })

      message = described_class.receive(ctx, 'events', mode: :broadcast)
      expect(message.data[:immediate]).to be true
    end
  end

  describe '.send_to' do
    it 'sends message to specific instance via direct channel' do
      target_id = 'target-workflow-instance'

      message_id = described_class.send_to(ctx, target_id, 'results', { done: true })

      expect(message_id).not_to be_nil

      # Check message is in the direct channel
      msg = storage.get_next_message(
        channel: "results:#{target_id}",
        mode: Shikibu::ChannelMode::COMPETING,
        instance_id: target_id
      )

      expect(msg).not_to be_nil
      metadata = msg[:metadata]
      expect(metadata[:target_instance_id]).to eq(target_id)
    end
  end

  describe 'channel mode locking' do
    let(:other_ctx) do
      storage.create_instance(
        instance_id: 'other-instance',
        workflow_name: 'test_workflow',
        source_hash: 'abc123',
        owner_service: 'test-service',
        input_data: {}
      )
      Shikibu::WorkflowContext.new(
        instance_id: 'other-instance',
        workflow_name: 'test_workflow',
        worker_id: 'worker-2',
        storage: storage
      )
    end

    it 'allows same mode subscription on existing channel' do
      described_class.subscribe(ctx, 'events', mode: :broadcast)

      # Same mode should work
      expect do
        described_class.subscribe(other_ctx, 'events', mode: :broadcast)
      end.not_to raise_error
    end

    it 'raises ChannelModeConflictError when subscribing with different mode' do
      described_class.subscribe(ctx, 'events', mode: :broadcast)

      expect do
        described_class.subscribe(other_ctx, 'events', mode: :competing)
      end.to raise_error(Shikibu::ChannelModeConflictError) do |error|
        expect(error.channel).to eq('events')
        expect(error.existing_mode).to eq('broadcast')
        expect(error.requested_mode).to eq('competing')
        expect(error.message).to include("Channel 'events' is already configured as 'broadcast' mode")
      end
    end

    it 'raises error when subscribing competing after broadcast' do
      described_class.subscribe(ctx, 'tasks', mode: :competing)

      expect do
        described_class.subscribe(other_ctx, 'tasks', mode: :broadcast)
      end.to raise_error(Shikibu::ChannelModeConflictError)
    end

    it 'allows direct mode when channel is new' do
      expect do
        described_class.subscribe(ctx, 'replies', mode: :direct)
      end.not_to raise_error
    end

    it 'allows resubscribing to same channel with same mode' do
      described_class.subscribe(ctx, 'events', mode: :broadcast)

      # Same instance, same mode should work
      expect do
        described_class.subscribe(ctx, 'events', mode: :broadcast)
      end.not_to raise_error
    end
  end

  describe 'competing mode' do
    let(:consumer1_ctx) do
      storage.create_instance(
        instance_id: 'consumer-1',
        workflow_name: 'test_workflow',
        source_hash: 'abc123',
        owner_service: 'test-service',
        input_data: {}
      )
      Shikibu::WorkflowContext.new(
        instance_id: 'consumer-1',
        workflow_name: 'test_workflow',
        worker_id: 'worker-1',
        storage: storage
      )
    end

    let(:consumer2_ctx) do
      storage.create_instance(
        instance_id: 'consumer-2',
        workflow_name: 'test_workflow',
        source_hash: 'abc123',
        owner_service: 'test-service',
        input_data: {}
      )
      Shikibu::WorkflowContext.new(
        instance_id: 'consumer-2',
        workflow_name: 'test_workflow',
        worker_id: 'worker-2',
        storage: storage
      )
    end

    it 'delivers message to only one consumer' do
      described_class.subscribe(consumer1_ctx, 'tasks', mode: :competing)
      described_class.subscribe(consumer2_ctx, 'tasks', mode: :competing)

      # Publish one message
      described_class.publish(ctx, 'tasks', { job_id: 1 })

      # First consumer gets it
      msg1 = described_class.try_receive(consumer1_ctx, 'tasks', mode: :competing)
      expect(msg1).not_to be_nil
      expect(msg1.data[:job_id]).to eq(1)

      # Second consumer gets nil (message already claimed)
      msg2 = described_class.try_receive(consumer2_ctx, 'tasks', mode: :competing)
      expect(msg2).to be_nil
    end
  end
end
