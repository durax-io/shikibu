# frozen_string_literal: true

RSpec.describe Shikibu::Storage::SequelStorage do
  let(:storage) { described_class.new(TestDatabase.url, auto_migrate: true) }

  after do
    storage.close
    TestDatabase.cleanup
  end

  describe '#create_instance and #get_instance' do
    it 'creates and retrieves a workflow instance' do
      instance_id = 'test-instance-1'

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
        input_data: { foo: 'bar' }
      )

      instance = storage.get_instance(instance_id)

      expect(instance).not_to be_nil
      expect(instance[:instance_id]).to eq(instance_id)
      expect(instance[:workflow_name]).to eq('test_workflow')
      expect(instance[:status]).to eq(Shikibu::Status::RUNNING)
      expect(instance[:input_data]).to eq({ foo: 'bar' })
      expect(instance[:framework]).to eq('ruby')
    end
  end

  describe '#try_acquire_lock and #release_lock' do
    let(:instance_id) { 'lock-test-instance' }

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

    it 'acquires lock for unlocked instance' do
      result = storage.try_acquire_lock(instance_id, 'worker-1')
      expect(result).to be true

      instance = storage.get_instance(instance_id)
      expect(instance[:locked_by]).to eq('worker-1')
    end

    it 'fails to acquire lock held by another worker' do
      storage.try_acquire_lock(instance_id, 'worker-1')
      result = storage.try_acquire_lock(instance_id, 'worker-2')
      expect(result).to be false
    end

    it 'releases lock' do
      storage.try_acquire_lock(instance_id, 'worker-1')
      storage.release_lock(instance_id, 'worker-1')

      instance = storage.get_instance(instance_id)
      expect(instance[:locked_by]).to be_nil
    end

    it 'allows acquiring expired lock' do
      # Acquire with very short timeout
      storage.try_acquire_lock(instance_id, 'worker-1', timeout: 1)

      # Manually expire the lock in the database
      storage.db[:workflow_instances]
             .where(instance_id: instance_id)
             .update(lock_expires_at: Time.now - 10)

      result = storage.try_acquire_lock(instance_id, 'worker-2')
      expect(result).to be true
    end
  end

  describe '#append_history and #get_history' do
    let(:instance_id) { 'history-test-instance' }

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

    it 'appends and retrieves history events' do
      storage.append_history(
        instance_id: instance_id,
        activity_id: 'activity:1',
        event_type: Shikibu::EventType::ACTIVITY_COMPLETED,
        event_data: { result: 'success' }
      )

      storage.append_history(
        instance_id: instance_id,
        activity_id: 'activity:2',
        event_type: Shikibu::EventType::ACTIVITY_COMPLETED,
        event_data: { result: 'done' }
      )

      history = storage.get_history(instance_id)

      expect(history.length).to eq(2)
      expect(history[0][:activity_id]).to eq('activity:1')
      expect(history[1][:activity_id]).to eq('activity:2')
    end

    it 'ignores duplicate activity IDs (idempotent)' do
      storage.append_history(
        instance_id: instance_id,
        activity_id: 'activity:1',
        event_type: Shikibu::EventType::ACTIVITY_COMPLETED,
        event_data: { result: 'first' }
      )

      # Second append with same activity_id should be ignored
      storage.append_history(
        instance_id: instance_id,
        activity_id: 'activity:1',
        event_type: Shikibu::EventType::ACTIVITY_COMPLETED,
        event_data: { result: 'second' }
      )

      history = storage.get_history(instance_id)
      expect(history.length).to eq(1)
      expect(history[0][:data][:result]).to eq('first')
    end
  end

  describe '#register_timer and #find_expired_timers' do
    let(:instance_id) { 'timer-test-instance' }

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

    it 'finds expired timers' do
      past_time = Time.now - 10
      future_time = Time.now + 3600

      storage.register_timer(
        instance_id: instance_id,
        timer_id: 'timer-expired',
        expires_at: past_time
      )

      storage.register_timer(
        instance_id: instance_id,
        timer_id: 'timer-future',
        expires_at: future_time
      )

      expired = storage.find_expired_timers
      expect(expired.length).to eq(1)
      expect(expired[0][:timer_id]).to eq('timer-expired')
    end
  end

  describe '#publish_message and #get_next_message' do
    it 'publishes and retrieves messages' do
      message_id = storage.publish_message(
        channel: 'test-channel',
        data: { event: 'created' },
        metadata: { source: 'test' }
      )

      expect(message_id).not_to be_nil

      # For competing mode, we need a subscription first
      message = storage.get_next_message(
        channel: 'test-channel',
        mode: Shikibu::ChannelMode::COMPETING,
        instance_id: 'consumer-1'
      )

      expect(message).not_to be_nil
      expect(message[:channel]).to eq('test-channel')
    end
  end

  describe '#cleanup_old_channel_messages' do
    it 'deletes messages older than retention days' do
      # Publish a message
      storage.publish_message(
        channel: 'test-channel',
        data: { event: 'old' }
      )

      # Make it old by updating published_at directly
      storage.db[:channel_messages].update(published_at: Time.now - (10 * 24 * 60 * 60)) # 10 days ago

      # Publish a recent message
      storage.publish_message(
        channel: 'test-channel',
        data: { event: 'recent' }
      )

      # Cleanup with 7 day retention
      deleted_count = storage.cleanup_old_channel_messages(retention_days: 7)

      expect(deleted_count).to eq(1)

      # Verify only recent message remains
      remaining = storage.db[:channel_messages].all
      expect(remaining.length).to eq(1)
      expect(remaining[0][:data]).to include('recent')
    end

    it 'returns 0 when no old messages exist' do
      storage.publish_message(
        channel: 'test-channel',
        data: { event: 'recent' }
      )

      deleted_count = storage.cleanup_old_channel_messages(retention_days: 7)

      expect(deleted_count).to eq(0)
    end
  end

  describe 'outbox operations' do
    let(:event_id) { 'evt-test-123' }

    describe '#add_outbox_event and #get_pending_outbox_events' do
      it 'adds and retrieves pending events' do
        storage.add_outbox_event(
          event_id: event_id,
          event_type: 'order.created',
          event_source: 'order-service',
          event_data: { order_id: 'o-123' }
        )

        events = storage.get_pending_outbox_events(limit: 100)
        expect(events.length).to eq(1)
        expect(events[0][:event_id]).to eq(event_id)
        expect(events[0][:event_type]).to eq('order.created')
        expect(events[0][:event_source]).to eq('order-service')
      end
    end

    describe '#mark_outbox_published' do
      it 'marks event as published' do
        storage.add_outbox_event(
          event_id: event_id,
          event_type: 'order.created',
          event_source: 'order-service',
          event_data: {}
        )

        storage.mark_outbox_published(event_id)

        # Event should no longer be pending
        events = storage.get_pending_outbox_events(limit: 100)
        expect(events).to be_empty

        # Verify status directly
        row = storage.db[:outbox_events].where(event_id: event_id).first
        expect(row[:status]).to eq(Shikibu::OutboxStatus::PUBLISHED)
        expect(row[:published_at]).not_to be_nil
      end
    end

    describe '#mark_outbox_failed' do
      it 'marks event as failed and increments retry count' do
        storage.add_outbox_event(
          event_id: event_id,
          event_type: 'order.created',
          event_source: 'order-service',
          event_data: {}
        )

        storage.mark_outbox_failed(event_id, 'Connection timeout')

        row = storage.db[:outbox_events].where(event_id: event_id).first
        expect(row[:status]).to eq(Shikibu::OutboxStatus::FAILED)
        expect(row[:retry_count]).to eq(1)
        expect(row[:last_error]).to eq('Connection timeout')

        # Event should still be pending (for retry)
        events = storage.get_pending_outbox_events(limit: 100)
        expect(events.length).to eq(1)
      end
    end

    describe '#mark_outbox_expired' do
      it 'marks event as expired' do
        storage.add_outbox_event(
          event_id: event_id,
          event_type: 'order.created',
          event_source: 'order-service',
          event_data: {}
        )

        storage.mark_outbox_expired(event_id, 'Exceeded max age')

        row = storage.db[:outbox_events].where(event_id: event_id).first
        expect(row[:status]).to eq(Shikibu::OutboxStatus::EXPIRED)
        expect(row[:last_error]).to eq('Exceeded max age')

        # Event should no longer be pending
        events = storage.get_pending_outbox_events(limit: 100)
        expect(events).to be_empty
      end
    end

    describe '#mark_outbox_invalid' do
      it 'marks event as invalid' do
        storage.add_outbox_event(
          event_id: event_id,
          event_type: 'order.created',
          event_source: 'order-service',
          event_data: {}
        )

        storage.mark_outbox_invalid(event_id, 'HTTP 400: Bad Request')

        row = storage.db[:outbox_events].where(event_id: event_id).first
        expect(row[:status]).to eq(Shikibu::OutboxStatus::INVALID)
        expect(row[:last_error]).to eq('HTTP 400: Bad Request')

        # Event should no longer be pending
        events = storage.get_pending_outbox_events(limit: 100)
        expect(events).to be_empty
      end
    end
  end
end
