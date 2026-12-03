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

  describe '#remove_timer_by_id' do
    let(:instance_id) { 'timer-delete-test-instance' }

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

    it 'deletes only the timer row with that primary key' do
      storage.register_timer(
        instance_id: instance_id,
        timer_id: 'timer-row',
        expires_at: Time.now + 3600
      )
      first = storage.db[:workflow_timer_subscriptions].where(instance_id: instance_id).first

      expect(storage.remove_timer_by_id(first[:id])).to be(true)
      expect(storage.remove_timer_by_id(first[:id])).to be(false)

      storage.register_timer(
        instance_id: instance_id,
        timer_id: 'timer-row',
        expires_at: Time.now + 3600
      )
      replacement = storage.db[:workflow_timer_subscriptions].where(instance_id: instance_id).first
      expect(replacement[:id]).not_to eq(first[:id])

      expect(storage.remove_timer_by_id(first[:id])).to be(false)
      expect(storage.db[:workflow_timer_subscriptions].where(instance_id: instance_id).first[:id])
        .to eq(replacement[:id])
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

  describe 'post-commit callbacks' do
    describe '#register_post_commit_callback' do
      it 'raises error when called outside of transaction' do
        expect { storage.register_post_commit_callback { puts 'test' } }
          .to raise_error(RuntimeError, 'Not in transaction')
      end

      it 'executes callback after successful commit' do
        callback_executed = false

        storage.transaction do
          storage.register_post_commit_callback do
            callback_executed = true
          end
          expect(callback_executed).to be false # Not yet executed
        end

        expect(callback_executed).to be true # Executed after commit
      end

      it 'executes multiple callbacks in registration order' do
        order = []

        storage.transaction do
          storage.register_post_commit_callback { order << 1 }
          storage.register_post_commit_callback { order << 2 }
          storage.register_post_commit_callback { order << 3 }
        end

        expect(order).to eq([1, 2, 3])
      end

      it 'does not execute callbacks on rollback' do
        callback_executed = false

        expect do
          storage.transaction do
            storage.register_post_commit_callback do
              callback_executed = true
            end
            raise 'Simulated error'
          end
        end.to raise_error(RuntimeError, 'Simulated error')

        expect(callback_executed).to be false
      end
    end

    describe 'nested transactions' do
      it 'executes callbacks only after outermost transaction commits' do
        callback_executed = false
        inner_complete = false

        storage.transaction do
          storage.transaction do
            storage.register_post_commit_callback do
              callback_executed = true
            end
            inner_complete = true
          end
          # Inner transaction completed but callbacks not yet executed
          expect(inner_complete).to be true
          expect(callback_executed).to be false
        end

        # Callbacks executed after outermost transaction commits
        expect(callback_executed).to be true
      end

      it 'clears callbacks when inner transaction fails and propagates to outer' do
        callback_executed = false

        expect do
          storage.transaction do
            storage.transaction do
              storage.register_post_commit_callback do
                callback_executed = true
              end
              raise 'Inner error'
            end
          end
        end.to raise_error(RuntimeError, 'Inner error')

        expect(callback_executed).to be false
      end
    end

    describe 'integration with publish_message' do
      it 'defers send_notify when in transaction' do
        notify_calls = []

        # Mock send_notify by enabling notifications temporarily
        allow(storage).to receive(:send_notify) do |channel, payload|
          notify_calls << { channel: channel, payload: payload }
        end
        storage.notify_enabled = true

        storage.transaction do
          storage.publish_message(channel: 'test-ch', data: { foo: 'bar' })
          # send_notify should not have been called yet
          expect(notify_calls).to be_empty
        end

        # send_notify should have been called after commit
        expect(notify_calls.length).to eq(1)
        expect(notify_calls[0][:channel]).to eq(Shikibu::Notify::Channel::CHANNEL_MESSAGE)
      end

      it 'does not call send_notify when transaction rolls back' do
        notify_calls = []

        allow(storage).to receive(:send_notify) do |channel, payload|
          notify_calls << { channel: channel, payload: payload }
        end
        storage.notify_enabled = true

        expect do
          storage.transaction do
            storage.publish_message(channel: 'test-ch', data: { foo: 'bar' })
            raise 'Rollback!'
          end
        end.to raise_error(RuntimeError, 'Rollback!')

        expect(notify_calls).to be_empty
      end

      it 'calls send_notify immediately when not in transaction' do
        notify_calls = []

        allow(storage).to receive(:send_notify) do |channel, payload|
          notify_calls << { channel: channel, payload: payload }
        end
        storage.notify_enabled = true

        storage.publish_message(channel: 'test-ch', data: { foo: 'bar' })

        expect(notify_calls.length).to eq(1)
      end
    end

    describe 'integration with add_outbox_event' do
      it 'defers send_notify when in transaction' do
        notify_calls = []

        allow(storage).to receive(:send_notify) do |channel, payload|
          notify_calls << { channel: channel, payload: payload }
        end
        storage.notify_enabled = true

        storage.transaction do
          storage.add_outbox_event(
            event_id: 'evt-1',
            event_type: 'order.created',
            event_source: 'test',
            event_data: {}
          )
          expect(notify_calls).to be_empty
        end

        expect(notify_calls.length).to eq(1)
        expect(notify_calls[0][:channel]).to eq(Shikibu::Notify::Channel::OUTBOX_PENDING)
      end

      it 'does not call send_notify when transaction rolls back' do
        notify_calls = []

        allow(storage).to receive(:send_notify) do |channel, payload|
          notify_calls << { channel: channel, payload: payload }
        end
        storage.notify_enabled = true

        expect do
          storage.transaction do
            storage.add_outbox_event(
              event_id: 'evt-1',
              event_type: 'order.created',
              event_source: 'test',
              event_data: {}
            )
            raise 'Rollback!'
          end
        end.to raise_error(RuntimeError, 'Rollback!')

        expect(notify_calls).to be_empty
      end
    end
  end

  describe '#find_timed_out_subscriptions' do
    it 'returns only subscriptions owned by ruby framework instances' do
      storage.save_workflow_definition(
        workflow_name: 'test_workflow',
        source_hash: 'abc123',
        source_code: 'def execute; end'
      )

      %w[ruby-instance python-instance].each do |instance_id|
        storage.create_instance(
          instance_id: instance_id,
          workflow_name: 'test_workflow',
          source_hash: 'abc123',
          owner_service: 'test-service',
          input_data: {}
        )
        storage.subscribe_to_channel(
          instance_id: instance_id,
          channel: 'cross-language-events',
          mode: 'broadcast',
          activity_id: 'receive:cross-language-events:1',
          timeout_at: Time.now - 1
        )
      end
      storage.db[:workflow_instances]
             .where(instance_id: 'python-instance')
             .update(framework: 'python')

      rows = storage.find_timed_out_subscriptions

      expect(rows.map { |row| row[:instance_id] }).to include('ruby-instance')
      expect(rows.map { |row| row[:instance_id] }).not_to include('python-instance')
    end
  end
end
