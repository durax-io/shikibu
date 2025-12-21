# frozen_string_literal: true

require 'spec_helper'
require 'testcontainers'

# MySQL Integration Tests using Testcontainers
# Run with: RUN_INTEGRATION_TESTS=1 bundle exec rspec spec/integration/mysql_spec.rb

# Global container to prevent GC
$mysql_container = nil
$mysql_database_url = nil

def setup_mysql_container
  return if $mysql_container&.running?

  $mysql_container = Testcontainers::DockerContainer.new('mysql:8.0')
  $mysql_container.with_env(
    'MYSQL_ROOT_PASSWORD' => 'root',
    'MYSQL_DATABASE' => 'shikibu_test',
    'MYSQL_USER' => 'shikibu',
    'MYSQL_PASSWORD' => 'shikibu_test'
  )
  $mysql_container.with_exposed_ports(3306)
  $mysql_container.start
  $mysql_container.wait_for_logs(/ready for connections/, timeout: 120)
  # Wait for MySQL to fully initialize (timing issue)
  sleep 5
  # Force IPv4 (127.0.0.1) instead of localhost which may resolve to IPv6
  $mysql_database_url = "mysql2://shikibu:shikibu_test@127.0.0.1:#{$mysql_container.mapped_port(3306)}/shikibu_test"
end

def cleanup_mysql_container
  begin
    $mysql_container&.stop
  rescue StandardError
    nil
  end
  begin
    $mysql_container&.remove
  rescue StandardError
    nil
  end
  $mysql_container = nil
  $mysql_database_url = nil
end

RSpec.describe 'MySQL Integration', :integration do
  before(:all) do
    setup_mysql_container
  end

  after(:all) do
    cleanup_mysql_container
  end

  before do
    @database_url = $mysql_database_url
    @storage = Shikibu::Storage::SequelStorage.new(@database_url, auto_migrate: true)
  end

  after do
    @storage&.close
  end

  describe 'SequelStorage with MySQL' do
    it 'connects successfully' do
      expect(@storage.db.database_type).to eq(:mysql)
    end

    it 'creates and retrieves workflow instance' do
      instance_id = "mysql-test-#{SecureRandom.uuid}"

      @storage.save_workflow_definition(
        workflow_name: 'test_workflow',
        source_hash: 'abc123',
        source_code: 'def execute; end'
      )

      @storage.create_instance(
        instance_id: instance_id,
        workflow_name: 'test_workflow',
        source_hash: 'abc123',
        owner_service: 'test-service',
        input_data: { foo: 'bar', number: 42 }
      )

      instance = @storage.get_instance(instance_id)

      expect(instance).not_to be_nil
      expect(instance[:instance_id]).to eq(instance_id)
      expect(instance[:workflow_name]).to eq('test_workflow')
      expect(instance[:status]).to eq(Shikibu::Status::RUNNING)
      expect(instance[:input_data]).to eq({ foo: 'bar', number: 42 })
      expect(instance[:framework]).to eq('ruby')
    end

    it 'handles distributed locking' do
      instance_id = "lock-test-#{SecureRandom.uuid}"

      @storage.save_workflow_definition(
        workflow_name: 'lock_workflow',
        source_hash: 'lock123',
        source_code: 'def execute; end'
      )

      @storage.create_instance(
        instance_id: instance_id,
        workflow_name: 'lock_workflow',
        source_hash: 'lock123',
        owner_service: 'test-service',
        input_data: {}
      )

      # First worker acquires lock
      result1 = @storage.try_acquire_lock(instance_id, 'worker-1')
      expect(result1).to be true

      # Second worker cannot acquire
      result2 = @storage.try_acquire_lock(instance_id, 'worker-2')
      expect(result2).to be false

      # Release and re-acquire
      @storage.release_lock(instance_id, 'worker-1')
      result3 = @storage.try_acquire_lock(instance_id, 'worker-2')
      expect(result3).to be true
    end

    it 'appends and retrieves history' do
      instance_id = "history-test-#{SecureRandom.uuid}"

      @storage.save_workflow_definition(
        workflow_name: 'history_workflow',
        source_hash: 'hist123',
        source_code: 'def execute; end'
      )

      @storage.create_instance(
        instance_id: instance_id,
        workflow_name: 'history_workflow',
        source_hash: 'hist123',
        owner_service: 'test-service',
        input_data: {}
      )

      @storage.append_history(
        instance_id: instance_id,
        activity_id: 'activity:1',
        event_type: Shikibu::EventType::ACTIVITY_COMPLETED,
        event_data: { result: { data: 'test' } }
      )

      @storage.append_history(
        instance_id: instance_id,
        activity_id: 'activity:2',
        event_type: Shikibu::EventType::ACTIVITY_COMPLETED,
        event_data: { result: 'done' }
      )

      history = @storage.get_history(instance_id)

      expect(history.length).to eq(2)
      expect(history[0][:activity_id]).to eq('activity:1')
      expect(history[0][:data][:result]).to eq({ data: 'test' })
      expect(history[1][:activity_id]).to eq('activity:2')
    end

    it 'handles history idempotency' do
      instance_id = "idempotent-test-#{SecureRandom.uuid}"

      @storage.save_workflow_definition(
        workflow_name: 'idempotent_workflow',
        source_hash: 'idem123',
        source_code: 'def execute; end'
      )

      @storage.create_instance(
        instance_id: instance_id,
        workflow_name: 'idempotent_workflow',
        source_hash: 'idem123',
        owner_service: 'test-service',
        input_data: {}
      )

      @storage.append_history(
        instance_id: instance_id,
        activity_id: 'activity:1',
        event_type: Shikibu::EventType::ACTIVITY_COMPLETED,
        event_data: { result: 'first' }
      )

      # Duplicate should be ignored (idempotent)
      @storage.append_history(
        instance_id: instance_id,
        activity_id: 'activity:1',
        event_type: Shikibu::EventType::ACTIVITY_COMPLETED,
        event_data: { result: 'second' }
      )

      history = @storage.get_history(instance_id)
      expect(history.length).to eq(1)
      expect(history[0][:data][:result]).to eq('first')
    end

    it 'handles timers' do
      instance_id = "timer-test-#{SecureRandom.uuid}"

      @storage.save_workflow_definition(
        workflow_name: 'timer_workflow',
        source_hash: 'timer123',
        source_code: 'def execute; end'
      )

      @storage.create_instance(
        instance_id: instance_id,
        workflow_name: 'timer_workflow',
        source_hash: 'timer123',
        owner_service: 'test-service',
        input_data: {}
      )

      past_time = Time.now - 10
      future_time = Time.now + 3600

      @storage.register_timer(
        instance_id: instance_id,
        timer_id: 'timer-expired',
        expires_at: past_time
      )

      @storage.register_timer(
        instance_id: instance_id,
        timer_id: 'timer-future',
        expires_at: future_time
      )

      expired = @storage.find_expired_timers
      expect(expired.length).to eq(1)
      expect(expired[0][:timer_id]).to eq('timer-expired')
    end

    it 'handles channel messages' do
      message_id = @storage.publish_message(
        channel: 'test-channel',
        data: { event: 'created', payload: { id: 123 } },
        metadata: { source: 'test' }
      )

      expect(message_id).not_to be_nil

      message = @storage.get_next_message(
        channel: 'test-channel',
        mode: Shikibu::ChannelMode::COMPETING,
        instance_id: 'consumer-1'
      )

      expect(message).not_to be_nil
      expect(message[:channel]).to eq('test-channel')
    end

    it 'handles system locks for leader election' do
      lock_name = "test-leader-#{SecureRandom.uuid}"

      # First worker acquires
      result1 = @storage.try_acquire_system_lock(lock_name, 'worker-1', timeout: 30)
      expect(result1).to be true

      # Second worker cannot acquire
      result2 = @storage.try_acquire_system_lock(lock_name, 'worker-2', timeout: 30)
      expect(result2).to be false

      # Release
      @storage.release_system_lock(lock_name, 'worker-1')

      # Now second worker can acquire
      result3 = @storage.try_acquire_system_lock(lock_name, 'worker-2', timeout: 30)
      expect(result3).to be true
    end

    it 'finds resumable workflows' do
      instance_id = "resumable-test-#{SecureRandom.uuid}"

      @storage.save_workflow_definition(
        workflow_name: 'resumable_workflow',
        source_hash: 'res123',
        source_code: 'def execute; end'
      )

      @storage.create_instance(
        instance_id: instance_id,
        workflow_name: 'resumable_workflow',
        source_hash: 'res123',
        owner_service: 'test-service',
        input_data: {}
      )

      resumable = @storage.find_resumable_workflows(limit: 100)
      expect(resumable.map { |w| w[:instance_id] }).to include(instance_id)
    end

    it 'handles outbox events' do
      event_id = SecureRandom.uuid

      @storage.add_outbox_event(
        event_id: event_id,
        event_type: 'WorkflowCompleted',
        event_source: 'test-workflow',
        event_data: { instance_id: 'test-123', result: 'success' }
      )

      pending_events = @storage.get_pending_outbox_events(limit: 100)
      expect(pending_events.map { |e| e[:event_id] }).to include(event_id)

      @storage.mark_outbox_published(event_id)

      pending_after = @storage.get_pending_outbox_events(limit: 100)
      expect(pending_after.map { |e| e[:event_id] }).not_to include(event_id)
    end
  end

  describe 'Channel API with MySQL' do
    let(:ctx) do
      instance_id = "channel-ctx-#{SecureRandom.uuid}"

      @storage.save_workflow_definition(
        workflow_name: 'channel_workflow',
        source_hash: 'chan123',
        source_code: 'def execute; end'
      )

      @storage.create_instance(
        instance_id: instance_id,
        workflow_name: 'channel_workflow',
        source_hash: 'chan123',
        owner_service: 'test-service',
        input_data: {}
      )

      Shikibu::WorkflowContext.new(
        instance_id: instance_id,
        workflow_name: 'channel_workflow',
        worker_id: 'worker-1',
        storage: @storage
      )
    end

    it 'subscribes and receives messages' do
      Shikibu::Channels.subscribe(ctx, 'events', mode: :broadcast)

      # Publish from another context
      other_instance_id = "publisher-#{SecureRandom.uuid}"
      @storage.create_instance(
        instance_id: other_instance_id,
        workflow_name: 'channel_workflow',
        source_hash: 'chan123',
        owner_service: 'test-service',
        input_data: {}
      )

      other_ctx = Shikibu::WorkflowContext.new(
        instance_id: other_instance_id,
        workflow_name: 'channel_workflow',
        worker_id: 'worker-2',
        storage: @storage
      )

      Shikibu::Channels.publish(other_ctx, 'events', { action: 'update', value: 100 })

      message = Shikibu::Channels.try_receive(ctx, 'events', mode: :broadcast)

      expect(message).not_to be_nil
      expect(message.data[:action]).to eq('update')
      expect(message.data[:value]).to eq(100)
    end

    it 'handles competing consumers' do
      channel = "tasks-#{SecureRandom.uuid}"

      # Ensure workflow definition exists
      @storage.save_workflow_definition(
        workflow_name: 'channel_workflow',
        source_hash: 'chan123',
        source_code: 'def execute; end'
      )

      # Create two consumers
      consumer1_id = "consumer1-#{SecureRandom.uuid}"
      consumer2_id = "consumer2-#{SecureRandom.uuid}"

      [consumer1_id, consumer2_id].each do |id|
        @storage.create_instance(
          instance_id: id,
          workflow_name: 'channel_workflow',
          source_hash: 'chan123',
          owner_service: 'test-service',
          input_data: {}
        )
      end

      consumer1_ctx = Shikibu::WorkflowContext.new(
        instance_id: consumer1_id,
        workflow_name: 'channel_workflow',
        worker_id: 'worker-1',
        storage: @storage
      )

      consumer2_ctx = Shikibu::WorkflowContext.new(
        instance_id: consumer2_id,
        workflow_name: 'channel_workflow',
        worker_id: 'worker-2',
        storage: @storage
      )

      Shikibu::Channels.subscribe(consumer1_ctx, channel, mode: :competing)
      Shikibu::Channels.subscribe(consumer2_ctx, channel, mode: :competing)

      # Publish one message
      Shikibu::Channels.publish(ctx, channel, { job_id: 1 })

      # Only one consumer gets it
      msg1 = Shikibu::Channels.try_receive(consumer1_ctx, channel, mode: :competing)
      msg2 = Shikibu::Channels.try_receive(consumer2_ctx, channel, mode: :competing)

      received_count = [msg1, msg2].compact.length
      expect(received_count).to eq(1)
    end
  end
end
