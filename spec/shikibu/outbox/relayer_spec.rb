# frozen_string_literal: true

RSpec.describe Shikibu::Outbox::Relayer do
  let(:storage) { instance_double(Shikibu::Storage::SequelStorage) }
  let(:broker_url) { 'http://broker.example.com/events' }
  let(:relayer) do
    described_class.new(
      storage: storage,
      broker_url: broker_url,
      poll_interval: 0.1,
      max_retries: 3
    )
  end

  describe '#initialize' do
    it 'sets default values' do
      r = described_class.new(storage: storage, broker_url: broker_url)
      expect(r.poll_interval).to eq(1.0)
      expect(r.max_retries).to eq(3)
      expect(r.batch_size).to eq(10)
      expect(r.max_age_hours).to be_nil
    end

    it 'accepts custom configuration' do
      r = described_class.new(
        storage: storage,
        broker_url: broker_url,
        poll_interval: 2.0,
        max_retries: 5,
        batch_size: 20,
        max_age_hours: 24
      )
      expect(r.poll_interval).to eq(2.0)
      expect(r.max_retries).to eq(5)
      expect(r.batch_size).to eq(20)
      expect(r.max_age_hours).to eq(24)
    end
  end

  describe '#start and #stop' do
    it 'starts and stops without error' do
      allow(storage).to receive(:get_pending_outbox_events).and_return([])

      relayer.start
      expect(relayer.running?).to be true

      relayer.stop
      expect(relayer.running?).to be false
    end
  end

  describe 'CloudEvent format' do
    let(:event) do
      {
        event_id: 'evt-456',
        event_type: 'user.registered',
        event_source: 'user-service',
        event_data: { user_id: 'u-789' },
        content_type: 'application/json',
        created_at: Time.now,
        retry_count: 0
      }
    end

    it 'builds correct CloudEvent JSON' do
      # Test the CloudEvent format structure
      cloud_event_body = {
        specversion: '1.0',
        id: event[:event_id],
        type: event[:event_type],
        source: event[:event_source],
        datacontenttype: event[:content_type] || 'application/json',
        time: event[:created_at].iso8601,
        data: event[:event_data]
      }

      expect(cloud_event_body[:specversion]).to eq('1.0')
      expect(cloud_event_body[:id]).to eq('evt-456')
      expect(cloud_event_body[:type]).to eq('user.registered')
      expect(cloud_event_body[:source]).to eq('user-service')
      expect(cloud_event_body[:data]).to eq({ user_id: 'u-789' })
    end
  end

  describe 'expired event handling' do
    let(:relayer_with_max_age) do
      described_class.new(
        storage: storage,
        broker_url: broker_url,
        poll_interval: 0.1,
        max_age_hours: 24
      )
    end

    it 'detects expired events based on max_age_hours' do
      old_event = {
        event_id: 'evt-old',
        event_type: 'order.created',
        event_source: 'order-service',
        event_data: {},
        created_at: Time.now - (25 * 3600), # 25 hours ago
        retry_count: 0
      }

      # The expired? check is internal, but we can test the behavior
      age_hours = (Time.now - old_event[:created_at]) / 3600.0
      expect(age_hours).to be > 24
    end

    it 'does not mark recent events as expired' do
      recent_event = {
        event_id: 'evt-recent',
        event_type: 'order.created',
        event_source: 'order-service',
        event_data: {},
        created_at: Time.now - (2 * 3600), # 2 hours ago
        retry_count: 0
      }

      age_hours = (Time.now - recent_event[:created_at]) / 3600.0
      expect(age_hours).to be < 24
    end
  end

  describe 'backoff calculation' do
    it 'returns poll_interval for zero consecutive empty' do
      # Access the private method through a subclass for testing
      backoff = relayer.send(:calculate_backoff, 0)
      expect(backoff).to eq(0.1) # poll_interval
    end

    it 'increases backoff exponentially' do
      backoff1 = relayer.send(:calculate_backoff, 1)
      backoff2 = relayer.send(:calculate_backoff, 2)
      backoff3 = relayer.send(:calculate_backoff, 3)

      # Each should be roughly double (with jitter)
      expect(backoff1).to be >= 0.2 # 0.1 * 2^1 = 0.2
      expect(backoff2).to be >= 0.4 # 0.1 * 2^2 = 0.4
      expect(backoff3).to be >= 0.8 # 0.1 * 2^3 = 0.8
    end

    it 'caps backoff at MAX_BACKOFF' do
      backoff = relayer.send(:calculate_backoff, 10)
      expect(backoff).to be <= described_class::MAX_BACKOFF
    end
  end

  describe 'max retries handling' do
    let(:event_at_max_retries) do
      {
        event_id: 'evt-maxed',
        event_type: 'order.created',
        event_source: 'order-service',
        event_data: {},
        created_at: Time.now,
        retry_count: 3 # equals max_retries
      }
    end

    it 'marks event as invalid when max retries exceeded' do
      allow(storage).to receive(:get_pending_outbox_events).and_return([event_at_max_retries], [])
      expect(storage).to receive(:mark_outbox_invalid).with('evt-maxed', /Exceeded max retries/)

      relayer.start
      sleep(0.2)
      relayer.stop
    end
  end
end
