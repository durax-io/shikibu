# frozen_string_literal: true

require 'timeout'

RSpec.describe 'Outbox claim release' do
  let(:storage) { Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: true) }

  after do
    storage.close
    TestDatabase.cleanup
  end

  def add_outbox_event(event_id, created_at: nil)
    storage.add_outbox_event(
      event_id: event_id,
      event_type: 'test.created',
      event_source: 'outbox-release-spec',
      event_data: { id: event_id }
    )
    return unless created_at

    storage.db[:outbox_events]
           .where(event_id: event_id)
           .update(created_at: created_at)
  end

  def outbox_row(event_id)
    storage.db[:outbox_events].where(event_id: event_id).first
  end

  def outbox_rows
    storage.db[:outbox_events].all
  end

  def build_relayer(**options)
    Shikibu::Outbox::Relayer.new(
      storage: storage,
      broker_url: 'http://broker.example.com/events',
      poll_interval: 0.05,
      **options
    )
  end

  describe 'SequelStorage#release_outbox_events' do
    it 'returns processing claims to pending without touching retry_count' do
      add_outbox_event('evt-storage-1')
      add_outbox_event('evt-storage-2')
      add_outbox_event('evt-storage-3')
      storage.get_pending_outbox_events(limit: 3)
      storage.db[:outbox_events]
             .where(event_id: 'evt-storage-1')
             .update(retry_count: 7)
      storage.mark_outbox_published('evt-storage-3')

      released = storage.release_outbox_events(%w[evt-storage-1 evt-storage-2 evt-storage-3])

      expect(released).to eq(2)
      expect(outbox_row('evt-storage-1')[:status]).to eq(Shikibu::OutboxStatus::PENDING)
      expect(outbox_row('evt-storage-2')[:status]).to eq(Shikibu::OutboxStatus::PENDING)
      expect(outbox_row('evt-storage-1')[:claimed_at]).to be_nil
      expect(outbox_row('evt-storage-2')[:claimed_at]).to be_nil
      expect(outbox_row('evt-storage-1')[:retry_count]).to eq(7)
      expect(outbox_row('evt-storage-2')[:retry_count]).to eq(0)
      expect(outbox_row('evt-storage-3')[:status]).to eq(Shikibu::OutboxStatus::PUBLISHED)
    end
  end

  describe 'Relayer batch hand-back' do
    it 'hands back claimed events not sent when stop interrupts the batch' do
      base = Time.now.utc - 60
      %w[evt-stop-1 evt-stop-2 evt-stop-3].each_with_index do |event_id, index|
        add_outbox_event(event_id, created_at: base + index)
      end

      relayer = build_relayer(batch_size: 3)
      publish_started = Queue.new
      sent_event_ids = []
      http = instance_double(Net::HTTP)
      allow(Net::HTTP).to receive(:new).with('broker.example.com', 80).and_return(http)
      allow(http).to receive(:use_ssl=)
      allow(http).to receive(:open_timeout=)
      allow(http).to receive(:read_timeout=)
      allow(http).to receive(:request) do |request|
        sent_event_ids << JSON.parse(request.body)['id']
        publish_started << true
        sleep(0.01) while relayer.running?
        Net::HTTPOK.new('1.1', '200', 'OK')
      end

      relayer.start
      begin
        Timeout.timeout(2) { publish_started.pop }
        relayer.stop
      ensure
        relayer.stop if relayer.running?
      end

      expect(sent_event_ids).to eq(['evt-stop-1'])
      expect(outbox_row('evt-stop-1')[:status]).to eq(Shikibu::OutboxStatus::PUBLISHED)
      expect(outbox_row('evt-stop-2')[:status]).to eq(Shikibu::OutboxStatus::PENDING)
      expect(outbox_row('evt-stop-3')[:status]).to eq(Shikibu::OutboxStatus::PENDING)
      expect(outbox_rows.none? { |row| row[:status] == Shikibu::OutboxStatus::PROCESSING }).to be(true)
    end

    it 'hands back events after one whose publish raises out of publish_event' do
      base = Time.now.utc - 60
      %w[evt-error-1 evt-error-2 evt-error-3].each_with_index do |event_id, index|
        add_outbox_event(event_id, created_at: base + index)
      end

      relayer = build_relayer(batch_size: 3)
      relayer.instance_variable_set(:@running, true)
      allow(relayer).to receive(:send_cloud_event).and_raise(Errno::ECONNREFUSED)
      allow(storage).to receive(:mark_outbox_failed).and_raise(Sequel::DatabaseError, 'mark failed')

      expect { relayer.send(:poll_and_publish) }.to raise_error(Sequel::DatabaseError, 'mark failed')

      expect(outbox_row('evt-error-1')[:status]).to eq(Shikibu::OutboxStatus::PROCESSING)
      expect(outbox_row('evt-error-2')[:status]).to eq(Shikibu::OutboxStatus::PENDING)
      expect(outbox_row('evt-error-3')[:status]).to eq(Shikibu::OutboxStatus::PENDING)
    end
  end
end
