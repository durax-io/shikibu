# frozen_string_literal: true

require 'spec_helper'
require 'shikibu/notify/pg_notify'

RSpec.describe Shikibu::Notify do
  describe '.create_listener' do
    it 'returns NoopNotifyListener for SQLite' do
      listener = described_class.create_listener('sqlite://test.db')
      expect(listener).to be_a(Shikibu::Notify::NoopNotifyListener)
    end

    it 'returns NoopNotifyListener for MySQL' do
      listener = described_class.create_listener('mysql2://localhost/test')
      expect(listener).to be_a(Shikibu::Notify::NoopNotifyListener)
    end

    it 'returns NoopNotifyListener for nil URL' do
      listener = described_class.create_listener(nil)
      expect(listener).to be_a(Shikibu::Notify::NoopNotifyListener)
    end

    it 'returns PostgresNotifyListener for PostgreSQL URL' do
      listener = described_class.create_listener('postgres://localhost/test')
      expect(listener).to be_a(Shikibu::Notify::PostgresNotifyListener)
    end

    it 'returns PostgresNotifyListener for postgresql:// URL' do
      listener = described_class.create_listener('postgresql://localhost/test')
      expect(listener).to be_a(Shikibu::Notify::PostgresNotifyListener)
    end
  end

  describe Shikibu::Notify::Channel do
    it 'defines WORKFLOW_RESUMABLE' do
      expect(Shikibu::Notify::Channel::WORKFLOW_RESUMABLE).to eq('workflow_resumable')
    end

    it 'defines CHANNEL_MESSAGE' do
      expect(Shikibu::Notify::Channel::CHANNEL_MESSAGE).to eq('workflow_channel_message')
    end

    it 'defines OUTBOX_PENDING' do
      expect(Shikibu::Notify::Channel::OUTBOX_PENDING).to eq('workflow_outbox_pending')
    end

    it 'defines ALL channels' do
      expect(Shikibu::Notify::Channel::ALL).to contain_exactly(
        'workflow_resumable',
        'workflow_channel_message',
        'workflow_outbox_pending'
      )
    end
  end

  describe Shikibu::Notify::NoopNotifyListener do
    let(:listener) { described_class.new }

    describe '#start' do
      it 'sets connected to true' do
        expect(listener.connected?).to be false
        listener.start
        expect(listener.connected?).to be true
      end
    end

    describe '#stop' do
      it 'sets connected to false' do
        listener.start
        expect(listener.connected?).to be true
        listener.stop
        expect(listener.connected?).to be false
      end
    end

    describe '#subscribe' do
      it 'does not call callbacks' do
        callback_called = false
        listener.subscribe('test') { callback_called = true }
        expect(callback_called).to be false
      end
    end

    describe '#unsubscribe' do
      it 'does not raise error' do
        expect { listener.unsubscribe('test') }.not_to raise_error
      end
    end
  end

  describe Shikibu::Notify::WakeEvent do
    let(:wake_event) { described_class.new }

    describe '#signal and #wait' do
      it 'returns true when signaled before timeout' do
        result = nil
        thread = Thread.new { result = wake_event.wait(5) }
        sleep 0.1 # Give thread time to start waiting
        wake_event.signal
        thread.join(1)
        expect(result).to be true
      end

      it 'returns false on timeout' do
        result = wake_event.wait(0.1)
        expect(result).to be false
      end

      it 'returns true immediately if already signaled' do
        wake_event.signal
        result = wake_event.wait(0.1)
        expect(result).to be true
      end
    end

    describe '#clear' do
      it 'clears pending signal' do
        wake_event.signal
        expect(wake_event.signaled?).to be true
        wake_event.clear
        expect(wake_event.signaled?).to be false
      end
    end

    describe '#signaled?' do
      it 'returns false when not signaled' do
        expect(wake_event.signaled?).to be false
      end

      it 'returns true when signaled' do
        wake_event.signal
        expect(wake_event.signaled?).to be true
      end
    end

    describe 'thread safety' do
      it 'handles multiple signals without blocking' do
        10.times { wake_event.signal }
        expect(wake_event.signaled?).to be true
      end

      it 'handles concurrent wait and signal' do
        results = []
        threads = 5.times.map do
          Thread.new do
            result = wake_event.wait(1)
            results << result
          end
        end

        sleep 0.1
        wake_event.signal
        threads.each { |t| t.join(2) }

        # At least one thread should have received the signal
        expect(results).to include(true)
      end
    end
  end

  describe Shikibu::Notify::PostgresNotifyListener do
    let(:listener) { described_class.new('postgres://localhost/test') }

    describe '#initialize' do
      it 'creates a new listener with database URL' do
        expect(listener).to be_a(Shikibu::Notify::PostgresNotifyListener)
      end

      it 'is not connected initially' do
        expect(listener.connected?).to be false
      end
    end

    describe '#subscribe' do
      it 'registers callback for channel' do
        callback_called = false
        listener.subscribe('test_channel') { callback_called = true }
        # Callback should not be called until notification is received
        expect(callback_called).to be false
      end
    end
  end
end

# A libpq connection must not be used from two threads at once: a LISTEN from
# another thread while the listen thread waits on the same connection can hang
# the caller forever. Needs PostgreSQL: SHIKIBU_TEST_URL=postgres://...
RSpec.describe 'PostgreSQL notify listener threading' do
  let(:url) { ENV.fetch('SHIKIBU_TEST_URL', '') }

  before { skip 'needs PostgreSQL (SHIKIBU_TEST_URL)' unless url.start_with?('postgres') }

  it 'runs a LISTEN for a channel subscribed after start on the listen thread' do
    listener = Shikibu::Notify::PostgresNotifyListener.new(url)
    listener.start
    listens = Queue.new
    connection = listener.instance_variable_get(:@connection)
    allow(connection).to receive(:exec).and_wrap_original do |original, sql|
      result = original.call(sql)
      listens << Thread.current if sql.start_with?('LISTEN')
      result
    end
    received = Queue.new

    Timeout.timeout(5) { listener.subscribe('shikibu_late_channel') { |payload| received << payload } }
    expect(Timeout.timeout(5) { listens.pop }).to equal(listener.instance_variable_get(:@listen_thread))

    Sequel.connect(url) { |db| db.run("NOTIFY shikibu_late_channel, 'hello'") }
    expect(Timeout.timeout(5) { received.pop }).to eq('hello')
  ensure
    listener&.stop
  end

  it 'registers the app handlers before the listener connects' do
    app = Shikibu::App.new(database_url: url, service_name: 'notify-order', auto_migrate: true)
    listener = app.notify_listener
    channels_when_connecting = nil
    allow(listener).to receive(:start).and_wrap_original do |original|
      channels_when_connecting = listener.instance_variable_get(:@callbacks).keys
      original.call
    end

    app.start

    expect(channels_when_connecting).to include(Shikibu::Notify::Channel::WORKFLOW_RESUMABLE,
                                                Shikibu::Notify::Channel::CHANNEL_MESSAGE)
  ensure
    app&.shutdown
  end
end
