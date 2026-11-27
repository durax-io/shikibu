# frozen_string_literal: true

require 'spec_helper'
require 'testcontainers'
require_relative 'support'

# A database server whose default time zone is not UTC must not skew leases,
# timers or receive deadlines. The schema's TIMESTAMP columns hold wall
# clocks shared with romancy/edda (which compare them with NOW()), so every
# shikibu session is pinned to UTC.
# Run with: RUN_INTEGRATION_TESTS=1 bundle exec rspec spec/integration/timezone_spec.rb

def start_tz_container(image, env:, port:, command:)
  container = Testcontainers::DockerContainer.new(image, command: command)
  container.with_env(env)
  container.with_exposed_ports(port)
  container.start
  container
end

def stop_tz_container(container)
  container&.stop
  container&.remove
rescue StandardError
  nil
end

RSpec.describe 'Non-UTC database server zone', :integration do
  def create_instance(storage, instance_id)
    storage.save_workflow_definition(workflow_name: 'tz_wf', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: instance_id, workflow_name: 'tz_wf', source_hash: 'h',
                            owner_service: 'tz', input_data: {})
  end

  # Seconds from the database's own clock (in this session) to column of the
  # instance's row (or channel subscription).
  def seconds_ahead(storage, table, column, instance_id)
    expr = if storage.db.database_type == :postgres
             "EXTRACT(EPOCH FROM #{column} - LOCALTIMESTAMP)"
           else
             "UNIX_TIMESTAMP(#{column}) - UNIX_TIMESTAMP()"
           end
    storage.db.fetch("SELECT #{expr} AS s FROM #{table} WHERE instance_id = ?", instance_id).single_value.to_f
  end

  shared_examples 'clock agreement' do |session_zone_sql, utc_zone|
    let(:storage) { Shikibu::Storage::SequelStorage.new(database_url, auto_migrate: true) }

    after { storage.close }

    it 'pins the session to UTC' do
      expect(storage.db.fetch(session_zone_sql).single_value).to eq(utc_zone)
    end

    it 'stamps leases and receive deadlines the database clock agrees with' do
      iid = "tz-#{SecureRandom.hex(4)}"
      create_instance(storage, iid)
      expect(storage.try_acquire_lock(iid, "a##{SecureRandom.hex(8)}", timeout: 300)).to be true
      expect(seconds_ahead(storage, 'workflow_instances', 'lock_expires_at', iid)).to be_within(30).of(300)
      expect(storage.find_stale_locked_workflows(stale_threshold_seconds: 0).map { |r| r[:instance_id] })
        .not_to include(iid)

      storage.subscribe_to_channel(instance_id: iid, channel: 'tz', mode: 'broadcast',
                                   activity_id: 'receive:tz:1', timeout_at: Time.now.utc + 3600)
      expect(seconds_ahead(storage, 'channel_subscriptions', 'timeout_at', iid)).to be_within(30).of(3600)
      expect(storage.find_timed_out_subscriptions.map { |s| s[:instance_id] }).not_to include(iid)
    end

    it 'reads database-defaulted timestamps on the same clock as its own' do
      storage.db[:channel_messages].insert(channel: 'tz-default', message_id: SecureRandom.uuid,
                                           data_type: 'json', data: '{}')
      published_at = storage.db[:channel_messages].where(channel: 'tz-default').get(:published_at)
      expect(published_at).to be_within(60).of(Time.now.utc)
    end
  end

  context 'with PostgreSQL whose default zone is Asia/Tokyo' do
    before(:all) do
      @container = start_tz_container(
        'postgres:16-alpine',
        env: { 'POSTGRES_USER' => 'shikibu', 'POSTGRES_PASSWORD' => 'shikibu_test', 'POSTGRES_DB' => 'shikibu_test' },
        port: 5432, command: %w[postgres -c timezone=Asia/Tokyo]
      )
      @url = "postgres://shikibu:shikibu_test@127.0.0.1:#{@container.mapped_port(5432)}/shikibu_test"
      wait_for_database(@url)
    end

    after(:all) { stop_tz_container(@container) }

    let(:database_url) { @url }

    include_examples 'clock agreement', 'SHOW TIME ZONE', 'UTC'
  end

  context 'with MySQL whose default zone is +09:00' do
    before(:all) do
      @container = start_tz_container(
        'mysql:8.0',
        env: { 'MYSQL_ROOT_PASSWORD' => 'root', 'MYSQL_DATABASE' => 'shikibu_test',
               'MYSQL_USER' => 'shikibu', 'MYSQL_PASSWORD' => 'shikibu_test' },
        port: 3306, command: ['--default-time-zone=+09:00']
      )
      @url = "mysql2://shikibu:shikibu_test@127.0.0.1:#{@container.mapped_port(3306)}/shikibu_test"
      wait_for_database(@url)
    end

    after(:all) { stop_tz_container(@container) }

    let(:database_url) { @url }

    include_examples 'clock agreement', 'SELECT @@session.time_zone', '+00:00'

    it 'runs sessions and transactions at READ COMMITTED' do
      storage = Shikibu::Storage::SequelStorage.new(database_url, auto_migrate: true)
      isolation = -> { storage.db.fetch('SELECT @@transaction_isolation AS i').single_value }
      expect(isolation.call).to eq('READ-COMMITTED')
      storage.transaction { expect(isolation.call).to eq('READ-COMMITTED') }
    ensure
      storage&.close
    end
  end
end
