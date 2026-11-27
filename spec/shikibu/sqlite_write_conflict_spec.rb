# frozen_string_literal: true

require 'spec_helper'
require 'tmpdir'

$wc_attempts = Hash.new(0)
$wc_retries = 0
$wc_writer = nil

# Hooks object: counts retries (the other hooks are not set)
class WcHooks
  %i[on_activity_complete on_activity_failed on_activity_start on_event_received on_event_sent
     on_workflow_cancelled on_workflow_complete on_workflow_failed on_workflow_start].each do |hook|
    define_method(hook) { nil }
  end

  def on_activity_retry = ->(*) { $wc_retries += 1 }
end

# Reads first, then another connection writes before this attempt's own
# write (the history record): SQLITE_BUSY_SNAPSHOT on the first attempt.
class WcReadFirstWorkflow < Shikibu::Workflow
  workflow_name 'wc_read_first'

  def execute
    activity(:read_first, retry_policy: Shikibu::RetryPolicy.none) do
      $wc_attempts[:read_first] += 1
      ctx.storage.db[:workflow_instances].count
      $wc_writer&.call
      $wc_writer = nil
      :done
    end
  end
end

class WcRestartWorkflow < Shikibu::Workflow
  workflow_name 'wc_restart'

  def execute
    activity(:conflicting, retry_policy: Shikibu::RetryPolicy.none) do
      $wc_attempts[:conflicting] += 1
      raise SQLite3::BusyException, 'database is locked' if $wc_attempts[:conflicting] <= 3

      :ok
    end
  end
end

class WcAlwaysBusyWorkflow < Shikibu::Workflow
  workflow_name 'wc_always_busy'

  def execute
    activity(:always_busy, retry_policy: Shikibu::RetryPolicy.none) do
      $wc_attempts[:always_busy] += 1
      raise SQLite3::BusyException, 'database is locked'
    end
  end
end

class WcNestedWorkflow < Shikibu::Workflow
  workflow_name 'wc_nested'

  def execute
    activity(:outer, retry_policy: Shikibu::RetryPolicy.none) do
      $wc_attempts[:outer] += 1
      # The nested activity has no retry policy of its own: its conflict is
      # the outer attempt's error and restarts the outer attempt as a whole.
      activity(:inner) do
        $wc_attempts[:inner] += 1
        raise SQLite3::BusyException, 'database is locked' if $wc_attempts[:inner] == 1

        :inner_ok
      end
    end
  end
end

RSpec.describe 'SQLite write conflicts and WAL' do
  let(:dir) { Dir.mktmpdir('shikibu-wal') }
  let(:url) { "sqlite://#{dir}/wc.db" }
  let(:app) do
    Shikibu::App.new(database_url: url, service_name: 'wc', auto_migrate: true, hooks: WcHooks.new)
  end
  let(:storage) { app.storage }

  before do
    # spec/support/multidb.rb re-points every SQLite URL at another database
    skip 'SQLite only' unless storage.db.database_type == :sqlite

    Shikibu.clear_registry!
    $wc_attempts = Hash.new(0)
    $wc_retries = 0
    $wc_writer = nil
    [WcReadFirstWorkflow, WcRestartWorkflow, WcAlwaysBusyWorkflow, WcNestedWorkflow].each { |w| app.register(w) }
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    FileUtils.rm_rf(dir)
  end

  it 'runs file databases in WAL mode and in-memory ones as they are' do
    expect(storage.db.fetch('PRAGMA journal_mode').first[:journal_mode]).to eq('wal')

    memory = Shikibu::Storage::SequelStorage.new('sqlite::memory:')
    expect(memory.db.fetch('PRAGMA journal_mode').first[:journal_mode]).to eq('memory')
    memory.close
  end

  it 'does not hold up a write on another connection while a deferred transaction has only read' do
    other = Shikibu::Storage::SequelStorage.new(url)
    reader_ready = Queue.new
    release = Queue.new
    reader = Thread.new do
      storage.db.transaction do
        storage.db[:workflow_instances].count
        reader_ready << true
        release.pop
      end
    end
    reader_ready.pop

    writer = Thread.new do
      other.save_workflow_definition(workflow_name: 'wc_other', source_hash: 'h', source_code: '')
    end
    finished = writer.join(2)
    release << true # let the reader end before the expectation can fail
    reader.join
    writer.join
    other.close
    expect(finished).not_to be_nil
  end

  it 'lets a read-first activity race a writer on another connection and still succeed' do
    other = Shikibu::Storage::SequelStorage.new(url)
    $wc_writer = lambda {
      Thread.new do
        other.save_workflow_definition(workflow_name: 'wc_other', source_hash: 'h', source_code: '')
      end.join
    }

    app.start_workflow(WcReadFirstWorkflow, instance_id: 'wc-race')

    expect(app.get_status('wc-race')).to eq('completed')
    expect($wc_attempts[:read_first]).to eq(2)
    other.close
  end

  it 'restarts a busy attempt without counting it as a retry' do
    app.start_workflow(WcRestartWorkflow, instance_id: 'wc-restart')

    expect(app.get_status('wc-restart')).to eq('completed')
    expect($wc_attempts[:conflicting]).to eq(4)
    expect($wc_retries).to eq(0)
    history = storage.get_history('wc-restart')
    expect(history.map { |h| h[:event_type] }).to eq([Shikibu::EventType::ACTIVITY_COMPLETED])
  end

  it 'restarts at most 10 times, then the error is the activity\'s failure' do
    expect { app.start_workflow(WcAlwaysBusyWorkflow, instance_id: 'wc-busy') }.to raise_error(Sequel::DatabaseError)

    expect($wc_attempts[:always_busy]).to eq(11)
    expect(app.get_status('wc-busy')).to eq('failed')
    expect(storage.get_history('wc-busy').map { |h| h[:event_type] }).to include(Shikibu::EventType::ACTIVITY_FAILED)
  end

  it 'restarts only the outer attempt when a nested activity conflicts' do
    app.start_workflow(WcNestedWorkflow, instance_id: 'wc-nested')

    expect(app.get_status('wc-nested')).to eq('completed')
    expect($wc_attempts[:outer]).to eq(2)
    expect($wc_attempts[:inner]).to eq(2)
    expect($wc_retries).to eq(0)
    expect(storage.get_history('wc-nested').map { |h| h[:event_type] })
      .not_to include(Shikibu::EventType::ACTIVITY_FAILED)
  end
end
