# frozen_string_literal: true

require 'spec_helper'
require 'pg'
require 'mysql2'

# SEMANTICS §9: an activity attempt that a deadlock aborted (PostgreSQL
# 40P01, MySQL 1213) runs again in a new transaction, up to 10 times, and a
# restart is not a retry. A step that a deadlock aborted ends the run (§2a),
# which a later run replays.

$dr_calls = Hash.new(0)
$dr_attempts = []
$dr_retries = 0
$dr_deadlock = nil
$dr_holding = nil

# Hooks object: records the attempts that start and counts retries
class DrHooks
  %i[on_activity_complete on_activity_failed on_event_received on_event_sent on_workflow_cancelled
     on_workflow_complete on_workflow_failed on_workflow_start].each do |hook|
    define_method(hook) { nil }
  end

  def on_activity_start = ->(_instance_id, _activity_id, _name, attempt) { $dr_attempts << attempt }
  def on_activity_retry = ->(*) { $dr_retries += 1 }
end

# The driver errors of a deadlock, as each database raises them
DR_DEADLOCKS = {
  'PostgreSQL (40P01)' => -> { PG::TRDeadlockDetected.new('ERROR:  deadlock detected') },
  'MySQL (1213)' => lambda {
    Mysql2::Error.new('Deadlock found when trying to get lock; try restarting transaction', nil, 1213, '40001')
  }
}.freeze

# A retry policy that allows retries: a restart counted as one would show
DR_RETRIES = Shikibu::RetryPolicy.new(max_attempts: 5, base_delay: 0.001)

class DrRestartWorkflow < Shikibu::Workflow
  workflow_name 'dr_restart'

  def execute
    activity(:deadlocked, retry_policy: DR_RETRIES) do
      $dr_calls[:deadlocked] += 1
      raise $dr_deadlock.call if $dr_calls[:deadlocked] <= 3

      :ok
    end
  end
end

class DrAlwaysWorkflow < Shikibu::Workflow
  workflow_name 'dr_always'

  def execute
    activity(:always, retry_policy: Shikibu::RetryPolicy.none) do
      $dr_calls[:always] += 1
      raise $dr_deadlock.call
    end
  end
end

class DrStepWorkflow < Shikibu::Workflow
  workflow_name 'dr_step'

  def execute
    publish 'dr-step', { n: 1 }
    :published
  end
end

# Publishes to two channels, first and then second, in one activity. Its
# first attempt waits after the first publish until the other instance holds
# its own first channel.
class DrOppositeOrderWorkflow < Shikibu::Workflow
  workflow_name 'dr_opposite_order'

  def execute(first:, second:)
    activity(:publish_both, retry_policy: DR_RETRIES) do
      $dr_calls[first] += 1
      publish first, ctx.instance_id
      if $dr_calls[first] == 1
        $dr_holding[first] << true
        $dr_holding[second].pop(timeout: 10)
      end
      publish second, ctx.instance_id
      :ok
    end
  end
end

RSpec.describe 'Deadlocks' do
  let(:app) do
    Shikibu::App.new(database_url: TestDatabase.url, service_name: 'deadlock-restart', auto_migrate: true,
                     hooks: DrHooks.new, use_listen_notify: false)
  end
  let(:storage) { app.storage }

  before do
    Shikibu.clear_registry!
    $dr_calls = Hash.new(0)
    $dr_attempts = []
    $dr_retries = 0
    [DrRestartWorkflow, DrAlwaysWorkflow, DrStepWorkflow, DrOppositeOrderWorkflow].each { |w| app.register(w) }
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  DR_DEADLOCKS.each do |database, deadlock|
    context "of #{database}" do
      before { $dr_deadlock = deadlock }

      it 'restart the activity attempt in a new transaction without counting a retry' do
        app.start_workflow(DrRestartWorkflow, instance_id: 'dr-restart')

        expect(app.get_status('dr-restart')).to eq('completed')
        expect($dr_calls[:deadlocked]).to eq(4)
        expect($dr_attempts).to eq([1])
        expect($dr_retries).to eq(0)
        expect(storage.get_history('dr-restart').map { |h| h[:event_type] })
          .to eq([Shikibu::EventType::ACTIVITY_COMPLETED])
      end

      it "restart an attempt at most 10 times, and then are the activity's failure" do
        expect { app.start_workflow(DrAlwaysWorkflow, instance_id: 'dr-always') }.to raise_error(StandardError)

        expect($dr_calls[:always]).to eq(11)
        expect(app.get_status('dr-always')).to eq('failed')
        expect(storage.get_history('dr-always').map { |h| h[:event_type] })
          .to eq([Shikibu::EventType::ACTIVITY_FAILED, Shikibu::EventType::WORKFLOW_FAILED])
      end

      # A guard: the step neither records the error nor runs again in the run
      it 'end the run when they abort a step, which a later run replays' do
        publishes = 0
        allow(storage).to receive(:publish_message).and_wrap_original do |original, **kwargs|
          publishes += 1
          raise Sequel.convert_exception_class(deadlock.call, Sequel::SerializationFailure) if publishes == 1

          original.call(**kwargs)
        end

        expect { app.start_workflow(DrStepWorkflow, instance_id: 'dr-step') }.not_to raise_error
        expect(app.get_status('dr-step')).to eq('running')
        expect(storage.get_history('dr-step')).to be_empty
        expect(publishes).to eq(1)

        app.resume_workflow('dr-step')
        expect(app.get_status('dr-step')).to eq('completed')
        expect(storage.db[:channel_messages].where(channel: 'dr-step').count).to eq(1)
      end
    end
  end

  # Two activities that publish to two channels in opposite orders deadlock
  # on the channels' insert locks (ChannelLockOps). The database aborts one;
  # its attempt runs again, waits for the other one's commit, and completes.
  it 'restart the attempt that a real deadlock between two activities aborted' do
    skip 'PostgreSQL and MySQL only: SQLite has one writer' if storage.db.database_type == :sqlite

    $dr_holding = { 'dr-a' => Queue.new, 'dr-b' => Queue.new }
    runs = { 'dr-ab' => %w[dr-a dr-b], 'dr-ba' => %w[dr-b dr-a] }.map do |instance_id, (first, second)|
      Thread.new { app.start_workflow(DrOppositeOrderWorkflow, instance_id: instance_id, first: first, second: second) }
    end
    expect(runs.map { |run| run.join(30) }).to all(be_truthy)

    expect(%w[dr-ab dr-ba].map { |iid| app.get_status(iid) }).to eq(%w[completed completed])
    calls = $dr_calls.slice('dr-a', 'dr-b')
    expect(calls.values.sort).to eq([1, 2]), "attempts per first channel: #{calls} (one restart expected)"
    expect($dr_retries).to eq(0)
    %w[dr-a dr-b].each do |channel|
      expect(storage.db[:channel_messages].where(channel: channel).order(:id).select_map(:data).map { JSON.parse(_1) })
        .to contain_exactly('dr-ab', 'dr-ba')
    end
  end
end
