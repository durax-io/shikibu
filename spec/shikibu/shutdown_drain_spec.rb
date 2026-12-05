# frozen_string_literal: true

# Shutdown stops admitted runs at their next uncached unit of work, while a
# positive drain timeout lets their current activity finish and their durable
# waits register. These runs execute in the caller's thread without app.start,
# the web-process shape the admission counter also has to cover.
class ShutdownControlledWorkflow < Shikibu::Workflow
  workflow_name 'shutdown_controlled'

  def execute(mode:, task_id: nil)
    activity(:gate, retry_policy: Shikibu::RetryPolicy.none) do
      $shutdown_gate_started << true
      $shutdown_gate_release.pop
      'gate-done'
    end

    case mode
    when 'activity'
      activity(:after_gate, retry_policy: Shikibu::RetryPolicy.none) do
        $shutdown_after_work += 1
        'after'
      end
    when 'step'
      publish 'shutdown-step-channel', { ran: true }
    when 'receive'
      receive 'shutdown-receive-channel'
    when 'colon_receive'
      subscribe 'shutdown:colon-channel'
      receive 'shutdown:colon-channel'
    when 'wait_task'
      Shikibu::Tasks.wait_task(ctx, task_id)
    when 'complete'
      { completed: true }
    end
  end
end

class ShutdownProbeWorkflow < Shikibu::Workflow
  workflow_name 'shutdown_probe'

  def execute
    activity(:probe, retry_policy: Shikibu::RetryPolicy.none) do
      $shutdown_probe_before << ctx.stop_requested?
      $shutdown_gate_started << true
      $shutdown_gate_release.pop
      $shutdown_probe_after << ctx.stop_requested?
      'probe-done'
    end

    activity(:after_probe, retry_policy: Shikibu::RetryPolicy.none) { 'never' }
  end
end

class ShutdownQuickWorkflow < Shikibu::Workflow
  workflow_name 'shutdown_quick'

  def execute
    activity(:quick, retry_policy: Shikibu::RetryPolicy.none) do
      $shutdown_quick_runs += 1
      'quick'
    end
    { done: true }
  end
end

RSpec.describe 'shutdown drain and stopping runs' do
  let(:app) do
    Shikibu::App.new(database_url: TestDatabase.url, service_name: 'shutdown-drain-test',
                     auto_migrate: true, shutdown_drain_timeout: 5)
  end

  before do
    Shikibu.clear_registry!
    [ShutdownControlledWorkflow, ShutdownProbeWorkflow, ShutdownQuickWorkflow].each do |workflow|
      app.register(workflow)
    end
    $shutdown_gate_started = Queue.new
    $shutdown_gate_release = Queue.new
    $shutdown_after_work = 0
    $shutdown_quick_runs = 0
    $shutdown_probe_before = Queue.new
    $shutdown_probe_after = Queue.new
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def pop_queue(queue, timeout: 1.5)
    deadline = Time.now + timeout
    loop do
      return queue.pop(true)
    rescue ThreadError
      raise 'timed out waiting for workflow coordination queue' if Time.now > deadline

      sleep 0.01
    end
  end

  def start_controlled_run(instance_id:, mode:, task_id: nil)
    thread = Thread.new do
      app.start_workflow(ShutdownControlledWorkflow, instance_id: instance_id, mode: mode, task_id: task_id)
    end
    thread.report_on_exception = false
    pop_queue($shutdown_gate_started)
    thread
  end

  def begin_shutdown
    Thread.new { app.shutdown }.tap { |thread| thread.report_on_exception = false }
  end

  def finish_run_and_shutdown(run_thread, shutdown_thread)
    $shutdown_gate_release << true
    raise 'workflow run did not end' unless run_thread.join(5)
    raise 'shutdown did not end' unless shutdown_thread.join(5)
  end

  def verification_storage
    Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: false)
  end

  def with_verification_storage
    storage = verification_storage
    yield storage
  ensure
    storage&.close
  end

  def instance_row(instance_id)
    with_verification_storage { |storage| storage.get_instance(instance_id) }
  end

  def history_rows(instance_id)
    with_verification_storage { |storage| storage.get_history(instance_id) }
  end

  it 'finishes the activity in progress, records it, and stops before the next activity' do
    run_thread = start_controlled_run(instance_id: 'sd-activity', mode: 'activity')
    shutdown_thread = begin_shutdown
    sleep 0.1
    expect(shutdown_thread).to be_alive

    finish_run_and_shutdown(run_thread, shutdown_thread)

    row = instance_row('sd-activity')
    expect(row[:status]).to eq(Shikibu::Status::RUNNING)
    expect(row[:locked_by]).to be_nil
    events = history_rows('sd-activity')
    expect(events.map { |event| event[:activity_id] }).to eq(['gate:1'])
    expect(events.first[:event_type]).to eq(Shikibu::EventType::ACTIVITY_COMPLETED)
    expect(events.first[:data][:result]).to eq('gate-done')
    expect($shutdown_after_work).to eq(0)
  end

  it 'stops a recorded kernel step that history does not answer' do
    run_thread = start_controlled_run(instance_id: 'sd-step', mode: 'step')
    shutdown_thread = begin_shutdown
    sleep 0.1
    expect(shutdown_thread).to be_alive

    finish_run_and_shutdown(run_thread, shutdown_thread)

    expect(instance_row('sd-step')[:status]).to eq(Shikibu::Status::RUNNING)
    expect(instance_row('sd-step')[:locked_by]).to be_nil
    expect(history_rows('sd-step').map { |event| event[:activity_id] }).to eq(['gate:1'])
    with_verification_storage do |storage|
      expect(storage.db[:channel_messages].where(channel: 'shutdown-step-channel').count).to eq(0)
    end
  end

  it 'lets a blocking receive register while stopping and leaves the instance waiting' do
    run_thread = start_controlled_run(instance_id: 'sd-receive', mode: 'receive')
    shutdown_thread = begin_shutdown
    sleep 0.1
    expect(shutdown_thread).to be_alive

    finish_run_and_shutdown(run_thread, shutdown_thread)

    row = instance_row('sd-receive')
    expect(row[:status]).to eq(Shikibu::Status::WAITING_FOR_MESSAGE)
    expect(row[:locked_by]).to be_nil
    with_verification_storage do |storage|
      subscription = storage.db[:channel_subscriptions]
                            .where(instance_id: 'sd-receive', channel: 'shutdown-receive-channel')
                            .first
      expect(subscription).not_to be_nil
      expect(subscription[:activity_id]).to eq('receive:shutdown-receive-channel:1')
    end
  end

  it 'lets a subscribe whose privacy check is a recorded step register a receive while stopping' do
    run_thread = start_controlled_run(instance_id: 'sd-colon-receive', mode: 'colon_receive')
    shutdown_thread = begin_shutdown
    sleep 0.1

    finish_run_and_shutdown(run_thread, shutdown_thread)

    row = instance_row('sd-colon-receive')
    expect(row[:status]).to eq(Shikibu::Status::WAITING_FOR_MESSAGE)
    expect(row[:locked_by]).to be_nil
  end

  it 'lets wait_task run its decision steps and register its wait while stopping' do
    app.storage.post_task(task_id: 'sd-task-1', channel: 'sd-tasks', data: '{}')
    run_thread = start_controlled_run(instance_id: 'sd-wait-task', mode: 'wait_task', task_id: 'sd-task-1')
    shutdown_thread = begin_shutdown
    sleep 0.1
    expect(shutdown_thread).to be_alive

    finish_run_and_shutdown(run_thread, shutdown_thread)

    row = instance_row('sd-wait-task')
    expect(row[:status]).to eq(Shikibu::Status::WAITING_FOR_MESSAGE)
    expect(row[:locked_by]).to be_nil
    activity_ids = history_rows('sd-wait-task').map { |event| event[:activity_id] }
    expect(activity_ids).to include('gate:1', 'get_task:1')
    with_verification_storage do |storage|
      subscription = storage.db[:channel_subscriptions]
                            .where(instance_id: 'sd-wait-task', channel: 'sd-tasks:tasks')
                            .first
      expect(subscription).not_to be_nil
      expect(subscription[:activity_id]).to eq('receive:sd-tasks:tasks:1')
    end
  end

  it 'reports stop_requested? as false before shutdown and true once shutdown begins' do
    thread = Thread.new { app.start_workflow(ShutdownProbeWorkflow, instance_id: 'sd-probe') }
    thread.report_on_exception = false
    pop_queue($shutdown_gate_started)
    shutdown_thread = begin_shutdown
    sleep 0.1
    expect(shutdown_thread).to be_alive

    finish_run_and_shutdown(thread, shutdown_thread)

    expect(pop_queue($shutdown_probe_before)).to be(false)
    expect(pop_queue($shutdown_probe_after)).to be(true)
    expect(instance_row('sd-probe')[:status]).to eq(Shikibu::Status::RUNNING)
  end

  it 'stores start_workflow input during shutdown without admitting its first run' do
    run_thread = start_controlled_run(instance_id: 'sd-blocker', mode: 'activity')
    shutdown_thread = begin_shutdown
    sleep 0.1
    expect(shutdown_thread).to be_alive

    quick_id = app.start_workflow(ShutdownQuickWorkflow, instance_id: 'sd-quick')
    expect(quick_id).to eq('sd-quick')
    expect($shutdown_quick_runs).to eq(0)

    finish_run_and_shutdown(run_thread, shutdown_thread)

    row = instance_row('sd-quick')
    expect(row[:status]).to eq(Shikibu::Status::RUNNING)
    expect(row[:locked_by]).to be_nil
    expect(row[:output_data]).to be_nil
    expect(history_rows('sd-quick')).to be_empty
  end

  it 'waits for a run in progress and returns as soon as the run ends' do
    run_thread = start_controlled_run(instance_id: 'sd-drain', mode: 'activity')
    shutdown_thread = begin_shutdown
    sleep 0.1
    expect(shutdown_thread).to be_alive

    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    finish_run_and_shutdown(run_thread, shutdown_thread)
    elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started

    expect(elapsed).to be < 2
    expect(instance_row('sd-drain')[:status]).to eq(Shikibu::Status::RUNNING)
  end

  it 'does not wait for a blocked run beyond the joins with the default drain timeout of zero' do
    no_drain_app = Shikibu::App.new(database_url: TestDatabase.url, service_name: 'shutdown-no-drain-test',
                                    auto_migrate: true)
    begin
      thread = Thread.new do
        no_drain_app.start_workflow(ShutdownControlledWorkflow, instance_id: 'sd-no-drain', mode: 'activity')
      end
      thread.report_on_exception = false
      pop_queue($shutdown_gate_started)

      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      no_drain_app.shutdown
      elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started

      expect(elapsed).to be < 1
      expect(no_drain_app.stopping?).to be(true)
    ensure
      $shutdown_gate_release << true
      thread&.join(5)
      no_drain_app.shutdown
    end
  end

  it 'still emits a DOWN when a run completes during the drain' do
    app.storage.save_workflow_definition(workflow_name: 'shutdown_watcher', source_hash: 'watcher-hash',
                                         source_code: '')
    app.storage.create_instance(instance_id: 'sd-watcher', workflow_name: 'shutdown_watcher',
                                source_hash: 'watcher-hash', owner_service: 'test', input_data: {},
                                status: Shikibu::Status::WAITING_FOR_MESSAGE)
    run_thread = start_controlled_run(instance_id: 'sd-target', mode: 'complete')
    app.storage.monitor_actor('sd-watcher', 'sd-target', 'sd-down')

    shutdown_thread = begin_shutdown
    sleep 0.1
    expect(shutdown_thread).to be_alive
    finish_run_and_shutdown(run_thread, shutdown_thread)

    expect(instance_row('sd-target')[:status]).to eq(Shikibu::Status::COMPLETED)
    with_verification_storage do |storage|
      messages = storage.db[:channel_messages].where(channel: 'sd-down').all
      expect(messages.length).to eq(1)
      expect(JSON.parse(messages.first[:data])).to include('type' => 'DOWN', 'actor' => 'sd-target',
                                                           'status' => 'completed')
    end
  end
end
