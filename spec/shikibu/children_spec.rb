# frozen_string_literal: true

require 'spec_helper'

class ChildEcho < Shikibu::Workflow
  workflow_name 'child_echo'
  def execute(value: nil)
    { value: value }
  end
end

class ChildSleeper < Shikibu::Workflow
  workflow_name 'child_sleeper'
  def execute
    sleep 10
    {}
  end
end

class ChildFails < Shikibu::Workflow
  workflow_name 'child_fails'
  def execute
    raise 'child broke'
  end
end

class ChildParent < Shikibu::Workflow
  workflow_name 'child_parent'
  def execute(mode: 'execute', child_id: nil)
    case mode
    when 'execute'
      execute_child(ChildEcho, { value: 41 })
    when 'start_then_result'
      child = start_child(ChildEcho, { value: 42 }, instance_id: child_id)
      first = child.result
      second = child.result
      { first: first, second: second }
    when 'failed'
      execute_child(ChildFails)
    when 'link_only'
      child = start_child(ChildSleeper)
      { child: child.instance_id }
    when 'watch_only'
      child = start_child(ChildSleeper, nil, detached: true)
      { child: child.instance_id }
    when 'fail_after_start'
      start_child(ChildSleeper)
      raise 'parent broke'
    when 'duplicate'
      start_child(ChildEcho, nil, instance_id: child_id)
    end
  end
end

# ---- romancy children_test.go ports ----

class ChildReverseEcho < Shikibu::Workflow
  workflow_name 'child_reverse_echo'
  def execute(instruction: nil)
    "done:#{instruction}"
  end
end

class ChildReverseParent < Shikibu::Workflow
  workflow_name 'child_reverse_parent'
  def execute
    a = start_child(ChildReverseEcho, { instruction: 'a' })
    b = start_child(ChildReverseEcho, { instruction: 'b' })
    c = start_child(ChildReverseEcho, { instruction: 'c' })
    rc = c.result
    rb = b.result
    ra = a.result
    "#{rc},#{rb},#{ra}"
  end
end

class ChildEarlyEcho < Shikibu::Workflow
  workflow_name 'child_early_echo'
  def execute(instruction: nil)
    "early:#{instruction}"
  end
end

class ChildEarlyParent < Shikibu::Workflow
  workflow_name 'child_early_parent'
  def execute(instruction: nil)
    handle = start_child(ChildEarlyEcho, { instruction: instruction })
    activity :child_delay_before_result do
      Kernel.sleep 0.15
      'waited'
    end
    handle.result
  end
end

class ChildReplayWait < Shikibu::Workflow
  workflow_name 'child_replay_wait'
  def execute
    subscribe 'child-replay-release', mode: :broadcast
    msg = receive('child-replay-release')
    "child:#{msg.data}"
  end
end

class ChildReplayParent < Shikibu::Workflow
  workflow_name 'child_replay_parent'
  def execute
    execute_child(ChildReplayWait, nil)
  end
end

class ChildExistingEcho < Shikibu::Workflow
  workflow_name 'child_existing_echo'
  def execute(instruction: nil)
    instruction
  end
end

class ChildExistingParent < Shikibu::Workflow
  workflow_name 'child_existing_parent'
  def execute
    begin
      start_child(ChildExistingEcho, { instruction: 'x' }, instance_id: 'child-existing-id')
      raise 'start_child did not raise'
    rescue Shikibu::InstanceExistsError
      # the recorded error code replays as this class
    end
    subscribe 'child-existing-release', mode: :broadcast
    receive('child-existing-release')
    'exists-ok'
  end
end

class ChildColonEcho < Shikibu::Workflow
  workflow_name 'child_colon_echo'
  def execute(instruction: nil)
    "colon:#{instruction}"
  end
end

class ChildColonParent < Shikibu::Workflow
  workflow_name 'child_colon_parent'
  def execute(instruction: nil)
    execute_child(ChildColonEcho, { instruction: instruction }, instance_id: 'order:42:charge')
  end
end

class ChildFailingBoom < Shikibu::Workflow
  workflow_name 'child_failing_boom'
  def execute
    raise 'boom child'
  end
end

class ChildFailingParent < Shikibu::Workflow
  workflow_name 'child_failing_parent'
  def execute
    execute_child(ChildFailingBoom, nil)
    'no error raised'
  rescue Shikibu::ChildWorkflowError => e
    "#{e.status}|#{e.message}"
  end
end

class ChildCancellable < Shikibu::Workflow
  workflow_name 'child_cancellable'
  def execute
    subscribe 'child-cancel-release', mode: :broadcast
    receive('child-cancel-release')
    'released'
  end
end

class ChildCancellableParent < Shikibu::Workflow
  workflow_name 'child_cancellable_parent'
  def execute
    execute_child(ChildCancellable, nil, instance_id: 'child-cancel-target')
    'no error raised'
  rescue Shikibu::ChildWorkflowCancelledError => e
    return 'wrong child error' unless e.instance_id == 'child-cancel-target' && e.status == 'cancelled'

    'cancelled-ok'
  end
end

class ChildBlockingLinked < Shikibu::Workflow
  workflow_name 'child_blocking_linked'
  def execute
    subscribe 'linked-cancel-release', mode: :broadcast
    receive('linked-cancel-release')
    'released'
  end
end

class ParentCancelLinked < Shikibu::Workflow
  workflow_name 'parent_cancel_linked'
  def execute
    execute_child(ChildBlockingLinked, nil, instance_id: 'linked-child-cancelled-with-parent')
  end
end

class ChildBlockingDetached < Shikibu::Workflow
  workflow_name 'child_blocking_detached'
  def execute
    subscribe 'detached-cancel-release', mode: :broadcast
    receive('detached-cancel-release')
    'released'
  end
end

class ParentCancelDetached < Shikibu::Workflow
  workflow_name 'parent_cancel_detached'
  def execute
    execute_child(ChildBlockingDetached, nil, instance_id: 'detached-child-survives-parent', detached: true)
  end
end

class ChildBlockingLocked < Shikibu::Workflow
  workflow_name 'child_blocking_locked'
  def execute
    subscribe 'linked-locked-release', mode: :broadcast
    receive('linked-locked-release')
    'released'
  end
end

class ParentLockedLinked < Shikibu::Workflow
  workflow_name 'parent_locked_linked'
  def execute
    execute_child(ChildBlockingLocked, nil, instance_id: 'linked-child-locked-when-parent-ends')
  end
end

class ChildRecurBlocking < Shikibu::Workflow
  workflow_name 'child_recur_blocking'
  def execute
    subscribe 'recur-child-release', mode: :broadcast
    receive('recur-child-release')
    'released'
  end
end

class RecurLinkedParent < Shikibu::Workflow
  workflow_name 'recur_linked_parent'
  def execute(count: 0)
    if count.zero?
      start_child(ChildRecurBlocking, nil, instance_id: 'recur-linked-child')
      recur(count: 1)
    end
    subscribe 'recur-parent-never', mode: :broadcast
    receive('recur-parent-never')
    'never'
  end
end

class MonitorPromptTarget < Shikibu::Workflow
  workflow_name 'monitor_prompt_target'
  def execute
    'done'
  end
end

class MonitorPromptWatcher < Shikibu::Workflow
  workflow_name 'monitor_prompt_watcher'
  def execute(target: nil)
    subscribe 'monitor-prompt-down', mode: :direct
    Shikibu::Actors.monitor(ctx, target, 'monitor-prompt-down')
    msg = receive('monitor-prompt-down', mode: :direct)
    msg.data['status'] || msg.data[:status]
  end
end

RSpec.describe 'Child workflows' do
  let(:app) do
    Shikibu::App.new(database_url: TestDatabase.url, service_name: 'children-test', auto_migrate: true,
                     workflow_poll_interval: 0.02, message_check_interval: 0.02, timer_check_interval: 0.02)
  end

  before do
    Shikibu.clear_registry!
    [ChildEcho, ChildSleeper, ChildFails, ChildParent].each { |workflow| app.register(workflow) }
    app.start
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def wait_for_status(app, instance_id, *statuses, timeout: 4)
    deadline = Time.now + timeout
    loop do
      status = app.get_status(instance_id)
      return status if statuses.include?(status)
      raise "timed out waiting for #{instance_id}; last status #{status}" if Time.now > deadline

      sleep 0.02
    end
  end

  it 'execute_child returns the child output promptly' do
    started = Time.now
    parent = app.start_workflow(ChildParent, mode: 'execute')
    expect(wait_for_status(app, parent, Shikibu::Status::COMPLETED)).to eq('completed')
    expect(Time.now - started).to be < 2
    expect(app.get_result(parent)[:output]).to eq(value: 41)
  end

  it 'returns the same outcome for repeated result calls without new child_result steps' do
    parent = app.start_workflow(ChildParent, mode: 'start_then_result')
    wait_for_status(app, parent, Shikibu::Status::COMPLETED)
    expect(app.get_result(parent)[:output][:first]).to eq(value: 42)
    expect(app.get_result(parent)[:output][:second]).to eq(value: 42)
    steps = app.storage.get_history(parent).select { |row| row[:activity_id].start_with?('shikibu.child_result') }
    expect(steps.length).to eq(1)
  end

  it 'maps a failed child to ChildWorkflowFailedError with instance id, status and message' do
    parent = app.start_workflow(ChildParent, mode: 'failed')
    wait_for_status(app, parent, Shikibu::Status::FAILED)
    event = app.storage.get_history(parent).reverse.find { |row| row[:event_type] == Shikibu::EventType::WORKFLOW_FAILED }
    expect(event[:data][:error_type]).to eq('Shikibu::ChildWorkflowFailedError')
    expect(event[:data][:error_message]).to include('child broke')
  end

  it 'cancels a linked child promptly when the parent completes' do
    parent = app.start_workflow(ChildParent, mode: 'link_only')
    wait_for_status(app, parent, Shikibu::Status::COMPLETED)
    child = app.get_result(parent)[:output][:child]
    expect(wait_for_status(app, child, Shikibu::Status::CANCELLED, timeout: 1)).to eq('cancelled')
  end

  it 'cancels a linked child when the parent fails' do
    parent = nil
    begin
      parent = app.start_workflow(ChildParent, mode: 'fail_after_start')
    rescue RuntimeError
      parent = app.storage.list_instances(limit: 10, workflow_name: 'child_parent').first[:instance_id]
    end
    wait_for_status(app, parent, Shikibu::Status::FAILED)
    child_row = app.storage.list_instances(limit: 10, workflow_name: 'child_sleeper').first
    expect(wait_for_status(app, child_row[:instance_id], Shikibu::Status::CANCELLED, timeout: 1)).to eq('cancelled')
  end

  it 'lets a detached child survive the parent' do
    parent = app.start_workflow(ChildParent, mode: 'watch_only')
    wait_for_status(app, parent, Shikibu::Status::COMPLETED)
    child = app.get_result(parent)[:output][:child]
    sleep 0.15
    expect(app.get_status(child)).to eq(Shikibu::Status::WAITING_FOR_TIMER)
  end

  it 'records instance_exists for a duplicate caller-given child id and replays it as that class' do
    app.storage.save_workflow_definition(workflow_name: 'child_echo', source_hash: ChildEcho.source_hash,
                                         source_code: '')
    app.storage.create_instance(instance_id: 'taken-child', workflow_name: 'child_echo',
                                source_hash: ChildEcho.source_hash, owner_service: 'test', input_data: {},
                                status: Shikibu::Status::RUNNING)
    parent = nil
    begin
      parent = app.start_workflow(ChildParent, mode: 'duplicate', child_id: 'taken-child')
    rescue Shikibu::InstanceExistsError
      parent = app.storage.list_instances(limit: 10, workflow_name: 'child_parent').first[:instance_id]
    end
    wait_for_status(app, parent, Shikibu::Status::FAILED)
    step = app.storage.get_history(parent).find { |row| row[:activity_id].start_with?('shikibu.start_child') }
    expect(step[:event_type]).to eq(Shikibu::EventType::ACTIVITY_FAILED)
    expect(step[:data][:code]).to eq('instance_exists')
    expect(step[:data][:error_type]).to eq('Shikibu::InstanceExistsError')
  end

  it 'uses the leader backstop to cancel a linked child whose watcher is terminal' do
    parent = 'backstop-parent'
    child = 'backstop-child'
    app.storage.save_workflow_definition(workflow_name: 'child_parent', source_hash: ChildParent.source_hash,
                                         source_code: '')
    app.storage.save_workflow_definition(workflow_name: 'child_sleeper', source_hash: ChildSleeper.source_hash,
                                         source_code: '')
    app.storage.create_instance(instance_id: parent, workflow_name: 'child_parent',
                                source_hash: ChildParent.source_hash,
                                owner_service: 'test', input_data: {}, status: Shikibu::Status::COMPLETED)
    app.storage.create_instance(instance_id: child, workflow_name: 'child_sleeper',
                                source_hash: ChildSleeper.source_hash,
                                owner_service: 'test', input_data: {}, status: Shikibu::Status::WAITING_FOR_TIMER)
    app.storage.monitor_actor(parent, child, "shikibu.link.#{child}:#{parent}")
    links = app.storage.list_linked_targets('', limit: 100)
    expect(links.map { |row| row[:target_instance_id] }).to include(child)
    links.each { |row| app.cancel_linked_target(row[:target_instance_id], retry_locked: false) }
    expect(app.get_status(child)).to eq(Shikibu::Status::CANCELLED)
  end

  it 'marks a child of a sandboxed parent sandboxed' do
    parent = app.start_workflow(ChildParent, mode: 'link_only', sandboxed: true)
    wait_for_status(app, parent, Shikibu::Status::COMPLETED)
    child = app.get_result(parent)[:output][:child]
    expect(app.storage.get_instance(child)[:sandboxed]).to be_truthy
  end

  # romancy TestExecuteChildFailedAndCancelled/failed: the error class and its
  # status and message are visible inside the workflow itself.
  it 'reports a failed child inside the workflow as status and message' do
    [ChildFailingBoom, ChildFailingParent].each { |workflow| app.register(workflow) }
    parent = app.start_workflow(ChildFailingParent)
    wait_for_status(app, parent, Shikibu::Status::COMPLETED)
    expect(app.get_result(parent)[:output]).to eq('failed|boom child')
  end

  # romancy TestExecuteChildFailedAndCancelled/cancelled
  it 'reports a cancelled child inside the workflow with its instance id and status' do
    [ChildCancellable, ChildCancellableParent].each { |workflow| app.register(workflow) }
    parent = app.start_workflow(ChildCancellableParent)
    wait_for_status(app, 'child-cancel-target', Shikibu::Status::WAITING_FOR_MESSAGE)
    app.cancel_workflow('child-cancel-target', reason: 'test cancel')
    wait_for_status(app, parent, Shikibu::Status::COMPLETED)
    expect(app.get_result(parent)[:output]).to eq('cancelled-ok')
  end

  # romancy TestStartChildResultsInReverseOrder
  it 'collects child results in reverse order' do
    [ChildReverseEcho, ChildReverseParent].each { |workflow| app.register(workflow) }
    parent = app.start_workflow(ChildReverseParent)
    wait_for_status(app, parent, Shikibu::Status::COMPLETED)
    expect(app.get_result(parent)[:output]).to eq('done:c,done:b,done:a')
  end

  # romancy TestChildResultAfterChildAlreadyEnded
  it 'returns the result when the child has already ended' do
    [ChildEarlyEcho, ChildEarlyParent].each { |workflow| app.register(workflow) }
    parent = app.start_workflow(ChildEarlyParent, instruction: 'done')
    wait_for_status(app, parent, Shikibu::Status::COMPLETED)
    expect(app.get_result(parent)[:output]).to eq('early:done')
  end

  # romancy TestStartChildReplayStartsExactlyOneChild
  it 'starts exactly one child across replay' do
    [ChildReplayWait, ChildReplayParent].each { |workflow| app.register(workflow) }
    parent = app.start_workflow(ChildReplayParent)
    wait_for_status(app, parent, Shikibu::Status::WAITING_FOR_MESSAGE)
    # The parent waits as soon as it has started the child, which may not have
    # subscribed yet: a broadcast subscription misses what was published before.
    child = nil
    deadline = Time.now + 4
    loop do
      rows = app.storage.list_instances(limit: 20, workflow_name: 'child_replay_wait')
      raise 'more than one child instance' if rows.length > 1

      child = rows.first&.dig(:instance_id)
      break if child && app.get_status(child) == Shikibu::Status::WAITING_FOR_MESSAGE
      raise 'no child instance' if Time.now > deadline

      sleep 0.02
    end
    app.publish_to_channel('child-replay-release', 'released')
    wait_for_status(app, parent, Shikibu::Status::COMPLETED)
    expect(app.get_result(parent)[:output]).to eq('child:released')
    rows = app.storage.list_instances(limit: 20, workflow_name: 'child_replay_wait')
    expect(rows.length).to eq(1)
  end

  # romancy TestStartChildExistingInstanceIDIsRecorded
  it 'records instance_exists end to end and starts no second instance' do
    [ChildExistingEcho, ChildExistingParent].each { |workflow| app.register(workflow) }
    first = app.start_workflow(ChildExistingEcho, instruction: 'occupant', instance_id: 'child-existing-id')
    expect(first).to eq('child-existing-id')
    wait_for_status(app, 'child-existing-id', Shikibu::Status::COMPLETED)
    parent = app.start_workflow(ChildExistingParent)
    wait_for_status(app, parent, Shikibu::Status::WAITING_FOR_MESSAGE)
    app.publish_to_channel('child-existing-release', 'go')
    wait_for_status(app, parent, Shikibu::Status::COMPLETED)
    expect(app.get_result(parent)[:output]).to eq('exists-ok')
    rows = app.storage.list_instances(limit: 20).select { |row| row[:instance_id] == 'child-existing-id' }
    expect(rows.length).to eq(1)
  end

  # romancy TestChildInstanceIDWithColon
  it 'supports a child instance id with colons' do
    [ChildColonEcho, ChildColonParent].each { |workflow| app.register(workflow) }
    parent = app.start_workflow(ChildColonParent, instruction: 'ok')
    wait_for_status(app, parent, Shikibu::Status::COMPLETED)
    expect(app.get_result(parent)[:output]).to eq('colon:ok')
  end

  # romancy TestParentCancelledCancelsLinkedChildButNotDetached/linked
  it 'cancels the linked child promptly when the parent is cancelled' do
    [ChildBlockingLinked, ParentCancelLinked].each { |workflow| app.register(workflow) }
    parent = app.start_workflow(ParentCancelLinked)
    wait_for_status(app, parent, Shikibu::Status::WAITING_FOR_MESSAGE)
    app.cancel_workflow(parent, reason: 'test cancel')
    expect(wait_for_status(app, 'linked-child-cancelled-with-parent', Shikibu::Status::CANCELLED,
                           timeout: 3)).to eq('cancelled')
  end

  # romancy TestParentCancelledCancelsLinkedChildButNotDetached/detached
  it 'lets the detached child survive a cancelled parent and complete' do
    [ChildBlockingDetached, ParentCancelDetached].each { |workflow| app.register(workflow) }
    parent = app.start_workflow(ParentCancelDetached)
    wait_for_status(app, parent, Shikibu::Status::WAITING_FOR_MESSAGE)
    # The child must have subscribed before the release is published.
    wait_for_status(app, 'detached-child-survives-parent', Shikibu::Status::WAITING_FOR_MESSAGE)
    app.cancel_workflow(parent, reason: 'test cancel')
    sleep 0.15
    expect(app.get_status('detached-child-survives-parent')).not_to eq(Shikibu::Status::CANCELLED)
    # The detached child keeps running and can complete.
    app.publish_to_channel('detached-cancel-release', 'go')
    wait_for_status(app, 'detached-child-survives-parent', Shikibu::Status::COMPLETED)
  end

  # romancy TestLinkedChildCancelRetriesWhileItsLockIsHeld
  it 'retries the linked-child cancel while its lock is held' do
    [ChildBlockingLocked, ParentLockedLinked].each { |workflow| app.register(workflow) }
    parent = app.start_workflow(ParentLockedLinked)
    child = 'linked-child-locked-when-parent-ends'
    wait_for_status(app, parent, Shikibu::Status::WAITING_FOR_MESSAGE)
    wait_for_status(app, child, Shikibu::Status::WAITING_FOR_MESSAGE)

    # Hold the child's lock, as a run of the child in progress does.
    raise 'lock not acquired' unless app.storage.try_acquire_lock(child, 'another-worker')

    app.cancel_workflow(parent, reason: 'test cancel')
    sleep 0.2
    expect(app.get_status(child)).to eq(Shikibu::Status::WAITING_FOR_MESSAGE)

    app.storage.release_lock(child, 'another-worker')
    expect(wait_for_status(app, child, Shikibu::Status::CANCELLED, timeout: 3)).to eq('cancelled')
  end

  # romancy TestRecurKeepsLinkedChildRunning
  it 'keeps a linked child running across a recur' do
    [ChildRecurBlocking, RecurLinkedParent].each { |workflow| app.register(workflow) }
    parent = app.start_workflow(RecurLinkedParent, count: 0)
    wait_for_status(app, parent, Shikibu::Status::WAITING_FOR_MESSAGE)
    sleep 0.15
    expect(app.get_status('recur-linked-child')).not_to eq(Shikibu::Status::CANCELLED)
    app.cancel_workflow(parent, reason: 'test cleanup')
    app.cancel_workflow('recur-linked-child', reason: 'test cleanup')
  end

  # romancy TestMonitorDownArrivesPromptly: the watcher monitors the target
  # before it starts, so the monitor is registered when the target ends.
  it 'delivers a monitor DOWN promptly after the target ends' do
    # Like romancy's test app, the sweep intervals here are long: only the
    # prompt emission and watcher wake can deliver the DOWN in time.
    slow_app = Shikibu::App.new(database_url: TestDatabase.url, service_name: 'monitor-prompt-test',
                                auto_migrate: true, workflow_poll_interval: 0.02)
    begin
      [MonitorPromptTarget, MonitorPromptWatcher].each { |workflow| slow_app.register(workflow) }
      slow_app.start
      watcher = slow_app.start_workflow(MonitorPromptWatcher, target: 'monitor-prompt-target-id')
      wait_for_status(slow_app, watcher, Shikibu::Status::WAITING_FOR_MESSAGE)
      slow_app.start_workflow(MonitorPromptTarget, instance_id: 'monitor-prompt-target-id')
      wait_for_status(slow_app, watcher, Shikibu::Status::COMPLETED, timeout: 3)
      expect(slow_app.get_result(watcher)[:output]).to eq('completed')
    ensure
      slow_app.shutdown
    end
  end

  it 'keeps at most one linked-cancel retry thread for a child' do
    app.register(ChildBlockingLocked)
    child = app.start_workflow(ChildBlockingLocked, instance_id: 'linked-retry-dedupe-child')
    wait_for_status(app, child, Shikibu::Status::WAITING_FOR_MESSAGE)
    raise 'lock not acquired' unless app.storage.try_acquire_lock(child, 'another-worker')

    first = nil
    begin
      first = app.send(:retry_linked_cancel, child)
      second = app.send(:retry_linked_cancel, child)

      expect(first).to be_a(Thread)
      expect(second).to be_nil
      threads = app.instance_variable_get(:@linked_cancel_threads)
      expect(threads.length).to eq(1)
      expect(threads.first).to eq(first)
    ensure
      app.storage.release_lock(child, 'another-worker')
    end

    wait_for_status(app, child, Shikibu::Status::CANCELLED, timeout: 3)
    expect(first.join(2)).to eq(first)
    expect(app.instance_variable_get(:@linked_cancel_retry_ids)).not_to include(child)
  end
end
