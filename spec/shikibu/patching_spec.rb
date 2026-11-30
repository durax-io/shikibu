# frozen_string_literal: true

require 'spec_helper'

class PatchNewInstanceWorkflow < Shikibu::Workflow
  workflow_name 'patch_new_instance_wf'
  class << self
    attr_accessor :new_runs, :old_runs
  end

  def execute
    branch = if patched?('new-instance')
               activity(:new_branch) do
                 self.class.new_runs += 1
                 'new'
               end
             else
               activity(:old_branch) do
                 self.class.old_runs += 1
                 'old'
               end
             end
    subscribe 'patch-new-resume', mode: :direct
    message = receive('patch-new-resume', mode: :direct)
    { branch: branch, message: message.data }
  end
end

class PatchPastCallWorkflow < Shikibu::Workflow
  workflow_name 'patch_past_call_wf'
  class << self
    attr_accessor :version, :before_runs, :after_runs, :new_runs
  end

  def execute
    activity(:before) do
      self.class.before_runs += 1
      'before'
    end
    if self.class.version == 'new' && patched?('past-call')
      activity(:new_branch) do
        self.class.new_runs += 1
        'new'
      end
    end
    activity(:after) do
      self.class.after_runs += 1
      'after'
    end
    subscribe 'patch-past-resume', mode: :direct
    receive('patch-past-resume', mode: :direct)
    { done: true }
  end
end

class PatchStoppedBeforeWorkflow < Shikibu::Workflow
  workflow_name 'patch_stopped_before_wf'
  class << self
    attr_accessor :version
  end

  def execute
    activity(:before) { 'before' }
    patched = self.class.version == 'new' && patched?('stopped-before')
    subscribe 'patch-stopped-resume', mode: :direct
    receive('patch-stopped-resume', mode: :direct)
    { patched: patched }
  end
end

class PatchMemoWorkflow < Shikibu::Workflow
  workflow_name 'patch_memo_wf'

  def execute
    first = patched?('memo')
    second = patched?('memo')
    activity(:memo_branch) { 'ran' } if first
    { first: first, second: second }
  end
end

class PatchRemovedCallWorkflow < Shikibu::Workflow
  workflow_name 'patch_removed_call_wf'
  class << self
    attr_accessor :version
  end

  def execute
    activity(:before) { 'before' }
    raise 'p1 did not answer true' if self.class.version == 'v1' && !patched?('p1')

    subscribe 'patch-removed-resume', mode: :direct
    message = receive('patch-removed-resume', mode: :direct)
    return { unexpected: true } unless self.class.version == 'v2'

    branch = patched?('p2') ? 'new' : 'old'
    { branch: branch, message: message.data }
  end
end

class PatchInsideActivityWorkflow < Shikibu::Workflow
  workflow_name 'patch_inside_activity_wf'

  def execute
    answer = activity(:probe) { patched?('inside-activity') }
    { answer: answer }
  end
end

class PatchRecurWorkflow < Shikibu::Workflow
  workflow_name 'patch_recur_wf'

  def execute(iteration: 0)
    if iteration.positive?
      answer = patched?('recur-patch')
      activity(:next_iteration) { 'next' } if answer
      return { answer: answer }
    end

    activity(:first_iteration) { 'first' }
    recur(iteration: 1)
  end
end

class PatchMarkerFailureWorkflow < Shikibu::Workflow
  workflow_name 'patch_marker_failure_wf'
  class << self
    attr_accessor :answers
  end

  def execute
    ctx.storage.db[:workflow_instances].where(instance_id: ctx.instance_id).update(locked_by: 'thief#1')
    first = patched?('append-fails')
    second = patched?('append-fails')
    self.class.answers = [first, second]
    { must_not_complete: true }
  end
end

class PatchInvalidIdWorkflow < Shikibu::Workflow
  workflow_name 'patch_invalid_id_wf'

  def execute(patch_id)
    { answer: patched?(patch_id) }
  end
end

RSpec.describe 'Patching' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'patch-test', auto_migrate: true) }
  let(:storage) { app.storage }

  before do
    Shikibu.clear_registry!
    [PatchNewInstanceWorkflow, PatchPastCallWorkflow, PatchStoppedBeforeWorkflow, PatchMemoWorkflow,
     PatchRemovedCallWorkflow, PatchInsideActivityWorkflow, PatchRecurWorkflow, PatchMarkerFailureWorkflow,
     PatchInvalidIdWorkflow].each { |workflow| app.register(workflow) }
    PatchNewInstanceWorkflow.new_runs = PatchNewInstanceWorkflow.old_runs = 0
    PatchPastCallWorkflow.version = 'old'
    PatchPastCallWorkflow.before_runs = PatchPastCallWorkflow.after_runs = PatchPastCallWorkflow.new_runs = 0
    PatchStoppedBeforeWorkflow.version = 'old'
    PatchRemovedCallWorkflow.version = 'v1'
    PatchMarkerFailureWorkflow.answers = nil
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def markers(instance_id, patch_id = nil)
    rows = storage.db[:workflow_history].where(instance_id: instance_id, event_type: 'PatchMarker').all
    rows = rows.select { |row| row[:activity_id] == "shikibu.patch:#{patch_id}" } if patch_id
    rows
  end

  it 'a new instance takes the new branch, writes exactly one marker, and replays it' do
    iid = app.start_workflow(PatchNewInstanceWorkflow, instance_id: 'patch-new')
    expect(app.get_status(iid)).to eq('waiting_for_message')
    expect(PatchNewInstanceWorkflow.new_runs).to eq(1)
    expect(markers(iid, 'new-instance').length).to eq(1)

    row = markers(iid, 'new-instance').first
    expect(row[:activity_id]).to eq('shikibu.patch:new-instance')
    expect(row[:event_type]).to eq('PatchMarker')
    expect(row[:data_type]).to eq('json')
    expect(row[:event_data]).to eq('{"patch_id":"new-instance"}')

    app.send_to_workflow(iid, 'patch-new-resume', 'go')
    app.resume_workflow(iid)
    expect(app.get_result(iid)[:output]).to eq({ branch: 'new', message: 'go' })
    expect(markers(iid, 'new-instance').length).to eq(1)
    expect(PatchNewInstanceWorkflow.new_runs).to eq(1)
    expect(storage.get_history(iid).count { |event| event[:activity_id] == 'new_branch:1' }).to eq(1)
  end

  it 'an instance past the call answers false and writes no marker' do
    iid = app.start_workflow(PatchPastCallWorkflow, instance_id: 'patch-past')
    expect(app.get_status(iid)).to eq('waiting_for_message')
    PatchPastCallWorkflow.version = 'new'

    # Resume without a message: the recorded after:1 is still ahead of replay at the patch call.
    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('waiting_for_message')
    expect(markers(iid, 'past-call')).to be_empty
    expect(PatchPastCallWorkflow.new_runs).to eq(0)
    expect(PatchPastCallWorkflow.before_runs).to eq(1)
    expect(PatchPastCallWorkflow.after_runs).to eq(1)
  end

  it 'an instance stopped before the call answers true' do
    iid = app.start_workflow(PatchStoppedBeforeWorkflow, instance_id: 'patch-stopped')
    expect(app.get_status(iid)).to eq('waiting_for_message')
    PatchStoppedBeforeWorkflow.version = 'new'

    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('waiting_for_message')
    expect(markers(iid, 'stopped-before').length).to eq(1)
  end

  it 'memoizes one answer for a patch id in a run' do
    iid = app.start_workflow(PatchMemoWorkflow, instance_id: 'patch-memo')
    expect(app.get_result(iid)[:output]).to eq({ first: true, second: true })
    expect(markers(iid, 'memo').length).to eq(1)
  end

  it 'a removed call leaves its marker in history and does not answer for another patch' do
    iid = app.start_workflow(PatchRemovedCallWorkflow, instance_id: 'patch-removed')
    expect(app.get_status(iid)).to eq('waiting_for_message')
    expect(markers(iid, 'p1').length).to eq(1)

    PatchRemovedCallWorkflow.version = 'v2'
    app.send_to_workflow(iid, 'patch-removed-resume', 'resume')
    app.resume_workflow(iid)
    expect(app.get_result(iid)[:output]).to eq({ branch: 'new', message: 'resume' })
    expect(markers(iid, 'p1').length).to eq(1)
    expect(markers(iid, 'p2').length).to eq(1)
  end

  it 'implements the decision table' do
    decision = Shikibu::Patching::PatchDecider.method(:decide_patch_answer)
    expect(decision.call(false, 0, 0)).to eq([true, true])
    expect(decision.call(false, 10, 0)).to eq([false, false])
    expect(decision.call(false, 5, 5)).to eq([true, true])
    expect(decision.call(true, 10, 0)).to eq([true, false])

    history = Shikibu::Patching::PatchHistory.new
    history.note_recorded('removed-call', 3)
    history.note_recorded('current', 5)
    decider = Shikibu::Patching::PatchDecider.new(history)
    decider.note_cache_hit('current')
    expect(decider.decide('p')).to eq([true, true])
    expect(decider.decide('p')).to eq([true, false])

    other_marker = { data: { patch_id: 'other' } }
    history = Shikibu::Patching::PatchHistory.new
    history.note_marker(other_marker)
    expect(Shikibu::Patching::PatchDecider.new(history).decide('p')).to eq([true, true])

    history = Shikibu::Patching::PatchHistory.new
    history.note_recorded('a', 1)
    history.note_marker(id: 2, data: { patch_id: 'p' })
    expect(history.max_recorded_row_id).to eq(1)
    expect(Shikibu::Patching::PatchDecider.new(history).decide('p')).to eq([true, false])
  end

  it 'answers true inside an activity and records nothing' do
    iid = app.start_workflow(PatchInsideActivityWorkflow, instance_id: 'patch-inside')
    expect(app.get_result(iid)[:output]).to eq({ answer: true })
    expect(markers(iid, 'inside-activity')).to be_empty
  end

  it 'starts fresh after recur' do
    iid = app.start_workflow(PatchRecurWorkflow, instance_id: 'patch-recur')
    expect(app.get_status(iid)).to eq('recurred')

    app.resume_workflow(iid)
    expect(app.get_result(iid)[:output]).to eq({ answer: true })
    expect(markers(iid, 'recur-patch').length).to eq(1)
    expect(storage.get_history(iid).count { |event| event[:activity_id] == 'next_iteration:1' }).to eq(1)
  end

  it 'aborts the run when the marker write fails, while the answer stays memoized' do
    iid = app.start_workflow(PatchMarkerFailureWorkflow, instance_id: 'patch-write-fails')
    expect(PatchMarkerFailureWorkflow.answers).to eq([true, true])
    expect(app.get_status(iid)).to eq('running')
    expect(app.get_result(iid)[:output]).to be_nil
    expect(markers(iid, 'append-fails')).to be_empty
  end

  it 'raises invalid-argument for an invalid id and writes nothing' do
    expect do
      app.start_workflow(PatchInvalidIdWorkflow, instance_id: 'patch-invalid', patch_id: '')
    end.to raise_error(Shikibu::InvalidArgumentError)
    expect(app.get_status('patch-invalid')).to eq('failed')
    expect(markers('patch-invalid')).to be_empty

    expect do
      app.start_workflow(PatchInvalidIdWorkflow, instance_id: 'patch-invalid-long', patch_id: 'x' * 201)
    end.to raise_error(Shikibu::InvalidArgumentError)
    expect(markers('patch-invalid-long')).to be_empty

    bare = Shikibu::WorkflowContext.new(instance_id: 'bare', workflow_name: 'bare', worker_id: 'w', storage: storage)
    expect(bare.patched?('anything')).to be(true)
  end
end
