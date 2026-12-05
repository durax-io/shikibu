# frozen_string_literal: true

require 'spec_helper'

# A run that aborts records no outcome and leaves its instance running and
# unlocked. The worker must not claim it again at once, or a cause that
# persists reruns it back to back.
class HoldBackAbortingWorkflow < Shikibu::Workflow
  workflow_name 'hold_back_aborting'

  class << self
    attr_accessor :runs
  end

  def execute
    self.class.runs << Process.clock_gettime(Process::CLOCK_MONOTONIC)
    ctx.abort_run!(RuntimeError.new('storage is down'))
  end
end

class HoldBackScheduleTarget < Shikibu::Workflow
  workflow_name 'hold_back_schedule_target'

  def execute
    { ran: true }
  end
end

RSpec.describe 'Resuming an instance whose run aborted' do
  let(:interval) { 0.3 }
  let(:app) do
    Shikibu::App.new(database_url: TestDatabase.url, service_name: 'hold-back-test', auto_migrate: true,
                     workflow_poll_interval: interval)
  end
  let(:storage) { app.storage }

  before do
    Shikibu.clear_registry!
    HoldBackAbortingWorkflow.runs = Queue.new
    app.register(HoldBackAbortingWorkflow)
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def create_running(instance_id)
    storage.save_workflow_definition(workflow_name: 'hold_back_aborting',
                                     source_hash: HoldBackAbortingWorkflow.source_hash, source_code: '')
    storage.create_instance(instance_id: instance_id, workflow_name: 'hold_back_aborting',
                            source_hash: HoldBackAbortingWorkflow.source_hash, owner_service: 'test',
                            input_data: {}, status: Shikibu::Status::RUNNING)
  end

  def run_times
    times = []
    times << HoldBackAbortingWorkflow.runs.pop until HoldBackAbortingWorkflow.runs.empty?
    times
  end

  it 'runs it again once per poll interval, not back to back' do
    create_running('hold-back-aborting')
    app.start
    sleep interval * 4

    times = run_times
    expect(times.size).to be_between(2, 7)
    expect(times.each_cons(2).map { |earlier, later| later - earlier }.min).to be >= interval * 0.8
  end

  it 'lets the instance go at shutdown, so another worker can take it at once' do
    create_running('hold-back-shutdown')
    app.start
    deadline = Time.now + 3
    sleep 0.01 while HoldBackAbortingWorkflow.runs.empty? && Time.now < deadline
    sleep 0.1 # the worker takes the hold right after the run

    expect(storage.get_instance('hold-back-shutdown')[:locked_by]).to start_with("#{app.worker_id}#")
    app.shutdown

    check = Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: false)
    begin
      row = check.get_instance('hold-back-shutdown')
      expect(row[:status]).to eq(Shikibu::Status::RUNNING)
      expect(row[:locked_by]).to be_nil
    ensure
      check.close
    end
  end
end

# The schedule answers a control at the start of the iteration its recur
# starts. A recur is not an abort, so that iteration must not wait out a
# hold of one poll interval.
RSpec.describe 'Resuming a schedule after a control' do
  let(:app) do
    Shikibu::App.new(database_url: TestDatabase.url, service_name: 'hold-back-schedule-test', auto_migrate: true,
                     workflow_poll_interval: 2, message_check_interval: 0.05, timer_check_interval: 0.05)
  end

  before do
    Shikibu.clear_registry!
    app.register(HoldBackScheduleTarget)
    app.start
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  it 'answers controls well within one poll interval' do
    app.create_schedule(Shikibu::Schedule.new(id: 'hold-back-schedule', workflow: 'hold_back_schedule_target',
                                              every: 3600, paused: true))
    app.resume_schedule('hold-back-schedule', note: 'warm up')

    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    app.pause_schedule('hold-back-schedule', note: 'off')
    app.resume_schedule('hold-back-schedule', note: 'on')
    elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started

    expect(elapsed).to be < 1.5
    expect(app.describe_schedule('hold-back-schedule').schedule.note).to eq('on')
  end
end
