# frozen_string_literal: true

require 'spec_helper'

class ScheduleEcho < Shikibu::Workflow
  workflow_name 'schedule_echo'
  def execute(n: nil, input: nil) # rubocop:disable Naming/MethodParameterName
    { n: n, input: input }
  end
end

class ScheduleBlocker < Shikibu::Workflow
  workflow_name 'schedule_blocker'
  def execute
    sleep 5
    {}
  end
end

# A workflow that blocks on its own direct channel until the test releases it.
# Subclasses fix the workflow and channel names, as romancy's test workflows do.
class ScheduleWaitWorkflow < Shikibu::Workflow
  workflow_name 'schedule_wait'

  class << self
    def release_channel
      'schedule-wait-release'
    end

    def compensation?
      false
    end
  end

  def execute
    if self.class.compensation?
      activity :schedule_wait_mark do
        'marked'
      end
      on_failure :schedule_wait_mark_compensation
    end
    channel = self.class.release_channel
    subscribe channel, mode: :direct
    receive channel, mode: :direct
    'released'
  end
end

class ScheduleOverlapSkipWait < ScheduleWaitWorkflow
  workflow_name 'sched_overlap_skip_block'

  class << self
    def release_channel
      'sched-overlap-skip-release'
    end
  end
end

class ScheduleOverlapBufferWait < ScheduleWaitWorkflow
  workflow_name 'sched_overlap_buffer_block'

  class << self
    def release_channel
      'sched-overlap-buffer-release'
    end
  end
end

class ScheduleOverlapAllowWait < ScheduleWaitWorkflow
  workflow_name 'sched_overlap_allow_block'

  class << self
    def release_channel
      'sched-overlap-allow-release'
    end
  end
end

class ScheduleCatchupWait < ScheduleWaitWorkflow
  workflow_name 'sched_catchup_block'

  class << self
    def release_channel
      'sched-catchup-release'
    end
  end
end

class ScheduleDeleteWait < ScheduleWaitWorkflow
  workflow_name 'sched_delete_block'

  class << self
    def release_channel
      'sched-delete-release'
    end
  end
end

class ScheduleCancelOtherWait < ScheduleWaitWorkflow
  workflow_name 'sched_cancel_other_wait'

  class << self
    def release_channel
      'sched-cancel-other-wait-release'
    end

    def compensation?
      true
    end
  end
end

class ScheduleCancelOtherLockedWait < ScheduleWaitWorkflow
  workflow_name 'sched_cancel_other_locked'

  class << self
    def release_channel
      'sched-cancel-other-locked-release'
    end
  end
end

class ScheduleCancelOtherReplaceWait < ScheduleWaitWorkflow
  workflow_name 'sched_cancel_other_replace'

  class << self
    def release_channel
      'sched-cancel-other-replace-release'
    end
  end
end

RSpec.describe 'Schedules' do
  let(:app) do
    Shikibu::App.new(database_url: TestDatabase.url, service_name: 'schedule-test', auto_migrate: true,
                     workflow_poll_interval: 0.02, message_check_interval: 0.02, timer_check_interval: 0.02,
                     stale_lock_interval: 0.02)
  end

  before do
    Shikibu.clear_registry!
    [ScheduleEcho, ScheduleBlocker, ScheduleOverlapSkipWait, ScheduleOverlapBufferWait, ScheduleOverlapAllowWait,
     ScheduleCatchupWait, ScheduleDeleteWait, ScheduleCancelOtherWait, ScheduleCancelOtherLockedWait,
     ScheduleCancelOtherReplaceWait].each { |workflow| app.register(workflow) }
    app.start
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def state_for(definition_overrides = {}, last_fire = Time.utc(1970, 1, 1))
    definition = {
      'id' => 'due', 'workflow' => 'schedule_echo', 'framework' => 'ruby', 'input' => nil,
      'cron' => '', 'time_zone' => '', 'every' => 10.0, 'offset' => 0.0,
      'overlap' => 'skip', 'catchup_window' => 0.0, 'paused' => false, 'note' => ''
    }.merge(definition_overrides)
    Shikibu::Schedules.normalize_state(
      'definition' => definition, 'created_at' => Shikibu::Schedules.time_to_json(last_fire),
      'updated_at' => Shikibu::Schedules.time_to_json(last_fire),
      'last_fire' => Shikibu::Schedules.time_to_json(last_fire), 'running' => [], 'recent' => [],
      'skipped' => 0, 'missed' => 0, 'cancelling' => {}
    )
  end

  def plan_for(state, now)
    latest, count = Shikibu::Schedules.due_fire_times(state['definition'],
                                                      Shikibu::Schedules.parse_time(state['last_fire']), now)
    Shikibu::Schedules.plan_due_for_times(state, now, latest, count)
  end

  def wait_until(timeout: 2, interval: 0.02)
    deadline = Time.now + timeout
    until yield
      raise 'timed out waiting for condition' if Time.now > deadline

      sleep interval
    end
  end

  def wait_for_schedule_description(app, id, timeout: 5)
    deadline = Time.now + timeout
    loop do
      description = app.describe_schedule(id)
      return description if yield description
      raise "timed out waiting for schedule #{id}; last description #{description.to_h.inspect}" if Time.now > deadline

      sleep 0.02
    end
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

  def find_schedule_instance(app, id)
    instance_id = app.storage.whereis_actor(Shikibu::Schedules.actor_name(id))
    raise "schedule instance for #{id} not found" unless instance_id

    app.storage.get_instance(instance_id)
  end

  def schedule_state(app, id)
    Shikibu::Schedules.normalize_state(find_schedule_instance(app, id)[:input_data])
  end

  def wait_for_schedule_state(app, id, timeout: 5)
    deadline = Time.now + timeout
    state = nil
    loop do
      state = schedule_state(app, id)
      return state if yield state
      raise "timed out waiting for schedule state #{id}; last state #{state.inspect}" if Time.now > deadline

      sleep 0.02
    end
  end

  def lock_workflow_instance(app, instance_id, timeout: 2)
    lock_id = "schedule-test-lock-#{SecureRandom.hex(8)}"
    deadline = Time.now + timeout
    until app.storage.try_acquire_lock(instance_id, lock_id)
      raise "could not lock #{instance_id}" if Time.now > deadline

      sleep 0.01
    end
    lock_id
  end

  def unlock_workflow_instance(app, instance_id, lock_id)
    app.storage.release_lock(instance_id, lock_id)
  end

  def release_schedule_run(app, instance_id, channel)
    app.send_to_workflow(instance_id, channel, 'release')
  end

  def schedule_instance_count(app, workflow_name)
    app.storage.list_instances(limit: 100, workflow_name: workflow_name).count do |instance|
      instance[:workflow_name] == workflow_name
    end
  end

  def send_schedule_control(app, id, message, request_id, timeout: nil)
    instance = find_schedule_instance(app, id)
    type = message['type'] || message[:type]
    Shikibu::Requests.request(app, instance[:instance_id], "schedule.#{type}", Shikibu::Schedules.deep_json(message),
                              request_id: request_id, timeout: timeout, channel: Shikibu::Schedules::CHANNEL)
    nil
  rescue Shikibu::RequestUnansweredError, Shikibu::WorkflowNotFoundError
    raise Shikibu::ScheduleNotFoundError, id
  end

  def request_reply_states(app, reply_channel)
    app.storage.channel_messages_after(reply_channel, 0).map do |row|
      JSON.parse(row[:data].to_s)['state']
    end
  end

  describe 'due planning' do
    epoch = Time.utc(1970, 1, 1)

    it 'changes nothing when no fire is due' do
      plan = plan_for(state_for({}, epoch), epoch + 5)
      expect(plan[:changed]).to be(false)
      expect(plan[:start]).to be(false)
      expect(plan[:state]['last_fire']).to eq(Shikibu::Schedules.time_to_json(epoch))
    end

    it 'starts one due fire' do
      now = epoch + 10
      plan = plan_for(state_for({}, epoch), now)
      expect(plan[:start]).to be(true)
      expect(plan[:start_fire]).to eq(epoch + 10)
      expect(plan[:state]['last_fire']).to eq(Shikibu::Schedules.time_to_json(now))
      expect(plan[:state]['missed']).to eq(0)
    end

    it 'starts only the latest fire and counts earlier ones missed' do
      now = epoch + 35
      plan = plan_for(state_for({}, epoch), now)
      expect(plan[:start_fire]).to eq(epoch + 30)
      expect(plan[:state]['missed']).to eq(2)
    end

    it 'starts the latest fire inside the catch-up window' do
      state = state_for({ 'every' => 30.0, 'catchup_window' => 10.0 }, epoch)
      plan = plan_for(state, epoch + 65)
      expect(plan[:start]).to be(true)
      expect(plan[:start_fire]).to eq(epoch + 60)
      expect(plan[:state]['missed']).to eq(1)
    end

    it 'misses the latest fire outside the catch-up window' do
      state = state_for({ 'every' => 30.0, 'catchup_window' => 10.0 }, epoch)
      plan = plan_for(state, epoch + 71)
      expect(plan[:start]).to be(false)
      expect(plan[:state]['missed']).to eq(2)
    end

    it 'cancel_other starts a newer due fire instead of the waiting one' do
      state = state_for({ 'overlap' => 'cancel_other' }, epoch)
      state['buffered_fire'] = Shikibu::Schedules.time_to_json(epoch + 10)
      plan = plan_for(state, epoch + 20)
      expect(plan[:start]).to be(true)
      expect(plan[:start_fire]).to eq(epoch + 20)
      expect(plan[:state]['buffered_fire']).to be_nil
      expect(plan[:state]['skipped']).to eq(1)
      expect(plan[:state]['cancelling']).to be_empty
    end

    it 'cancel_other keeps the fire waiting and requests cancellation of running runs' do
      state = state_for({ 'overlap' => 'cancel_other' }, epoch)
      state['running'] = ['run-1']
      plan = plan_for(state, epoch + 10)
      expect(plan[:start]).to be(false)
      expect(Shikibu::Schedules.parse_time(plan[:state]['buffered_fire'])).to eq(epoch + 10)
      expect(plan[:state]['cancelling']).to have_key('run-1')
      expect(plan[:state]['cancelling']['run-1']['backoff']).to eq(1.0)
      expect(plan[:state]['skipped']).to eq(0)
    end

    it 'a paused schedule starts and counts nothing' do
      plan = plan_for(state_for({ 'paused' => true }, epoch), epoch + 35)
      expect(plan[:changed]).to be(false)
      expect(plan[:start]).to be(false)
      expect(plan[:state]['missed']).to eq(0)
    end
  end

  # romancy TestScheduleFirstFireAfterEvery and
  # TestScheduleFirstFireAfterCronInTimeZone.
  describe 'first fire after' do
    epoch = Time.utc(1970, 1, 1)

    def fire_after(overrides, time)
      definition = {
        'id' => 'every-plain', 'workflow' => 'schedule_echo', 'framework' => 'ruby',
        'cron' => '', 'time_zone' => '', 'every' => 10.0, 'offset' => 0.0
      }.merge(overrides)
      Shikibu::Schedules.first_fire_after(definition, time)
    end

    it 'computes interval fires without an offset' do
      expect(fire_after({}, epoch + 5)).to eq(epoch + 10)
      # A fire time itself is in the past for the strict "after" relation.
      expect(fire_after({}, epoch + 10)).to eq(epoch + 20)
      expect(fire_after({}, epoch - 5)).to eq(epoch)
    end

    it 'computes interval fires with an offset' do
      expect(fire_after({ 'offset' => 2.0 }, epoch + 1)).to eq(epoch + 2)
      expect(fire_after({ 'offset' => 2.0 }, epoch + 2)).to eq(epoch + 12)
      expect(fire_after({ 'offset' => 2.0 }, epoch + 11.999)).to eq(epoch + 12)
    end

    it 'computes cron fires in the schedule time zone' do
      defn = { 'cron' => '30 9 * * *', 'time_zone' => 'America/New_York', 'every' => nil }
      start = Time.utc(2026, 7, 1, 12, 0, 0)
      want = Time.utc(2026, 7, 1, 13, 30, 0) # 09:30 EDT
      expect(fire_after(defn, start)).to eq(want)
      expect(fire_after(defn, want)).to eq(want + (24 * 3600))
    end
  end

  describe 'validation' do
    def valid_schedule
      Shikibu::Schedule.new(id: 'valid', workflow: 'schedule_echo', every: 2)
    end

    invalid_cases = [
      ['empty id', ->(s) { s.instance_variable_set(:@id, '') }],
      ['long id', ->(s) { s.instance_variable_set(:@id, 'x' * 201) }],
      ['empty workflow', ->(s) { s.instance_variable_set(:@workflow, '') }],
      ['unknown framework', ->(s) { s.instance_variable_set(:@framework, 'erlang') }],
      ['unknown overlap', ->(s) { s.instance_variable_set(:@overlap, 'overlap') }],
      ['neither cron nor every', ->(s) { s.instance_variable_set(:@every, nil) }],
      ['both cron and every', ->(s) { s.instance_variable_set(:@cron, '@hourly') }],
      ['invalid cron', lambda { |s|
        s.instance_variable_set(:@every, nil)
        s.instance_variable_set(:@cron, 'not a cron')
      }],
      ['invalid time zone', lambda { |s|
        s.instance_variable_set(:@every, nil)
        s.instance_variable_set(:@cron, '@hourly')
        s.instance_variable_set(:@time_zone, 'Mars/Olympus_Mons')
      }],
      ['time zone with every', ->(s) { s.instance_variable_set(:@time_zone, 'UTC') }],
      ['offset with cron', lambda { |s|
        s.instance_variable_set(:@every, nil)
        s.instance_variable_set(:@cron, '@hourly')
        s.instance_variable_set(:@offset, 1)
      }],
      ['every below one second', ->(s) { s.instance_variable_set(:@every, 0.999) }],
      ['negative offset', ->(s) { s.instance_variable_set(:@offset, -1) }],
      ['offset outside every', ->(s) { s.instance_variable_set(:@offset, 2) }],
      ['negative catch-up', ->(s) { s.instance_variable_set(:@catchup_window, -1) }],
      ['small nonzero catch-up', ->(s) { s.instance_variable_set(:@catchup_window, 5) }],
      ['unserializable input', ->(s) { s.instance_variable_set(:@input, proc {}) }]
    ]

    invalid_cases.each do |name, mutate|
      it "rejects #{name}" do
        schedule = valid_schedule
        mutate.call(schedule)
        expect { app.create_schedule(schedule) }.to raise_error(Shikibu::InvalidArgumentError)
      end
    end

    it 'validates an update before it looks for the schedule' do
      schedule = valid_schedule
      schedule.instance_variable_set(:@id, 'missing')
      schedule.instance_variable_set(:@every, 0.001)
      expect { app.update_schedule(schedule) }.to raise_error(Shikibu::InvalidArgumentError)
    end
  end

  describe 'management and firing' do
    def wait_for_description(id, timeout: 5)
      deadline = Time.now + timeout
      loop do
        description = app.describe_schedule(id)
        return description if yield description
        raise 'timed out waiting for schedule description' if Time.now > deadline

        sleep 0.03
      end
    end

    it 'starts interval runs with deterministic RFC3339 ids and describes state' do
      app.create_schedule(Shikibu::Schedule.new(id: 'every', workflow: 'schedule_echo', every: 1, input: { n: 3 }))
      description = wait_for_description('every') { |d| !d.recent.empty? }
      expect(description.recent.first.instance_id).to match(/\Aevery-\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ\z/)
      run_id = description.recent.first.instance_id
      expect(wait_for_description('every') { |d| d.running.empty? }.running).to eq([])
      expect(app.get_status(run_id)).to eq(Shikibu::Status::COMPLETED)
      expect(description.next_fires.length).to be_between(1, 5)
      expect(description.instance_id).to start_with('shikibu.schedule:every:')
      expect(app.list_schedules.map { |d| d.schedule.id }).to include('every')
    end

    it 'pause, resume, update and trigger are synchronous controls' do
      app.create_schedule(Shikibu::Schedule.new(id: 'controls', workflow: 'schedule_echo', every: 2, input: { n: 1 }))
      app.pause_schedule('controls', note: 'hold')
      expect(app.describe_schedule('controls').schedule.paused).to be(true)
      expect(app.describe_schedule('controls').next_fires).to eq([])
      app.resume_schedule('controls', note: '')
      expect(app.describe_schedule('controls').schedule.paused).to be(false)
      app.trigger_schedule('controls')
      description = app.describe_schedule('controls')
      expect(description.recent.any?(&:triggered)).to be(true)
      app.update_schedule(Shikibu::Schedule.new(id: 'controls', workflow: 'schedule_echo', every: 2, input: { n: 2 }))
      expect(app.describe_schedule('controls').schedule.input).to eq('n' => 2)
    end

    it 'reports existing and missing schedules with the public errors' do
      schedule = Shikibu::Schedule.new(id: 'dupe', workflow: 'schedule_echo', every: 2)
      app.create_schedule(schedule)
      expect { app.create_schedule(schedule) }.to raise_error(Shikibu::ScheduleExistsError)
      expect { app.describe_schedule('missing') }.to raise_error(Shikibu::ScheduleNotFoundError)
      expect { app.pause_schedule('missing') }.to raise_error(Shikibu::ScheduleNotFoundError)
    end

    it 'deletes the schedule while leaving a started run alone' do
      app.create_schedule(Shikibu::Schedule.new(id: 'delete-me', workflow: 'schedule_blocker', every: 1))
      description = wait_for_description('delete-me') { |d| !d.recent.empty? }
      run_id = description.recent.first.instance_id
      app.delete_schedule('delete-me')
      expect { app.describe_schedule('delete-me') }.to raise_error(Shikibu::ScheduleNotFoundError)
      expect(app.get_status(run_id)).not_to eq(Shikibu::Status::CANCELLED)
    end

    it 'creates a run row for another runtime with an empty source hash and empty object input' do
      app.create_schedule(Shikibu::Schedule.new(id: 'python-run', workflow: 'python_workflow', framework: 'python',
                                                every: 1))
      description = wait_for_description('python-run') { |d| !d.recent.empty? }
      row = app.storage.get_instance(description.recent.first.instance_id)
      expect(row[:framework]).to eq('python')
      expect(row[:source_hash]).to eq('')
      expect(row[:input_data]).to eq({})
      expect(app.storage.get_workflow_definition(workflow_name: 'python_workflow', source_hash: '')).not_to be_nil
    end
  end

  # romancy TestScheduleOverlapPolicies.
  describe 'overlap policies end to end' do
    it 'skip counts fires and starts nothing while a run blocks' do
      channel = ScheduleOverlapSkipWait.release_channel
      app.create_schedule(Shikibu::Schedule.new(id: 'overlap-skip', workflow: 'sched_overlap_skip_block',
                                                every: 2, overlap: 'skip'))

      first = wait_for_schedule_description(app, 'overlap-skip', timeout: 8) { |d| d.recent.length >= 1 }.recent.first
      description = wait_for_schedule_description(app, 'overlap-skip', timeout: 8) { |d| d.skipped >= 1 }
      expect(description.recent.length).to eq(1)
      expect(description.running).to eq([first.instance_id])

      release_schedule_run(app, first.instance_id, channel)
      wait_for_status(app, first.instance_id, Shikibu::Status::COMPLETED)
    end

    it 'buffer_one starts exactly one more run after the release' do
      channel = ScheduleOverlapBufferWait.release_channel
      app.create_schedule(Shikibu::Schedule.new(id: 'overlap-buffer', workflow: 'sched_overlap_buffer_block',
                                                every: 2, overlap: 'buffer_one'))

      first = wait_for_schedule_description(app, 'overlap-buffer', timeout: 8) { |d| d.recent.length >= 1 }.recent.first
      # The first fire during the block is buffered; the next one is skipped
      # because one is already buffered. Waiting for the skip proves both.
      description = wait_for_schedule_description(app, 'overlap-buffer', timeout: 10) { |d| d.skipped >= 1 }
      expect(description.recent.length).to eq(1)

      release_schedule_run(app, first.instance_id, channel)
      wait_for_status(app, first.instance_id, Shikibu::Status::COMPLETED)
      description = wait_for_schedule_description(app, 'overlap-buffer', timeout: 8) { |d| d.recent.length == 2 }
      expect(description.running.length).to eq(1)
      expect(description.recent[1].instance_id).not_to eq(first.instance_id)
      release_schedule_run(app, description.recent[1].instance_id, channel)
    end

    it 'allow_all starts a run at each fire' do
      channel = ScheduleOverlapAllowWait.release_channel
      app.create_schedule(Shikibu::Schedule.new(id: 'overlap-allow', workflow: 'sched_overlap_allow_block',
                                                every: 2, overlap: 'allow_all'))

      description = wait_for_schedule_description(app, 'overlap-allow', timeout: 10) { |d| d.recent.length >= 2 }
      expect(description.running.length).to be >= 2
      expect(description.skipped).to eq(0)
      description.running.each { |instance_id| release_schedule_run(app, instance_id, channel) }
    end
  end

  # romancy TestSchedulePauseResumeAndTrigger.
  it 'pauses and resumes with notes, triggers a marked run, and counts no paused fire as missed' do
    app.create_schedule(Shikibu::Schedule.new(id: 'pause-resume', workflow: 'schedule_echo', input: { n: 1 },
                                              every: 2, paused: true, note: 'created paused'))
    description = app.describe_schedule('pause-resume')
    expect(description.schedule.paused).to be(true)
    expect(description.schedule.note).to eq('created paused')
    expect(description.next_fires).to be_empty

    app.trigger_schedule('pause-resume')
    description = wait_for_schedule_description(app, 'pause-resume', timeout: 5) { |d| d.recent.length == 1 }
    expect(description.recent[0].triggered).to be(true)

    app.resume_schedule('pause-resume', note: 'running again')
    wait_for_schedule_description(app, 'pause-resume', timeout: 5) do |d|
      !d.schedule.paused && d.schedule.note == 'running again'
    end
    description = wait_for_schedule_description(app, 'pause-resume', timeout: 8) { |d| d.recent.length == 2 }
    expect(description.recent[1].triggered).to be(false)
    expect(description.missed).to eq(0)

    app.pause_schedule('pause-resume', note: 'stop here')
    description = wait_for_schedule_description(app, 'pause-resume', timeout: 5) do |d|
      d.schedule.paused && d.schedule.note == 'stop here'
    end
    count = description.recent.length
    sleep 2.3
    description = app.describe_schedule('pause-resume')
    expect(description.recent.length).to eq(count)
  end

  # romancy TestUpdateScheduleChangesInputOfLaterRuns.
  it 'uses the updated input for later runs' do
    app.create_schedule(Shikibu::Schedule.new(id: 'update-input', workflow: 'schedule_echo',
                                              input: { n: 1 }, every: 2))
    wait_for_schedule_description(app, 'update-input', timeout: 8) { |d| d.recent.length >= 1 }

    app.update_schedule(Shikibu::Schedule.new(id: 'update-input', workflow: 'schedule_echo',
                                              input: { n: 2 }, every: 2))
    description = wait_for_schedule_description(app, 'update-input', timeout: 8) { |d| d.recent.length >= 2 }
    latest = description.recent.last
    instance = app.storage.get_instance(latest.instance_id)
    expect(instance[:input_data]).to eq({ n: 2 })
  end

  # romancy TestScheduleCatchupAfterRestart.
  it 'catches up only the latest due fire after a restart and counts the others missed' do
    app.create_schedule(Shikibu::Schedule.new(id: 'catchup', workflow: 'sched_catchup_block', every: 1))
    app.shutdown
    sleep 4

    app2 = nil
    begin
      app2 = Shikibu::App.new(database_url: TestDatabase.url, service_name: 'schedule-test-restart',
                              auto_migrate: false, workflow_poll_interval: 0.02,
                              message_check_interval: 0.02, timer_check_interval: 0.02,
                              stale_lock_interval: 0.02)
      app2.register(ScheduleCatchupWait)
      app2.start

      description = wait_for_schedule_description(app2, 'catchup', timeout: 8) { |d| d.recent.length >= 1 }
      expect(description.recent.length).to eq(1)
      expect(description.missed).to be >= 2
      expect(description.running.length).to eq(1)
    ensure
      app2&.shutdown
    end
  end

  # romancy TestDeleteScheduleAndCreateAgain.
  it 'stops firing after delete, leaves its run alive, and allows the same ID again' do
    channel = ScheduleDeleteWait.release_channel
    schedule = Shikibu::Schedule.new(id: 'delete-me', workflow: 'sched_delete_block',
                                     every: 2, overlap: 'allow_all')
    app.create_schedule(schedule)
    description = wait_for_schedule_description(app, 'delete-me', timeout: 8) { |d| d.recent.length >= 1 }
    blocked_run = description.recent.first.instance_id
    # Recent lists a run as soon as the schedule creates it, before the run
    # reaches its receive.
    wait_for_status(app, blocked_run, Shikibu::Status::WAITING_FOR_MESSAGE)

    expect { app.create_schedule(schedule) }.to raise_error(Shikibu::ScheduleExistsError)
    app.delete_schedule('delete-me')
    expect { app.describe_schedule('delete-me') }.to raise_error(Shikibu::ScheduleNotFoundError)

    instance = app.storage.get_instance(blocked_run)
    expect(instance[:status]).to eq(Shikibu::Status::WAITING_FOR_MESSAGE)
    before = schedule_instance_count(app, 'sched_delete_block')
    sleep 2.3
    expect(schedule_instance_count(app, 'sched_delete_block')).to eq(before)

    release_schedule_run(app, blocked_run, channel)
    wait_for_status(app, blocked_run, Shikibu::Status::COMPLETED)

    recreated = Shikibu::Schedule.new(id: 'delete-me', workflow: 'sched_delete_block',
                                      every: 2, overlap: 'allow_all', paused: true)
    app.create_schedule(recreated)
    expect(app.describe_schedule('delete-me').schedule.paused).to be(true)
  end

  # romancy TestListSchedules.
  it 'lists schedules ordered by ID and omits a deleted schedule' do
    %w[list-b list-a].each do |id|
      app.create_schedule(Shikibu::Schedule.new(id: id, workflow: 'unused', every: 2, paused: true))
    end

    list = app.list_schedules
    expect(list.length).to eq(2)
    expect(list.map { |description| description.schedule.id }).to eq(%w[list-a list-b])

    app.delete_schedule('list-a')
    list = app.list_schedules
    expect(list.length).to eq(1)
    expect(list.first.schedule.id).to eq('list-b')
  end

  # romancy TestScheduleFunctionsRequireRunningApp: romancy refuses these calls
  # while its app is not running. shikibu does not, as for the other calls from
  # outside workflows (SEMANTICS §3e): a web-only process never starts, and a
  # worker that shares the database runs the schedule and answers its controls.
  it 'creates, controls and deletes a schedule from an app that never started' do
    web = Shikibu::App.new(database_url: TestDatabase.url, service_name: 'schedule-web', auto_migrate: false)
    web.create_schedule(Shikibu::Schedule.new(id: 'from-web', workflow: 'schedule_echo', every: 1))
    wait_for_schedule_description(web, 'from-web', timeout: 5) { |d| d.recent.any? }

    web.pause_schedule('from-web', note: 'from the web process', timeout: 5)
    expect(web.describe_schedule('from-web').schedule.paused).to be(true)
    expect(web.list_schedules.map { |d| d.schedule.id }).to include('from-web')

    web.delete_schedule('from-web')
    expect { web.describe_schedule('from-web') }.to raise_error(Shikibu::ScheduleNotFoundError)
  ensure
    web&.storage&.close
  end

  # romancy TestScheduleRunDuplicateIDCountsAsSkipped.
  it 'counts a deterministic run ID that already exists as skipped and starts nothing' do
    definition = Shikibu::Schedules.validate(Shikibu::Schedule.new(id: 'duplicate-fire', workflow: 'unused', every: 2))
    app.storage.save_workflow_definition(workflow_name: 'unused', source_hash: '', source_code: '')
    cursor = Time.now.utc
    5.times do
      fire = Shikibu::Schedules.first_fire_after(definition, cursor)
      expect(fire).not_to be_nil
      app.storage.create_instance(instance_id: Shikibu::Schedules.run_instance_id(definition['id'], fire),
                                  workflow_name: 'unused', source_hash: '', owner_service: 'test',
                                  input_data: nil, status: Shikibu::Status::COMPLETED, framework: 'ruby')
      cursor = fire
    end

    app.create_schedule(Shikibu::Schedule.new(id: definition['id'], workflow: 'unused', every: 2))
    description = wait_for_schedule_description(app, definition['id'], timeout: 8) { |d| d.skipped >= 1 }
    expect(description.recent).to be_empty
  end

  # romancy TestScheduleControlNotFoundAndDeadline.
  describe 'schedule control failure outcomes' do
    it 'raises not found for a deleted schedule' do
      app.create_schedule(Shikibu::Schedule.new(id: 'control-deleted', workflow: 'control-target',
                                                every: 3600, paused: true))
      app.delete_schedule('control-deleted')
      expect { app.pause_schedule('control-deleted', note: 'again') }.to raise_error(Shikibu::ScheduleNotFoundError)
    end

    it 'times out while no worker can run the schedule' do
      id = 'control-locked'
      app.create_schedule(Shikibu::Schedule.new(id: id, workflow: 'control-target', every: 3600, paused: true))
      instance = find_schedule_instance(app, id)
      wait_for_status(app, instance[:instance_id], Shikibu::Status::WAITING_FOR_MESSAGE, timeout: 2)
      lock_id = lock_workflow_instance(app, instance[:instance_id])

      started = Time.now
      expect { app.trigger_schedule(id, timeout: 0.2) }.to raise_error(Shikibu::MessageTimeoutError)
      expect(Time.now - started).to be < 2
    ensure
      unlock_workflow_instance(app, instance[:instance_id], lock_id) if lock_id
    end

    it 'raises not found when the schedule ends before answering' do
      id = 'control-ended-in-flight'
      app.create_schedule(Shikibu::Schedule.new(id: id, workflow: 'control-target', every: 3600, paused: true))
      instance = find_schedule_instance(app, id)
      wait_for_status(app, instance[:instance_id], Shikibu::Status::WAITING_FOR_MESSAGE, timeout: 2)
      lock_id = lock_workflow_instance(app, instance[:instance_id])

      answer = Thread.new do
        send_schedule_control(app, id, { 'type' => 'trigger' }, 'ended-in-flight-request')
      rescue StandardError => e
        e
      end
      direct_channel = "#{Shikibu::Schedules::CHANNEL}:#{instance[:instance_id]}"
      wait_until(timeout: 2) { app.storage.channel_messages_after(direct_channel, 0).length == 1 }

      # The test ends the row directly because the point is the caller-side
      # outcome, not cancellation or compensations (the schedule has none).
      app.storage.cancel_instance(instance[:instance_id])
      expect(answer.join(2)).not_to be_nil
      expect(answer.value).to be_a(Shikibu::ScheduleNotFoundError)
    ensure
      unlock_workflow_instance(app, instance[:instance_id], lock_id) if lock_id
      answer&.kill
    end
  end

  # romancy TestScheduleControlRejected.
  it 'raises the request-rejected error for a control the schedule rejects' do
    id = 'control-rejected'
    app.create_schedule(Shikibu::Schedule.new(id: id, workflow: 'control-target', every: 3600, paused: true))
    wrong = Shikibu::Schedules.validate(Shikibu::Schedule.new(id: 'another-schedule', workflow: 'unused', every: 2))

    error = nil
    begin
      send_schedule_control(app, id, { 'type' => 'update', 'definition' => wrong }, 'rejected-control-request')
    rescue Shikibu::RequestRejectedError => e
      error = e
    end
    expect(error).to be_a(Shikibu::RequestRejectedError)
    expect(error.reason).to include('another-schedule')
    expect(error.reason).to include(id)
  end

  # romancy TestSchedulePendingReplyPublishedOnceOnReplay.
  it 'publishes a pending control reply once when the iteration replays' do
    id = 'control-reply-replay'
    request_id = 'control-reply-replay-request'
    app.create_schedule(Shikibu::Schedule.new(id: id, workflow: 'control-target', every: 3600))
    send_schedule_control(app, id, { 'type' => 'pause', 'note' => 'hold' }, request_id)
    instance = find_schedule_instance(app, id)
    reply_channel = Shikibu::Requests.reply_channel(instance[:instance_id], request_id)
    expect(request_reply_states(app, reply_channel)).to eq(%w[accepted done])

    # No fire or other control follows the pause, so no later recur has
    # dropped the pending reply from the stored input yet. Marking the row
    # running makes the next app replay this same iteration from live history.
    state = wait_for_schedule_state(app, id, timeout: 2) { |candidate| candidate['replies'].length == 1 }
    expect(state['replies'].first['request_id']).to eq(request_id)
    app.shutdown

    store = Shikibu::Storage::SequelStorage.new(TestDatabase.url, auto_migrate: false)
    begin
      lock_id = 'schedule-replay-test'
      raise 'the stopped schedule was still locked' unless store.try_acquire_lock(instance[:instance_id], lock_id)

      store.update_instance_status(instance[:instance_id], Shikibu::Status::RUNNING, lock_id: lock_id)
      store.release_lock(instance[:instance_id], lock_id)
    ensure
      store.close
    end

    app2 = nil
    begin
      app2 = Shikibu::App.new(database_url: TestDatabase.url, service_name: 'schedule-replay-test',
                              auto_migrate: false, workflow_poll_interval: 0.02,
                              message_check_interval: 0.02, timer_check_interval: 0.02,
                              stale_lock_interval: 0.02)
      app2.start
      wait_for_status(app2, instance[:instance_id], Shikibu::Status::WAITING_FOR_MESSAGE, timeout: 3)
      expect(request_reply_states(app2, reply_channel)).to eq(%w[accepted done])
    ensure
      app2&.shutdown
    end
  end

  # romancy TestScheduleOverlapCancelOtherCancelsAndStartsBufferedRun.
  it 'cancel_other cancels the running run, runs its compensation, and starts the waiting fire' do
    compensations = 0
    Shikibu.register_compensation(:schedule_wait_mark_compensation) do |_ctx|
      compensations += 1
    end
    id = 'cancel-other-basic'
    app.create_schedule(Shikibu::Schedule.new(id: id, workflow: 'sched_cancel_other_wait',
                                              every: 1, overlap: 'cancel_other'))

    first = wait_for_schedule_description(app, id, timeout: 4) { |d| d.recent.length >= 1 }.recent.first
    wait_for_status(app, first.instance_id, Shikibu::Status::WAITING_FOR_MESSAGE)
    wait_for_status(app, first.instance_id, Shikibu::Status::CANCELLED, timeout: 6)
    wait_until(timeout: 2) { compensations >= 1 }

    description = wait_for_schedule_description(app, id, timeout: 6) do |d|
      d.recent.length >= 2 && d.running.length == 1 && d.running.first != first.instance_id
    end
    second = description.recent[1]
    expect(second.instance_id).not_to eq(first.instance_id)
    expect(description.running.first).to eq(second.instance_id)

    # Let another fire time pass while the policy keeps cycling. The
    # schedule's own state must never claim that the old and new runs overlap.
    deadline = Time.now + 1.2
    while Time.now < deadline
      state = schedule_state(app, id)
      expect(state['running'].length).to be <= 1
      sleep 0.05
    end
    app.pause_schedule(id, note: 'stop cancel_other test')
  end

  # romancy TestScheduleOverlapCancelOtherRetriesWhileRunHoldsLock. Shikibu
  # has no Context#detach; the externally held row lock is the same lock a
  # running run holds, without occupying this worker's synchronous resumption loop.
  it 'cancel_other retries while the run holds its lock' do
    id = 'cancel-other-locked'
    app.create_schedule(Shikibu::Schedule.new(id: id, workflow: 'sched_cancel_other_locked',
                                              every: 1, overlap: 'cancel_other'))

    first = wait_for_schedule_description(app, id, timeout: 4) { |d| d.recent.length >= 1 }.recent.first
    wait_for_status(app, first.instance_id, Shikibu::Status::WAITING_FOR_MESSAGE)
    lock_id = lock_workflow_instance(app, first.instance_id)

    begin
      # Two failed cancellation attempts grow the persisted backoff from 1s to
      # 2s and then 4s while the locked run is still the only run.
      wait_for_schedule_state(app, id, timeout: 6) do |state|
        cancellation = state['cancelling'][first.instance_id]
        cancellation && cancellation['backoff'].to_f >= 4.0
      end
      state = schedule_state(app, id)
      expect(state['recent'].length).to eq(1)

      unlock_workflow_instance(app, first.instance_id, lock_id)
      lock_id = nil
      wait_for_status(app, first.instance_id, Shikibu::Status::CANCELLED, timeout: 6)
      description = wait_for_schedule_description(app, id, timeout: 8) do |d|
        d.recent.length >= 2 && d.running.length == 1 && d.running.first != first.instance_id
      end
      expect(description.recent[1].instance_id).not_to eq(first.instance_id)
      app.pause_schedule(id, note: 'stop cancel_other lock test')
    ensure
      unlock_workflow_instance(app, first.instance_id, lock_id) if lock_id
    end
  end

  # romancy TestScheduleOverlapCancelOtherReplacesWaitingFire.
  it 'cancel_other replaces the waiting fire with a newer one and counts it skipped' do
    id = 'cancel-other-replace'
    app.create_schedule(Shikibu::Schedule.new(id: id, workflow: 'sched_cancel_other_replace',
                                              every: 1, overlap: 'cancel_other'))

    first = wait_for_schedule_description(app, id, timeout: 4) { |d| d.recent.length >= 1 }.recent.first
    wait_for_status(app, first.instance_id, Shikibu::Status::WAITING_FOR_MESSAGE)
    run_lock_id = lock_workflow_instance(app, first.instance_id)
    schedule_lock_id = nil

    begin
      first_buffered = Shikibu::Schedules.parse_time(
        wait_for_schedule_state(app, id, timeout: 4) { |state| state['buffered_fire'] }['buffered_fire']
      )
      replaced_state = wait_for_schedule_state(app, id, timeout: 6) do |state|
        buffered = Shikibu::Schedules.parse_time(state['buffered_fire'])
        buffered && state['skipped'] >= 1 && buffered > first_buffered
      end
      expect(replaced_state['recent'].length).to eq(1)

      # Freeze the schedule, then read the waiting fire. Once its lock is held
      # no worker can apply or replace it.
      schedule_instance = find_schedule_instance(app, id)
      schedule_lock_id = lock_workflow_instance(app, schedule_instance[:instance_id])
      frozen_state = schedule_state(app, id)
      expect(frozen_state['buffered_fire']).not_to be_nil
      expect(frozen_state['skipped']).to be >= 1
      replaced_fire = Shikibu::Schedules.parse_time(frozen_state['buffered_fire'])

      unlock_workflow_instance(app, first.instance_id, run_lock_id)
      run_lock_id = nil
      unlock_workflow_instance(app, schedule_instance[:instance_id], schedule_lock_id)
      schedule_lock_id = nil

      wait_for_status(app, first.instance_id, Shikibu::Status::CANCELLED, timeout: 6)
      description = wait_for_schedule_description(app, id, timeout: 8) { |d| d.recent.length >= 2 }
      expect(description.recent[1].fire_time).to be > first_buffered
      expect(description.recent[1].fire_time).not_to be < replaced_fire
      expect(description.skipped).to be >= frozen_state['skipped']
      app.pause_schedule(id, note: 'stop cancel_other replace test')
    ensure
      unlock_workflow_instance(app, first.instance_id, run_lock_id) if run_lock_id && first
      if schedule_lock_id && schedule_instance
        unlock_workflow_instance(app, schedule_instance[:instance_id], schedule_lock_id)
      end
    end
  end
end
