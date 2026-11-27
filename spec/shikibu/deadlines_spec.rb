# frozen_string_literal: true

require 'spec_helper'

$dl_stamps = []

# S13: neither a timer nor a receive timeout fires before its deadline, on any
# backend (SQLite and MySQL store whole seconds).
class DeadlineWorkflow < Shikibu::Workflow
  workflow_name 'deadline_workflow'

  def execute
    stamp
    ctx.sleep(0.3)
    stamp
    begin
      ctx.receive('dl-empty', timeout: 0.3)
    rescue Shikibu::MessageTimeoutError
      nil
    end
    stamp
    {}
  end

  private

  def stamp
    activity(:stamp) { Time.now.to_f }
  end
end

RSpec.describe 'Deadlines never pass early' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'deadlines', auto_migrate: true) }

  before do
    Shikibu.clear_registry!
    app.register(DeadlineWorkflow)
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  it 'fires a sleep and a receive timeout no earlier than their deadlines' do
    app.start_workflow(DeadlineWorkflow, instance_id: 'dl-1')
    drive('dl-1')

    stamps = app.storage.get_history('dl-1').select { |h| h[:event_type] == Shikibu::EventType::ACTIVITY_COMPLETED }
    t1, t2, t3 = stamps.map { |h| h[:data][:result] }
    expect(t2 - t1).to be >= 0.3
    expect(t3 - t2).to be >= 0.3
  end

  describe 'round_up_deadline' do
    let(:now) { Time.utc(2026, 11, 27, 12, 0, 0.2r) }

    it 'rounds a future deadline with a fraction up to the next whole second (UTC)' do
      expect(Shikibu.round_up_deadline(Time.utc(2026, 11, 27, 12, 0, 0.5r), now))
        .to eq(Time.utc(2026, 11, 27, 12, 0, 1))
      expect(Shikibu.round_up_deadline(Time.new(2026, 11, 27, 21, 0, 0.5r, '+09:00'), now))
        .to eq(Time.utc(2026, 11, 27, 12, 0, 1))
    end

    it 'leaves a whole-second deadline and one already past as they are' do
      whole = Time.utc(2026, 11, 27, 12, 0, 3)
      past = Time.utc(2026, 11, 27, 12, 0, 0.1r)
      expect(Shikibu.round_up_deadline(whole, now)).to eq(whole)
      expect(Shikibu.round_up_deadline(past, now)).to eq(past)
    end

    it 'stores a sleep deadline on a whole second' do
      ctx = Shikibu::WorkflowContext.new(instance_id: 'dl-ctx', workflow_name: 'w', worker_id: 'w',
                                         storage: nil, lock_id: 'l', history_cache: {}, replaying: false)
      expect { ctx.sleep(0.3) }.to raise_error(Shikibu::WaitForTimerSignal) { |e|
        expect(e.expires_at.subsec).to eq(0)
        expect(e.expires_at).to be > Time.now.utc
      }
    end
  end

  # The leader's timer and timeout sweeps and the resumption, polled every
  # 10 ms: a deadline that passes early is caught by the first sweep after it.
  def drive(instance_id, within: 20)
    worker = Shikibu::Worker.new(app)
    storage = app.storage
    deadline = Time.now + within
    until app.get_status(instance_id) == 'completed'
      raise "#{instance_id} did not complete: #{app.get_status(instance_id)}" if Time.now > deadline

      storage.find_expired_timers.each { |timer| worker.fire_timer(timer) }
      storage.find_timed_out_subscriptions.each { |sub| worker.send(:handle_subscription_timeout, sub) }
      app.resume_workflow(instance_id) if app.get_status(instance_id) == 'running'
      sleep 0.01
    end
  end
end
