# frozen_string_literal: true

require 'spec_helper'

class StaleTimerRecurWorkflow < Shikibu::Workflow
  workflow_name 'stale_timer_recur_workflow'

  def execute(iteration: 0)
    if iteration.zero?
      sleep 1
      recur(iteration: 1)
    else
      sleep 3600
      { done: true }
    end
  end
end

class StaleTimerSequentialWorkflow < Shikibu::Workflow
  workflow_name 'stale_timer_sequential_workflow'

  def execute
    sleep 1
    sleep 3600
    { done: true }
  end
end

RSpec.describe 'stale timer reads' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'timer-stale-read', auto_migrate: true) }
  let(:storage) { app.storage }
  let(:worker) { Shikibu::Worker.new(app) }

  before do
    Shikibu.clear_registry!
    app.register(StaleTimerRecurWorkflow)
    app.register(StaleTimerSequentialWorkflow)
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def timer_row(instance_id)
    storage.db[:workflow_timer_subscriptions].where(instance_id: instance_id).first
  end

  def make_due(timer)
    storage.db[:workflow_timer_subscriptions]
           .where(id: timer[:id])
           .update(expires_at: Time.now.utc - 60)
  end

  def expired_history(instance_id, timer_id)
    storage.get_history(instance_id).select do |event|
      event[:event_type] == Shikibu::EventType::TIMER_EXPIRED && event[:activity_id] == timer_id
    end
  end

  it 'does not end the next iteration sleep for a timer row read before a recur' do
    instance_id = app.start_workflow(StaleTimerRecurWorkflow, instance_id: 'stale-timer-recur')
    expect(app.get_status(instance_id)).to eq('waiting_for_timer')

    captured = timer_row(instance_id)
    expect(captured[:id]).not_to be_nil
    expect(captured[:timer_id]).to eq('timer:1')
    make_due(captured)

    expect(worker.fire_timer(captured)).to be(true)
    app.resume_workflow(instance_id)
    expect(app.get_status(instance_id)).to eq('recurred')

    app.resume_workflow(instance_id)
    expect(app.get_status(instance_id)).to eq('waiting_for_timer')
    replacement = timer_row(instance_id)
    expect(replacement[:timer_id]).to eq(captured[:timer_id])
    expect(replacement[:id]).not_to eq(captured[:id])
    expect(storage.get_instance(instance_id)[:locked_by]).to be_nil

    expect(worker.fire_timer(captured)).to be(false)
    expect(app.get_status(instance_id)).to eq('waiting_for_timer')
    expect(timer_row(instance_id)&.dig(:id)).to eq(replacement[:id])
    expect(expired_history(instance_id, captured[:timer_id])).to be_empty
  end

  it 'does not wake an instance for a timer row read before its next sleep began' do
    instance_id = app.start_workflow(StaleTimerSequentialWorkflow, instance_id: 'stale-timer-sequential')
    expect(app.get_status(instance_id)).to eq('waiting_for_timer')

    captured = timer_row(instance_id)
    expect(captured[:id]).not_to be_nil
    expect(captured[:timer_id]).to eq('timer:1')
    make_due(captured)

    expect(worker.fire_timer(captured)).to be(true)
    app.resume_workflow(instance_id)
    expect(app.get_status(instance_id)).to eq('waiting_for_timer')

    next_timer = timer_row(instance_id)
    expect(next_timer[:timer_id]).to eq('timer:2')

    expect(worker.fire_timer(captured)).to be(false)
    expect(app.get_status(instance_id)).to eq('waiting_for_timer')
    expect(timer_row(instance_id)&.dig(:id)).to eq(next_timer[:id])
  end
end
