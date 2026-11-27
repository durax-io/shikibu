# frozen_string_literal: true

require 'spec_helper'

# Sidekiq is not a dependency: a minimal stand-in lets the integration's job
# classes load so that their #perform can run directly.
unless defined?(Sidekiq::Job)
  module Sidekiq
    module Job
      def self.included(base)
        base.extend(ClassMethods)
      end

      # The class-level Sidekiq API the integration uses; perform_async records
      module ClassMethods
        def sidekiq_options(*); end

        def perform_in(*); end

        def perform_async(*args)
          enqueued << args
        end

        def enqueued
          @enqueued ||= []
        end
      end
    end
  end
end
load File.expand_path('../../lib/shikibu/integrations/sidekiq.rb', __dir__)

class SkSleeper < Shikibu::Workflow
  workflow_name 'sk_sleeper'

  def execute
    sleep 1
    { woke: true }
  end
end

RSpec.describe 'Sidekiq TimerWorker' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'sidekiq-timer', auto_migrate: true) }
  let(:storage) { app.storage }
  let(:timer_worker) { Shikibu::Integrations::Sidekiq::TimerWorker.new }
  let(:resumes) { Shikibu::Integrations::Sidekiq::ResumeWorker.enqueued }

  before do
    Shikibu.clear_registry!
    app.register(SkSleeper)
    allow(Shikibu).to receive(:app).and_return(app)
    resumes.clear
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def timer_of(iid)
    storage.db[:workflow_timer_subscriptions].where(instance_id: iid).first
  end

  def make_due(iid)
    storage.db[:workflow_timer_subscriptions].where(instance_id: iid).update(expires_at: Time.now.utc - 60)
  end

  def timer_events(iid)
    storage.get_history(iid).count { |h| h[:event_type] == Shikibu::EventType::TIMER_EXPIRED }
  end

  it 'fires a due timer of a waiting instance and enqueues its resume' do
    iid = app.start_workflow(SkSleeper)
    timer_id = timer_of(iid)[:timer_id]
    make_due(iid)

    timer_worker.perform(iid, timer_id)
    expect(app.get_status(iid)).to eq('running')
    expect(timer_of(iid)).to be_nil
    expect(resumes).to eq([[iid]])

    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('completed')
  end

  it 'leaves a timer that is not due yet' do
    iid = app.start_workflow(SkSleeper)
    timer_worker.perform(iid, timer_of(iid)[:timer_id])
    expect(app.get_status(iid)).to eq('waiting_for_timer')
    expect(timer_of(iid)).not_to be_nil
    expect(resumes).to be_empty
  end

  it 'does not revive a finished instance and drops its timer' do
    iid = app.start_workflow(SkSleeper)
    timer_id = timer_of(iid)[:timer_id]
    make_due(iid)
    storage.db[:workflow_instances].where(instance_id: iid).update(status: 'cancelled')

    timer_worker.perform(iid, timer_id)
    expect(app.get_status(iid)).to eq('cancelled')
    expect(timer_of(iid)).to be_nil
    expect(timer_events(iid)).to eq(0)
    expect(resumes).to be_empty
  end

  it 'skips while another run holds the lock and fires once it is released' do
    iid = app.start_workflow(SkSleeper)
    timer_id = timer_of(iid)[:timer_id]
    make_due(iid)
    expect(storage.try_acquire_lock(iid, 'other-run#1')).to be(true)

    timer_worker.perform(iid, timer_id)
    expect(app.get_status(iid)).to eq('waiting_for_timer')
    expect(timer_events(iid)).to eq(0)

    storage.release_lock(iid, 'other-run#1')
    timer_worker.perform(iid, timer_id)
    expect(app.get_status(iid)).to eq('running')
    expect(timer_events(iid)).to eq(1)
  end
end
