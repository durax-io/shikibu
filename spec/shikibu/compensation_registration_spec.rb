# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'Compensation registration across replays' do
  let(:app) do
    Shikibu::App.new(database_url: TestDatabase.url, service_name: 'compensation-registration', auto_migrate: true)
  end

  before { Shikibu.clear_registry! }

  after do
    app.shutdown
    app.storage.close
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def instance_ids
    app.storage.instance_variable_get(:@db)[:workflow_instances].select_map(:instance_id)
  end

  def run_until_aborted
    yield
  rescue Shikibu::RunAbortedError
    nil
  end

  it 'does not store a compensation again when a replay reaches its on_failure' do
    undo_runs = []
    runs = 0
    Shikibu.register_compensation(:cr_undo_once) { |_ctx, **| undo_runs << :undo }
    workflow = Class.new(Shikibu::Workflow) do
      workflow_name 'cr_replayed_registration'
      define_method(:execute) do
        activity(:charge) { 1 }
        on_failure :cr_undo_once
        runs += 1
        raise Shikibu::RunAbortedError, 'run lost'
      end
    end
    app.register(workflow)

    run_until_aborted { app.start_workflow(workflow) }
    instance_id = instance_ids.first
    run_until_aborted { app.resume_workflow(instance_id) }

    expect(runs).to eq(2)
    expect(app.get_status(instance_id)).to eq('running')
    expect(app.storage.get_compensations(instance_id).size).to eq(1)
    expect(app.cancel_workflow(instance_id)).to be(true)
    expect(undo_runs).to eq([:undo])
  end

  it 'keeps two registrations of one compensation after one activity' do
    amounts = []
    Shikibu.register_compensation(:cr_undo_amount) { |_ctx, amount:| amounts << amount }
    workflow = Class.new(Shikibu::Workflow) do
      workflow_name 'cr_two_registrations'
      define_method(:execute) do
        activity(:charge) { 1 }
        on_failure :cr_undo_amount, amount: 1
        on_failure :cr_undo_amount, amount: 2
        raise 'roll back'
      end
    end
    app.register(workflow)

    expect { app.start_workflow(workflow) }.to raise_error(RuntimeError, 'roll back')

    expect(amounts.sort).to eq([1, 2])
  end

  it 'stores a registration of the next recur iteration' do
    undone = []
    Shikibu.register_compensation(:cr_undo_iteration) { |_ctx, n:| undone << n }
    workflow = Class.new(Shikibu::Workflow) do
      workflow_name 'cr_recur_registration'
      define_method(:execute) do |n: 0|
        activity(:charge) { n }
        on_failure :cr_undo_iteration, n: n
        recur(n: 1) if n.zero?
        raise 'roll back'
      end
    end
    app.register(workflow)

    begin
      app.start_workflow(workflow, n: 0)
    rescue StandardError
      nil
    end
    instance_id = instance_ids.first
    3.times do
      break if %w[failed completed].include?(app.get_status(instance_id))

      begin
        app.resume_workflow(instance_id)
      rescue StandardError
        nil
      end
    end

    expect(app.get_status(instance_id)).to eq('failed')
    expect(undone).to eq([1])
  end
end
