# frozen_string_literal: true

require 'spec_helper'
require 'shikibu/supervisor'

RSpec.describe 'Sandboxed actors' do
  let(:app) do
    Shikibu::App.new(
      database_url: 'sqlite::memory:',
      service_name: 'sandboxed-test',
      auto_migrate: true
    )
  end

  after do
    app.shutdown if app.running?
    app.storage.close
    Shikibu.clear_registry!
  end

  it 'denies capability minting to a sandboxed workflow' do
    wf = Class.new(Shikibu::Workflow) do
      workflow_name 'sandboxed_issue_spec'

      define_method(:execute) do
        Shikibu::Actors.issue_capability(ctx, 'channel_pub', 'orders')
        { outcome: 'allowed' }
      rescue Shikibu::SandboxedError
        { outcome: 'denied' }
      end
    end
    app.register(wf)

    instance_id = wf.start(app, sandboxed: true)
    instance = app.storage.get_instance(instance_id)
    expect(instance[:sandboxed]).to be true
    expect(instance[:output_data][:outcome]).to eq('denied')

    instance_id = wf.start(app)
    instance = app.storage.get_instance(instance_id)
    expect(instance[:sandboxed]).to be false
    expect(instance[:output_data][:outcome]).to eq('allowed')
  end

  it 'propagates sandboxing to a child workflow started by a sandboxed parent' do
    app_ref = app
    child = Class.new(Shikibu::Workflow) do
      workflow_name 'sandboxed_child_spec'

      define_method(:execute) do
        { ok: true }
      end
    end
    parent = Class.new(Shikibu::Workflow) do
      workflow_name 'sandboxed_parent_spec'

      define_method(:execute) do
        child_id = child.start(app_ref)
        { child_id: child_id }
      end
    end
    app.register(child)
    app.register(parent)

    parent_id = parent.start(app, sandboxed: true)
    parent_instance = app.storage.get_instance(parent_id)
    child_id = parent_instance[:output_data][:child_id]
    child_instance = app.storage.get_instance(child_id)

    expect(child_instance).not_to be_nil
    expect(child_instance[:sandboxed]).to be true
  end

  it 'rejects the explicit sandboxed spawn option from a sandboxed parent' do
    app_ref = app
    child = Class.new(Shikibu::Workflow) do
      workflow_name 'sandboxed_explicit_child_spec'

      define_method(:execute) do
        { ok: true }
      end
    end
    parent = Class.new(Shikibu::Workflow) do
      workflow_name 'sandboxed_explicit_parent_spec'

      define_method(:execute) do
        child.start(app_ref, sandboxed: true)
        { outcome: 'allowed' }
      rescue Shikibu::SandboxedError
        { outcome: 'denied' }
      end
    end
    app.register(child)
    app.register(parent)

    parent_id = parent.start(app, sandboxed: true)
    parent_instance = app.storage.get_instance(parent_id)
    expect(parent_instance[:output_data][:outcome]).to eq('denied')

    parent_id = parent.start(app)
    parent_instance = app.storage.get_instance(parent_id)
    expect(parent_instance[:output_data][:outcome]).to eq('allowed')
  end

  it 'propagates sandboxing across recur continuations' do
    wf = Class.new(Shikibu::Workflow) do
      workflow_name 'sandboxed_recur_spec'

      define_method(:execute) do |count: 0|
        ctx.recur(count: count + 1) if count.zero?
        { count: count }
      end
    end
    app.register(wf)

    original_id = wf.start(app, sandboxed: true)
    rows = app.storage.list_instances(workflow_name: 'sandboxed_recur_spec')
    expect(rows.length).to eq(2)
    expect(rows.map { |row| row[:sandboxed] }).to all(be true)
    continuation = rows.find { |row| row[:instance_id] != original_id }
    expect(continuation[:continued_from]).to eq(original_id)
  end

  it 'propagates sandboxing to supervised children' do
    child = Class.new(Shikibu::Workflow) do
      workflow_name 'sandboxed_sup_child_spec'

      define_method(:execute) do
        { done: true }
      end
    end
    app.register(child)
    app.start

    sup = Shikibu::Supervisor.define(
      'sandboxed-sup-spec',
      strategy: Shikibu::Supervisor::ONE_FOR_ONE,
      max_restarts: 2,
      within_seconds: 60,
      poll_seconds: 1,
      children: [
        Shikibu::Supervisor::ChildSpec.new(
          name: 'a', workflow: 'sandboxed_sup_child_spec',
          input: {}, restart: Shikibu::Supervisor::TEMPORARY
        )
      ]
    )
    app.register(sup)
    sup_id = sup.start(app, sandboxed: true)
    child_id = "#{sup_id}:a:g1"

    deadline = Time.now + 10
    child_instance = nil
    while Time.now < deadline
      child_instance = app.storage.get_instance(child_id)
      break if child_instance

      sleep 0.1
    end

    expect(child_instance).not_to be_nil
    expect(child_instance[:sandboxed]).to be true
  end
end
