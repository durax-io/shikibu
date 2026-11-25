# frozen_string_literal: true

require 'spec_helper'
require 'shikibu/supervisor'

class SupChildGenaware < Shikibu::Workflow
  workflow_name 'sup_child_genaware'

  def execute
    raise 'first generation always fails' if ctx.instance_id.end_with?(':g1')

    { ok: true }
  end
end

class SupChildAlwaysFails < Shikibu::Workflow
  workflow_name 'sup_child_always_fails'

  def execute
    raise 'always fails'
  end
end

class SupChildQuick < Shikibu::Workflow
  workflow_name 'sup_child_quick'

  def execute
    { done: true }
  end
end

RSpec.describe 'Supervisor' do
  let(:app) do
    Shikibu::App.new(
      database_url: 'sqlite::memory:',
      service_name: 'sup-test',
      auto_migrate: true
    )
  end

  before do
    Shikibu.clear_registry!
    app.register(SupChildGenaware)
    app.register(SupChildAlwaysFails)
    app.register(SupChildQuick)
    app.start
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
  end

  def latest_supervisor_instance(app, wf_name)
    insts = app.list_workflows(workflow_name: wf_name, limit: 200)
    insts.max_by { |i| i[:started_at].to_s }
  end

  def wait_supervisor_status(app, wf_name, want, timeout: 160)
    deadline = Time.now + timeout
    while Time.now < deadline
      inst = latest_supervisor_instance(app, wf_name)
      return inst if inst && inst[:status].to_s == want

      sleep 0.3
    end
    nil
  end

  def find_child(app, child_name, gen)
    app.list_workflows(limit: 500).find { |i| i[:instance_id].to_s.end_with?(":#{child_name}:g#{gen}") }
  end

  it 'transient child fails at g1, restarts, completes at g2 — supervisor completes' do
    sup = Shikibu::Supervisor.define(
      'sup-t1',
      strategy: Shikibu::Supervisor::ONE_FOR_ONE,
      max_restarts: 10,
      within_seconds: 60,
      poll_seconds: 1,
      children: [
        Shikibu::Supervisor::ChildSpec.new(
          name: 'a', workflow: 'sup_child_genaware',
          input: {}, restart: Shikibu::Supervisor::TRANSIENT
        )
      ]
    )
    app.register(sup)
    sup.start(app)

    inst = wait_supervisor_status(app, 'sup-t1', 'completed')
    expect(inst).not_to be_nil, 'supervisor did not complete'
    g2 = find_child(app, 'a', 2)
    expect(g2).not_to be_nil
    expect(g2[:status].to_s).to eq('completed')
  end

  it 'permanent child hits the restart intensity cap' do
    sup = Shikibu::Supervisor.define(
      'sup-t2',
      strategy: Shikibu::Supervisor::ONE_FOR_ONE,
      max_restarts: 1,
      within_seconds: 60,
      poll_seconds: 1,
      children: [
        Shikibu::Supervisor::ChildSpec.new(
          name: 'a', workflow: 'sup_child_quick',
          input: {}, restart: Shikibu::Supervisor::PERMANENT
        )
      ]
    )
    app.register(sup)
    sup.start(app)

    inst = wait_supervisor_status(app, 'sup-t2', 'failed')
    expect(inst).not_to be_nil, 'supervisor did not hit the intensity cap'
    expect(find_child(app, 'a', 2)).not_to be_nil
  end

  it 'temporary child is never restarted' do
    sup = Shikibu::Supervisor.define(
      'sup-t3',
      strategy: Shikibu::Supervisor::ONE_FOR_ONE,
      max_restarts: 10,
      within_seconds: 60,
      poll_seconds: 1,
      children: [
        Shikibu::Supervisor::ChildSpec.new(
          name: 'a', workflow: 'sup_child_always_fails',
          input: {}, restart: Shikibu::Supervisor::TEMPORARY
        )
      ]
    )
    app.register(sup)
    sup.start(app)

    inst = wait_supervisor_status(app, 'sup-t3', 'completed')
    expect(inst).not_to be_nil, 'supervisor did not complete'
    expect(find_child(app, 'a', 2)).to be_nil
  end
end
