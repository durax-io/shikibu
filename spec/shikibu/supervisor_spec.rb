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

  def wait_instance_status(app, instance_id, want, timeout: 160)
    deadline = Time.now + timeout
    while Time.now < deadline
      inst = app.storage.get_instance(instance_id)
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
    sup_id = sup.start(app)

    inst = wait_instance_status(app, sup_id, 'completed')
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
    sup_id = sup.start(app)

    inst = wait_instance_status(app, sup_id, 'failed')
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
    sup_id = sup.start(app)

    inst = wait_instance_status(app, sup_id, 'completed')
    expect(inst).not_to be_nil, 'supervisor did not complete'
    expect(find_child(app, 'a', 2)).to be_nil
  end

  it 'spawns a child of another runtime with its framework, an empty hash and its empty input' do
    sup = Shikibu::Supervisor.define(
      'sup-fw',
      poll_seconds: 3600,
      children: [
        # A Go workflow with the name of a registered Ruby one
        Shikibu::Supervisor::ChildSpec.new(name: 'go', workflow: 'sup_child_quick', framework: 'go',
                                           restart: Shikibu::Supervisor::TEMPORARY),
        Shikibu::Supervisor::ChildSpec.new(name: 'py', workflow: 'sup_py_only_wf', framework: 'python',
                                           input: { n: 1 }, restart: Shikibu::Supervisor::TEMPORARY),
        Shikibu::Supervisor::ChildSpec.new(name: 'rb', workflow: 'sup_child_quick',
                                           restart: Shikibu::Supervisor::TEMPORARY)
      ]
    )
    app.register(sup)
    sup_id = sup.start(app)

    # The Ruby child runs here; the others are left to their runtimes
    expect(wait_instance_status(app, "#{sup_id}:rb:g1", 'completed')).not_to be_nil
    rows = app.storage.db[:workflow_instances].where(Sequel.like(:instance_id, "#{sup_id}:%")).all
              .to_h { |r| [r[:instance_id].delete_prefix("#{sup_id}:"), r] }
    expect(rows['go:g1']).to include(framework: 'go', source_hash: '', input_data: 'null',
                                     status: 'running', locked_by: nil)
    expect(rows['py:g1']).to include(framework: 'python', source_hash: '', status: 'running', locked_by: nil)
    expect(JSON.parse(rows['py:g1'][:input_data])).to eq('n' => 1)
    expect(rows['rb:g1']).to include(framework: 'ruby', source_hash: SupChildQuick.source_hash, input_data: '{}')
    %w[sup_child_quick sup_py_only_wf].each do |wf|
      expect(app.storage.get_workflow_definition(workflow_name: wf, source_hash: '')).not_to be_nil
    end
    expect(app.storage.claim_resumable_workflows(worker_id: 'probe#1',
                                                 workflow_names: %w[sup_child_quick sup_py_only_wf])).to eq([])
  end

  it 'gives a Ruby child registered only in another process the hash of its recorded definition' do
    app.storage.save_workflow_definition(workflow_name: 'sup_remote_rb', source_hash: 'remote-hash',
                                         source_code: '# defined by another worker')
    expect(Shikibu::Supervisor.child_source_hash(app.storage, 'sup_remote_rb', 'ruby')).to eq('remote-hash')
    # No definition anywhere: refuse to spawn a row no worker runs
    expect { Shikibu::Supervisor.child_source_hash(app.storage, 'sup_never_defined', 'ruby') }
      .to raise_error(Shikibu::WorkflowNotRegisteredError)
  end
end
