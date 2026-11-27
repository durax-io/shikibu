# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'Cancellation rules' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'cancel-rules', auto_migrate: true) }
  let(:storage) { app.storage }

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def plain_instance(instance_id, status: Shikibu::Status::RUNNING)
    storage.save_workflow_definition(workflow_name: 'cancel_plain', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: instance_id, workflow_name: 'cancel_plain', source_hash: 'h',
                            owner_service: 'test', input_data: {}, status: status)
  end

  it 'refuses to cancel a compensating instance and its compensations run to the end' do
    calls = 0
    Shikibu.register_compensation(:cancel_rules_undo) { |_ctx, **| calls += 1 }
    plain_instance('cancel-compensating')
    storage.push_compensation(instance_id: 'cancel-compensating', activity_id: 'step:1',
                              activity_name: 'cancel_rules_undo', args: {})
    storage.update_instance_status('cancel-compensating', Shikibu::Status::COMPENSATING)

    expect(storage.cancel_instance('cancel-compensating')).to be(false)
    expect(app.get_status('cancel-compensating')).to eq('compensating')

    app.resume_workflow('cancel-compensating')
    expect(calls).to eq(1)
    expect(app.get_status('cancel-compensating')).to eq('failed')
  end

  it 'cancels a recurred instance' do
    plain_instance('cancel-recurred', status: Shikibu::Status::RECURRED)

    expect(storage.cancel_instance('cancel-recurred')).to be(true)
    expect(app.get_status('cancel-recurred')).to eq('cancelled')
  end
end
