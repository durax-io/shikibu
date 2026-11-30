# frozen_string_literal: true

require 'spec_helper'

class DeliveryWakeWaiterWorkflow < Shikibu::Workflow
  workflow_name 'delivery_wake_waiter'

  def execute
    subscribe 'delivery-wake', mode: :direct
    message = receive('delivery-wake', mode: :direct)
    { n: message.data[:n] }
  end
end

class DeliveryWakeSenderWorkflow < Shikibu::Workflow
  workflow_name 'delivery_wake_sender'

  def execute(target:)
    send_to(target, 'delivery-wake', { n: 7 })
    { sent: true }
  end
end

# A workflow that a message makes runnable is resumed at once by the process
# that delivered it. Before, it waited for the resumption loop's next poll,
# which backs off to a minute on an idle worker (NOTIFY wakes the loop on
# PostgreSQL only): a request to a worker idle for 35 seconds took 34.65 s.
RSpec.describe 'A delivery wakes the resumption loop' do
  # The loop polls every 30 seconds, so only a wake resumes the waiter in time.
  let(:app) do
    Shikibu::App.new(database_url: TestDatabase.url, service_name: 'delivery-wake', auto_migrate: true,
                     workflow_poll_interval: 30)
  end

  before do
    Shikibu.clear_registry!
    app.register(DeliveryWakeWaiterWorkflow)
    app.register(DeliveryWakeSenderWorkflow)
    app.start
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def wait_for_status(instance_id, status, timeout: 5)
    started = Time.now
    until app.storage.get_instance(instance_id)&.dig(:status) == status
      raise "#{instance_id} did not reach #{status}" if Time.now - started > timeout

      sleep 0.02
    end
  end

  it 'resumes the receiver of a message sent from outside workflows' do
    iid = app.start_workflow(DeliveryWakeWaiterWorkflow)
    wait_for_status(iid, Shikibu::Status::WAITING_FOR_MESSAGE)
    app.send_to_workflow(iid, 'delivery-wake', { n: 7 })
    wait_for_status(iid, Shikibu::Status::COMPLETED)
  end

  it 'resumes the receiver of a message a workflow sent' do
    iid = app.start_workflow(DeliveryWakeWaiterWorkflow)
    wait_for_status(iid, Shikibu::Status::WAITING_FOR_MESSAGE)
    app.start_workflow(DeliveryWakeSenderWorkflow, target: iid)
    wait_for_status(iid, Shikibu::Status::COMPLETED)
  end
end
