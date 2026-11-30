# frozen_string_literal: true

require 'spec_helper'

class RequestRespondWorkflow < Shikibu::Workflow
  workflow_name 'request_respond_wf'

  def execute
    request = receive_request('approve')
    request.respond({ answer: request.data[:amount] * 2 })
    { done: true }
  end
end

class RequestRejectWorkflow < Shikibu::Workflow
  workflow_name 'request_reject_wf'

  def execute
    request = receive_request('approve')
    request.reject('not allowed')
    { done: true }
  end
end

class RequestNoAnswerWorkflow < Shikibu::Workflow
  workflow_name 'request_no_answer_wf'

  def execute
    receive_request('approve')
    { done: true }
  end
end

class RequestSecondAnswerWorkflow < Shikibu::Workflow
  workflow_name 'request_second_answer_wf'

  def execute
    request = receive_request('approve')
    request.respond('first')
    error = begin
      request.respond('second')
      nil
    rescue Shikibu::InvalidArgumentError => e
      e.message
    end
    { error: error }
  end
end

class RequestReplayWorkflow < Shikibu::Workflow
  workflow_name 'request_replay_wf'

  def execute
    request = receive_request('approve')
    request.respond('answered')
    subscribe 'request-replay-release', mode: :direct
    receive('request-replay-release', mode: :direct)
    { done: true }
  end
end

RequestTypedPayload = Data.define(:amount)

class RequestTypedWorkflow < Shikibu::Workflow
  workflow_name 'request_typed_wf'

  def execute
    request = receive_request('typed', type: RequestTypedPayload)
    request.respond({ doubled: request.data.amount * 2 })
    { done: true }
  end
end

class RequestActivityAnswerWorkflow < Shikibu::Workflow
  workflow_name 'request_activity_answer_wf'

  def execute
    request = receive_request('approve')
    activity(:answer_inside) { request.respond('from-activity') }
    { done: true }
  end
end

class RequestDuplicateWorkflow < Shikibu::Workflow
  workflow_name 'request_duplicate_wf'

  def execute
    first = receive_request('dedup')
    first.respond('first-answer')
    second = receive_request('dedup')
    second.respond('second-answer')
    { ids: [first.id, second.id] }
  end
end

RSpec.describe 'Requests' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'request-test', auto_migrate: true) }
  let(:storage) { app.storage }

  before do
    Shikibu.clear_registry!
    [RequestRespondWorkflow, RequestRejectWorkflow, RequestNoAnswerWorkflow, RequestSecondAnswerWorkflow,
     RequestReplayWorkflow, RequestTypedWorkflow, RequestDuplicateWorkflow,
     RequestActivityAnswerWorkflow].each { |workflow| app.register(workflow) }
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def wait_until(timeout: 2)
    started = Time.now
    until yield
      raise 'timed out waiting for condition' if Time.now - started > timeout

      sleep 0.01
    end
  end

  def request_thread(instance_id, name, data, request_id:, timeout: 2)
    Thread.new do
      app.request(instance_id, name, data, request_id: request_id, timeout: timeout)
    rescue StandardError => e
      e
    end
  end

  def reply_rows(instance_id, request_id)
    storage.channel_messages_after("durax.reply:#{instance_id}:#{request_id}", 0)
  end

  def plain_instance(instance_id)
    storage.save_workflow_definition(workflow_name: 'request_plain', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: instance_id, workflow_name: 'request_plain', source_hash: 'h',
                            owner_service: 'test', input_data: {})
  end

  it 'responds and uses the exact shared channel names and JSON messages' do
    iid = app.start_workflow(RequestRespondWorkflow, instance_id: 'request-respond')
    thread = request_thread(iid, 'approve', { 'amount' => 3 }, request_id: 'req-respond')
    wait_until { app.get_status(iid) == 'running' }
    app.resume_workflow(iid)

    expect(thread.value).to eq({ answer: 6 })
    rows = reply_rows(iid, 'req-respond')
    expect(rows.map { |row| row[:channel] }.uniq).to eq(["durax.reply:#{iid}:req-respond"])
    expect(rows.map { |row| row[:data] }).to eq(
      ['{"state":"accepted"}', '{"state":"done","data":{"answer":6}}']
    )
    expect(app.get_status(iid)).to eq('completed')
  end

  it 'rejects with a reason' do
    iid = app.start_workflow(RequestRejectWorkflow, instance_id: 'request-reject')
    thread = request_thread(iid, 'approve', {}, request_id: 'req-reject')
    wait_until { app.get_status(iid) == 'running' }
    app.resume_workflow(iid)

    error = thread.value
    expect(error).to be_a(Shikibu::RequestRejectedError)
    expect(error.reason).to eq('not allowed')
    expect(error.request_id).to eq('req-reject')
    expect(reply_rows(iid, 'req-reject').last[:data]).to eq('{"state":"rejected","reason":"not allowed"}')
  end

  it 'returns an answered request id again without sending or delivering it again' do
    iid = app.start_workflow(RequestRespondWorkflow, instance_id: 'request-answered')
    thread = request_thread(iid, 'approve', { 'amount' => 4 }, request_id: 'req-answered')
    wait_until { app.get_status(iid) == 'running' }
    app.resume_workflow(iid)
    expect(thread.value).to eq({ answer: 8 })
    expect(app.get_status(iid)).to eq('completed')

    # The instance is terminal now: if the caller tried to send again, the
    # direct-send checks would raise. The recorded final state is returned first.
    expect(app.request(iid, 'approve', { 'amount' => 4 }, request_id: 'req-answered', timeout: 0.2))
      .to eq({ answer: 8 })
    expect(reply_rows(iid, 'req-answered').length).to eq(2)
  end

  it 'does not send again when the reply channel already has accepted' do
    plain_instance('request-accepted')
    storage.publish_message(channel: 'durax.reply:request-accepted:req-accepted',
                            data: { 'state' => 'accepted' }, metadata: nil)

    expect { app.request('request-accepted', 'approve', {}, request_id: 'req-accepted', timeout: 0.12) }
      .to raise_error(Shikibu::MessageTimeoutError)
    expect(storage.channel_messages_after('durax.request.approve:request-accepted', 0)).to be_empty
  end

  it 'raises unanswered with the terminal status when the instance ends first' do
    iid = app.start_workflow(RequestNoAnswerWorkflow, instance_id: 'request-unanswered')
    thread = request_thread(iid, 'approve', {}, request_id: 'req-unanswered')
    wait_until { app.get_status(iid) == 'running' }
    app.resume_workflow(iid)

    error = thread.value
    expect(error).to be_a(Shikibu::RequestUnansweredError)
    expect(error.status).to eq('completed')
    expect(error.request_id).to eq('req-unanswered')
  end

  it 'raises the already-ended error for a new request to a terminal instance' do
    iid = app.start_workflow(RequestNoAnswerWorkflow, instance_id: 'request-terminal-new')
    thread = request_thread(iid, 'approve', {}, request_id: 'req-terminal-first')
    wait_until { app.get_status(iid) == 'running' }
    app.resume_workflow(iid)
    expect(thread.value).to be_a(Shikibu::RequestUnansweredError)

    expect { app.request(iid, 'approve', {}, request_id: 'req-terminal-new', timeout: 0.1) }
      .to raise_error(Shikibu::WorkflowAlreadyCompletedError)
  end

  it 'raises not-found for an unknown instance' do
    expect { app.request('missing-request', 'approve', {}, timeout: 0.1) }
      .to raise_error(Shikibu::WorkflowNotFoundError)
  end

  it 'times out and leaves the exact request wire message stored' do
    plain_instance('request-timeout')
    expect do
      app.request('request-timeout', 'approve', { 'amount' => 5 }, request_id: 'req-timeout', timeout: 0.12)
    end.to raise_error(Shikibu::MessageTimeoutError)

    rows = storage.channel_messages_after('durax.request.approve:request-timeout', 0)
    expect(rows.length).to eq(1)
    expect(rows.first[:channel]).to eq('durax.request.approve:request-timeout')
    expect(rows.first[:data]).to eq('{"id":"req-timeout","data":{"amount":5}}')
  end

  it 'skips a malformed message and processes the next valid request' do
    iid = app.start_workflow(RequestRespondWorkflow, instance_id: 'request-malformed')
    app.send_to_workflow(iid, 'durax.request.approve', { 'id' => '', 'data' => {} })
    app.send_to_workflow(iid, 'durax.request.approve', { 'id' => 'req-valid', 'data' => { 'amount' => 7 } })
    app.resume_workflow(iid)

    expect(app.get_result(iid)[:output]).to eq({ done: true })
    expect(reply_rows(iid, 'req-valid').map { |row| row[:data] }).to eq(
      ['{"state":"accepted"}', '{"state":"done","data":{"answer":14}}']
    )
  end

  it 'makes a second answer an invalid-argument error' do
    iid = app.start_workflow(RequestSecondAnswerWorkflow, instance_id: 'request-second')
    app.send_to_workflow(iid, 'durax.request.approve', { 'id' => 'req-second', 'data' => {} })
    app.resume_workflow(iid)

    expect(app.get_result(iid)[:output][:error]).to include('already answered')
    expect(reply_rows(iid, 'req-second').map { |row| row[:data] }).to eq(
      ['{"state":"accepted"}', '{"state":"done","data":"first"}']
    )
  end

  it 'does not execute accept or respond again on replay' do
    iid = app.start_workflow(RequestReplayWorkflow, instance_id: 'request-replay')
    app.send_to_workflow(iid, 'durax.request.approve', { 'id' => 'req-replay', 'data' => {} })
    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('waiting_for_message')
    expect(reply_rows(iid, 'req-replay').length).to eq(2)

    app.send_to_workflow(iid, 'request-replay-release', 'go')
    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('completed')
    expect(reply_rows(iid, 'req-replay').map { |row| row[:data] }).to eq(
      ['{"state":"accepted"}', '{"state":"done","data":"answered"}']
    )
  end

  it 'rejects typed data that does not validate and continues the loop' do
    iid = app.start_workflow(RequestTypedWorkflow, instance_id: 'request-typed')
    app.send_to_workflow(iid, 'durax.request.typed', { 'id' => 'req-bad-type', 'data' => {} })
    app.send_to_workflow(iid, 'durax.request.typed', { 'id' => 'req-good-type', 'data' => { 'amount' => 9 } })
    app.resume_workflow(iid)

    expect(app.get_status(iid)).to eq('completed')
    expect(reply_rows(iid, 'req-bad-type').last[:data])
      .to include('{"state":"rejected","reason":"failed to decode request data:')
    expect(reply_rows(iid, 'req-good-type').last[:data]).to eq('{"state":"done","data":{"doubled":18}}')
  end

  it 'skips a duplicate request id and waits for a distinct one' do
    iid = app.start_workflow(RequestDuplicateWorkflow, instance_id: 'request-duplicate')
    wire = { 'id' => 'req-dupe', 'data' => {} }
    app.send_to_workflow(iid, 'durax.request.dedup', wire)
    app.send_to_workflow(iid, 'durax.request.dedup', wire)
    app.resume_workflow(iid)

    expect(app.get_status(iid)).to eq('waiting_for_message')
    expect(reply_rows(iid, 'req-dupe').map { |row| row[:data] }).to eq(
      ['{"state":"accepted"}', '{"state":"done","data":"first-answer"}']
    )

    app.send_to_workflow(iid, 'durax.request.dedup', { 'id' => 'req-distinct', 'data' => {} })
    app.resume_workflow(iid)
    expect(app.get_result(iid)[:output]).to eq({ ids: %w[req-dupe req-distinct] })
    expect(reply_rows(iid, 'req-distinct').length).to eq(2)
  end

  it 'runs respond directly inside an activity body' do
    iid = app.start_workflow(RequestActivityAnswerWorkflow, instance_id: 'request-activity-answer')
    app.send_to_workflow(iid, 'durax.request.approve', { 'id' => 'req-inside-activity', 'data' => {} })
    app.resume_workflow(iid)

    expect(app.get_status(iid)).to eq('completed')
    expect(reply_rows(iid, 'req-inside-activity').map { |row| row[:data] }).to eq(
      ['{"state":"accepted"}', '{"state":"done","data":"from-activity"}']
    )
    expect(storage.get_history(iid).count { |event| event[:activity_id].start_with?('shikibu.respond') }).to eq(0)
  end

  it 'validates caller arguments' do
    plain_instance('request-args')
    expect { app.request('', 'approve', {}) }.to raise_error(Shikibu::InvalidArgumentError)
    expect { app.request('request-args', '', {}) }.to raise_error(Shikibu::InvalidArgumentError)
    expect { app.request('request-args', 'approve', {}, request_id: '') }.to raise_error(Shikibu::InvalidArgumentError)
    expect { app.request('request-args', 'approve', {}, request_id: 'x' * 201) }
      .to raise_error(Shikibu::InvalidArgumentError)
  end
end
