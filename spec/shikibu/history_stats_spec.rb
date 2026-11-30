# frozen_string_literal: true

require 'spec_helper'

class HistoryStatsCountsWorkflow < Shikibu::Workflow
  workflow_name 'history_stats_counts_wf'

  def execute
    at_start = history_stats
    activity(:first) { 'one' }
    after_one = history_stats
    activity(:second) { 'two' }
    after_two = history_stats
    { at_start: at_start.events, after_one: after_one.events, after_two: after_two.events,
      bytes_positive: [at_start, after_one, after_two].all? { |stats| stats.bytes >= 0 } }
  end
end

class HistoryStatsReplayWorkflow < Shikibu::Workflow
  workflow_name 'history_stats_replay_wf'
  class << self
    attr_accessor :seen
  end

  def execute
    stats = history_stats
    self.class.seen << stats.events
    subscribe 'history-stats-release', mode: :direct
    receive('history-stats-release', mode: :direct)
    { events: stats.events }
  end
end

class HistoryStatsRecurWorkflow < Shikibu::Workflow
  workflow_name 'history_stats_recur_wf'

  def execute(iteration: 0)
    if iteration.zero?
      activity(:before_recur) { 'x' }
      recur(iteration: 1)
    else
      { events: history_stats.events }
    end
  end
end

class HistoryStatsActivityWorkflow < Shikibu::Workflow
  workflow_name 'history_stats_activity_wf'
  class << self
    attr_accessor :inside
  end

  def execute
    history_stats
    activity(:reads_live) do
      self.class.inside = history_stats
      'done'
    end
    { done: true }
  end
end

RSpec.describe 'History stats' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'stats-test', auto_migrate: true) }
  let(:storage) { app.storage }

  before do
    Shikibu.clear_registry!
    [HistoryStatsCountsWorkflow, HistoryStatsReplayWorkflow, HistoryStatsRecurWorkflow,
     HistoryStatsActivityWorkflow].each { |workflow| app.register(workflow) }
    HistoryStatsReplayWorkflow.seen = []
    HistoryStatsActivityWorkflow.inside = nil
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  it 'counts the rows and bytes recorded before each call, not the call itself' do
    iid = app.start_workflow(HistoryStatsCountsWorkflow, instance_id: 'stats-counts')
    output = app.get_result(iid)[:output]
    # Live history before the three calls is: empty; first stats + first
    # activity; those plus second stats + second activity.
    expect(output).to eq({ at_start: 0, after_one: 2, after_two: 4, bytes_positive: true })
    expect(storage.get_history(iid).length).to eq(5)

    events, bytes = storage.get_history_stats(iid)
    expect(events).to eq(5)
    expect(bytes).to be_positive
  end

  it 'returns the first-run answer on replay without reading again' do
    iid = app.start_workflow(HistoryStatsReplayWorkflow, instance_id: 'stats-replay')
    expect(app.get_status(iid)).to eq('waiting_for_message')

    app.send_to_workflow(iid, 'history-stats-release', 'go')
    app.resume_workflow(iid)
    expect(app.get_result(iid)[:output]).to eq({ events: 0 })
    expect(HistoryStatsReplayWorkflow.seen).to eq([0, 0])
    expect(storage.get_history(iid).length).to eq(2) # stats record + message delivery
  end

  it 'counts only the current iteration after recur' do
    iid = app.start_workflow(HistoryStatsRecurWorkflow, instance_id: 'stats-recur')
    expect(app.get_status(iid)).to eq('recurred')

    app.resume_workflow(iid)
    # Shikibu starts an iteration with empty history (there is no recur
    # bootstrap record), so the first stats call reads zero.
    expect(app.get_result(iid)[:output]).to eq({ events: 0 })
    expect(storage.get_history(iid).length).to eq(1)
  end

  it 'reads live history inside an activity and records nothing there' do
    iid = app.start_workflow(HistoryStatsActivityWorkflow, instance_id: 'stats-activity')
    expect(app.get_result(iid)[:output]).to eq({ done: true })
    expect(HistoryStatsActivityWorkflow.inside.events).to eq(1)
    expect(HistoryStatsActivityWorkflow.inside.bytes).to be_positive
    expect(storage.get_history(iid).length).to eq(2)
    expect(storage.get_history(iid).count { |event| event[:activity_id].start_with?('shikibu.history_stats') }).to eq(1)
  end

  it 'counts stored bytes, not characters, for JSON and binary event data' do
    storage.save_workflow_definition(workflow_name: 'stats_plain', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: 'stats-bytes', workflow_name: 'stats_plain', source_hash: 'h',
                            owner_service: 'test', input_data: {})
    json = JSON.generate({ text: 'é' })
    binary = [0, 255, 1].pack('C*')
    storage.append_history(instance_id: 'stats-bytes', activity_id: 'json-row', event_type: 'ActivityCompleted',
                           event_data: JSON.parse(json, symbolize_names: true))
    storage.append_history(instance_id: 'stats-bytes', activity_id: 'binary-row', event_type: 'ActivityCompleted',
                           event_data: binary, data_type: Shikibu::DataType::BINARY)

    expect(storage.get_history_stats('stats-bytes')).to eq([2, json.bytesize + binary.bytesize])
  end
end
