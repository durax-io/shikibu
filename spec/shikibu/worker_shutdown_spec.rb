# frozen_string_literal: true

# A graceful worker shutdown hands the leader lock back, so the next process
# does not wait out its lease (SEMANTICS §1).
RSpec.describe 'Worker shutdown' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'shutdown-test', auto_migrate: true) }
  let(:storage) { app.storage }

  after do
    app.shutdown if app.running?
    storage.close
    TestDatabase.cleanup
  end

  it 'releases the leader lock when the worker stops' do
    app.start

    deadline = Time.now + 5
    sleep 0.05 until app.worker.leader? || Time.now > deadline
    expect(app.worker.leader?).to be true

    app.worker.stop

    expect(storage.try_acquire_system_lock('shikibu_leader', 'another-worker', timeout: 30)).to be true
  end
end
