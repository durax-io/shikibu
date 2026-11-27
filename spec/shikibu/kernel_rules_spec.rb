# frozen_string_literal: true

require 'spec_helper'
require 'shikibu/supervisor'

$kr_side_effects = 0

class KrCompetingReceiver < Shikibu::Workflow
  workflow_name 'kr_competing_receiver'

  def execute
    subscribe 'kr-q', mode: :competing
    { got: receive('kr-q').data }
  end
end

class KrReceiveWithTimeout < Shikibu::Workflow
  workflow_name 'kr_receive_with_timeout'

  def execute
    subscribe 'kr-t', mode: :broadcast
    { got: receive('kr-t', timeout: 30).data }
  rescue Shikibu::MessageTimeoutError
    { timed_out: true }
  end
end

class KrSleepThenWork < Shikibu::Workflow
  workflow_name 'kr_sleep_then_work'

  def execute
    sleep 1
    activity(:work) { $kr_side_effects += 1 }
    { worked: true }
  end
end

class KrCancelledMidRun < Shikibu::Workflow
  workflow_name 'kr_cancelled_mid_run'

  def execute(then_receive: false)
    activity(:step) do
      # A supervisor (or operator) cancels without holding the lock
      iid = ctx.instance_id
      Thread.new { ctx.storage.cancel_instance(iid) }.join
      'step'
    end
    receive('kr-after-cancel') if then_receive
    { finished: true }
  end
end

class KrFailWithFsCompensation < Shikibu::Workflow
  workflow_name 'kr_fail_with_fs_compensation'

  def execute
    activity(:step) { 1 }
    on_failure :kr_fs_undo
    raise 'boom'
  end
end

class KrSupChild < Shikibu::Workflow
  workflow_name 'kr_sup_child'

  def execute
    {}
  end
end

class KrLostLease < Shikibu::Workflow
  workflow_name 'kr_lost_lease'

  def execute
    subscribe 'kr-fence-q', mode: :competing
    publish 'kr-fence-q', { job: 1 }
    # Another worker takes the lease over mid-run
    ctx.storage.db[:workflow_instances].where(instance_id: ctx.instance_id).update(locked_by: 'thief#1')
    $kr_outcomes = {
      register: kr_attempt { Shikibu::Actors.register_name(ctx, 'kr-fence-name') },
      publish: kr_attempt { publish 'kr-fence-pub', { late: true } },
      post: kr_attempt { Shikibu::Tasks.post_task(ctx, 'kr-fence-tasks', {}) },
      receive: kr_attempt { receive 'kr-fence-q' }
    }
    {}
  end

  private

  def kr_attempt
    yield
    nil
  rescue Shikibu::RunAbortedError, StandardError => e
    e
  end
end

# Kernel rules shared with romancy/edda: delivery only into a registered
# wait, fenced wait registration, absorbing terminal statuses, requeue and
# receive-timeout hygiene, supervisor temporaries, compensation context.
RSpec.describe 'Kernel rules' do
  let(:app) { Shikibu::App.new(database_url: TestDatabase.url, service_name: 'kernel-rules', auto_migrate: true) }
  let(:storage) { app.storage }

  before do
    Shikibu.clear_registry!
    [KrCompetingReceiver, KrReceiveWithTimeout, KrSleepThenWork, KrCancelledMidRun,
     KrFailWithFsCompensation, KrSupChild, KrLostLease].each { |w| app.register(w) }
    Shikibu.register_compensation(:kr_fs_undo) do |ctx, **|
      Shikibu::FS.write(ctx, "/actor/#{ctx.instance_id}/undo", 'undone', 0)
    end
  end

  after do
    app.shutdown
    Shikibu.clear_registry!
    TestDatabase.cleanup
  end

  def expire_timer(iid)
    storage.append_history(instance_id: iid, activity_id: 'timer:1',
                           event_type: Shikibu::EventType::TIMER_EXPIRED, event_data: {})
    storage.remove_timer(instance_id: iid, timer_id: 'timer:1')
    storage.update_instance_status(iid, Shikibu::Status::RUNNING)
  end

  def plain_instance(instance_id)
    storage.save_workflow_definition(workflow_name: 'kr_plain', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: instance_id, workflow_name: 'kr_plain', source_hash: 'h',
                            owner_service: 't', input_data: {})
  end

  it 'delivers only into a registered wait and otherwise leaves the message pending' do
    iid = app.start_workflow(KrCompetingReceiver)
    storage.publish_message(channel: 'kr-q', data: { n: 1 })
    second = storage.publish_message(channel: 'kr-q', data: { n: 2 })
    # Resumed meanwhile: the instance runs although its wait is still registered
    storage.update_instance_status(iid, Shikibu::Status::RUNNING)

    expect(storage.deliver_channel_message(instance_id: iid, channel: 'kr-q', message_id: second,
                                           worker_id: 'w')).to be_nil
    expect(storage.get_history(iid)).to be_empty
    expect(storage.db[:channel_messages].where(channel: 'kr-q').count).to eq(2)

    app.resume_workflow(iid)
    expect(app.get_result(iid)[:output]).to eq({ got: { n: 1 } })
  end

  it 'a run that completes after a cancel landed leaves the instance cancelled' do
    iid = app.start_workflow(KrCancelledMidRun)
    expect(app.get_status(iid)).to eq('cancelled')
  end

  it 'a run cancelled before it suspends on a receive registers no wait and stops quietly' do
    iid = nil
    expect { iid = app.start_workflow(KrCancelledMidRun, then_receive: true) }.not_to output(/Lock lost/).to_stderr
    expect(app.get_status(iid)).to eq('cancelled')
    expect(storage.db[:channel_subscriptions].where(instance_id: iid).exclude(activity_id: nil).count).to eq(0)
  end

  it 'wait registration distinguishes a terminated instance from a lost lock' do
    plain_instance('kr-reg')
    storage.try_acquire_lock('kr-reg', 'holder#1')
    expect do
      storage.register_channel_wait(instance_id: 'kr-reg', worker_id: 'stale#0', channel: 'kr-ch',
                                    mode: 'broadcast', activity_id: 'receive:kr-ch:1')
    end.to raise_error(Shikibu::LockLostError) { |e| expect(e).not_to be_a(Shikibu::InstanceTerminatedError) }

    storage.cancel_instance('kr-reg')
    expect do
      storage.register_channel_wait(instance_id: 'kr-reg', worker_id: 'holder#1', channel: 'kr-ch',
                                    mode: 'broadcast', activity_id: 'receive:kr-ch:1')
    end.to raise_error(Shikibu::InstanceTerminatedError)
    expect(storage.get_subscription(instance_id: 'kr-reg', channel: 'kr-ch')).to be_nil
    expect(app.get_status('kr-reg')).to eq('cancelled')
  end

  it 'resuming a cancelled instance is a no-op' do
    $kr_side_effects = 0
    iid = app.start_workflow(KrSleepThenWork)
    expire_timer(iid) # the timer fired ...
    app.cancel_workflow(iid) # ... and a cancel landed before any worker resumed it

    expect(app.resume_workflow(iid)).to be_nil
    expect(app.get_status(iid)).to eq('cancelled')
    expect($kr_side_effects).to eq(0)
  end

  it 'a cancel landing between the status read and the run lock still stops the resume' do
    $kr_side_effects = 0
    iid = app.start_workflow(KrSleepThenWork)
    expire_timer(iid)
    allow(storage).to receive(:get_history).and_wrap_original do |m, *args|
      storage.cancel_instance(iid)
      m.call(*args)
    end

    app.resume_workflow(iid)
    expect(app.get_status(iid)).to eq('cancelled')
    expect($kr_side_effects).to eq(0)
  end

  it 'a timer suspend that finds the instance cancelled drops the timer it registered' do
    allow(storage).to receive(:register_timer).and_wrap_original do |m, **kw|
      storage.cancel_instance(kw[:instance_id]) # cancel lands mid-suspend
      m.call(**kw)
    end
    iid = app.start_workflow(KrSleepThenWork)
    expect(app.get_status(iid)).to eq('cancelled')
    expect(storage.db[:workflow_timer_subscriptions].where(instance_id: iid).count).to eq(0)
  end

  it 'requeue clears the wait of every instance it flips' do
    iid = app.start_workflow(KrReceiveWithTimeout)
    storage.publish_message(channel: 'kr-t', data: { n: 1 }) # wake-up missed
    expect(storage.requeue_channel_waits_with_pending).to eq(1)
    sub = storage.get_subscription(instance_id: iid, channel: 'kr-t')
    expect([sub[:activity_id], sub[:timeout_at]]).to eq([nil, nil])
    expect(app.get_status(iid)).to eq('running')
  end

  it 'a receive timeout fires only for the wait the scan saw, and only while waiting' do
    iid = app.start_workflow(KrReceiveWithTimeout)
    sub = storage.get_subscription(instance_id: iid, channel: 'kr-t')
    worker = Shikibu::Worker.new(app)

    # The scan saw an earlier deadline of this receive (re-registered since)
    worker.send(:handle_subscription_timeout, sub.merge(timeout_at: Time.now.utc - 60))
    expect(app.get_status(iid)).to eq('waiting_for_message')
    expect(storage.get_history(iid)).to be_empty

    # Not waiting any more: the stale wait is only cleared
    storage.update_instance_status(iid, Shikibu::Status::RUNNING)
    worker.send(:handle_subscription_timeout, storage.get_subscription(instance_id: iid, channel: 'kr-t'))
    expect(app.get_status(iid)).to eq('running')
    expect(storage.get_history(iid)).to be_empty
    expect(storage.get_subscription(instance_id: iid, channel: 'kr-t')[:activity_id]).to be_nil
  end

  it 'one_for_all stops a live temporary sibling instead of restarting it' do
    sup = Shikibu::Supervisor
    plain_instance('kr-sup')
    children = sup.initial_state([
                                   sup::ChildSpec.new(name: 'perm', workflow: 'kr_sup_child',
                                                      restart: sup::PERMANENT),
                                   sup::ChildSpec.new(name: 'temp', workflow: 'kr_sup_child',
                                                      restart: sup::TEMPORARY)
                                 ])['children']
    children = sup.sync_pass(storage, 'kr-sup', children, sup::ONE_FOR_ALL)['children']
    storage.update_instance_status('kr-sup:perm:g1', 'failed')

    out = sup.sync_pass(storage, 'kr-sup', children, sup::ONE_FOR_ALL)
    temp = out['children'].find { |c| c['spec']['name'] == 'temp' }
    expect(temp).to include('instance_id' => 'kr-sup:temp:g1', 'terminal' => true, 'final_status' => 'cancelled')
    expect(storage.get_instance('kr-sup:temp:g1')[:status]).to eq('cancelled')
    expect(storage.get_instance('kr-sup:temp:g2')).to be_nil
    expect(out['restarted_count']).to eq(1)
  end

  it 'compensation bodies may use the FS, in the run and after a crash' do
    expect { app.start_workflow(KrFailWithFsCompensation, instance_id: 'kr-comp-1') }.to raise_error('boom')
    expect(storage.fs_get('/actor/kr-comp-1/undo')[:data]).to eq('undone')

    storage.save_workflow_definition(workflow_name: 'kr_comp', source_hash: 'h', source_code: '')
    storage.create_instance(instance_id: 'kr-comp-2', workflow_name: 'kr_comp', source_hash: 'h',
                            owner_service: 't', input_data: {})
    storage.push_compensation(instance_id: 'kr-comp-2', activity_id: 'step:1', activity_name: 'kr_fs_undo', args: {})
    storage.update_instance_status('kr-comp-2', Shikibu::Status::COMPENSATING)
    app.resume_workflow('kr-comp-2')
    expect(storage.fs_get('/actor/kr-comp-2/undo')[:data]).to eq('undone')
    expect(app.get_status('kr-comp-2')).to eq('failed')
  end

  # --- TLA+ review: atomic consumption, claim ordering, fenced appends,
  # SQLite write transactions, supervisor cancel outcomes ---

  it 'a run that lost its lease leaves no effects' do
    expect { app.start_workflow(KrLostLease) }.to output(/Lock lost/).to_stderr
    expect($kr_outcomes[:register]).to be_a(Shikibu::LockLostError)
    later = $kr_outcomes.values_at(:publish, :post, :receive)
    expect(later).to all(be_a(Shikibu::RunAbortedError))
    expect(later.uniq.size).to eq(1)

    expect(storage.whereis_actor('kr-fence-name')).to be_nil
    expect(storage.db[:channel_messages].where(channel: 'kr-fence-pub').count).to eq(0)
    expect(storage.db[:actor_tasks].where(channel: 'kr-fence-tasks').count).to eq(0)
    queued = storage.db[:channel_messages].where(channel: 'kr-fence-q').first
    expect(queued).not_to be_nil
    plain_instance('kr-other-consumer')
    expect(storage.claim_message(message_id: queued[:message_id], instance_id: 'kr-other-consumer')).to be(true)
  end

  it 'a step that touches its subscription does not deadlock against a concurrent cancel' do
    plain_instance('kr-dl')
    storage.try_acquire_lock('kr-dl', 'run#1')
    ctx = Shikibu::WorkflowContext.new(instance_id: 'kr-dl', workflow_name: 'kr_plain', worker_id: 'w',
                                       lock_id: 'run#1', storage: storage)
    Shikibu::Channels.subscribe(ctx, 'kr-dl-ch', mode: :broadcast)
    storage.publish_message(channel: 'kr-dl-ch', data: { n: 1 })
    effect_applied = Queue.new
    allow(storage).to receive(:append_history).and_wrap_original do |m, **kw|
      if Thread.current[:kr_step]
        effect_applied << true
        sleep 0.5 # the cancel takes what it can meanwhile
      end
      m.call(**kw)
    end

    step = Thread.new do
      Thread.current[:kr_step] = true
      Shikibu::Channels.try_receive(ctx, 'kr-dl-ch')
    rescue StandardError => e
      e
    end
    effect_applied.pop
    cancel = Thread.new do
      storage.cancel_instance('kr-dl')
    rescue StandardError => e
      e
    end

    expect([step.value, cancel.value]).to match([an_instance_of(Shikibu::Channels::Message), true])
    expect(app.get_status('kr-dl')).to eq('cancelled')
  end

  it 'competing claimers of one message queue up on the message row' do
    %w[kr-c1 kr-c2].each do |id|
      plain_instance(id)
      storage.try_acquire_lock(id, "#{id}#1")
    end
    storage.publish_message(channel: 'kr-race', data: { n: 1 })
    first_at_insert = Queue.new
    rival_at_insert = Queue.new
    # Pause the first claimer right before it inserts its claim
    allow(storage.db).to receive(:transaction).and_wrap_original do |m, *args, &blk|
      opts = args.last.is_a?(Hash) ? args.last : {}
      case opts[:savepoint] && Thread.current[:kr_claimer]
      when :first
        first_at_insert << true
        rival_at_insert.pop(timeout: 1) # the rival gets as far as it can meanwhile
      when :rival
        rival_at_insert << true
      end
      m.call(*args, &blk)
    end
    consume = lambda do |role, consumer|
      Thread.new do
        Thread.current[:kr_claimer] = role
        storage.transaction do
          storage.assert_lock_held!(consumer, "#{consumer}#1") # lock proof first, as a receive takes it
          msg = storage.get_next_message(channel: 'kr-race', mode: Shikibu::ChannelMode::COMPETING,
                                         instance_id: consumer)
          claimed = msg && storage.claim_message(message_id: msg[:message_id], instance_id: consumer)
          storage.delete_channel_message(msg[:message_id]) if claimed
          claimed
        end
      rescue StandardError => e
        e
      end
    end

    first = consume.call(:first, 'kr-c1')
    first_at_insert.pop
    rival = consume.call(:rival, 'kr-c2')
    expect([first.value, rival.value]).to contain_exactly(true, be_falsey)
    expect(storage.db[:channel_messages].where(channel: 'kr-race').count).to eq(0)
  end

  it 'orders a lease steal after an uncommitted fenced append' do
    plain_instance('kr-fa')
    storage.try_acquire_lock('kr-fa', 'old#1')
    storage.db[:workflow_instances].where(instance_id: 'kr-fa').update(lock_expires_at: Time.utc(2000, 1, 1))
    thief = nil
    storage.transaction do
      storage.append_history(instance_id: 'kr-fa', activity_id: 'act:1', lock_id: 'old#1',
                             event_type: Shikibu::EventType::ACTIVITY_COMPLETED, event_data: { result: 1 })
      thief = Thread.new { storage.try_acquire_lock('kr-fa', 'new#1') }
      expect(thief.join(0.3)).to be_nil # the steal waits for the append to commit
    end
    expect(thief.value).to be(true)
    expect(storage.get_history('kr-fa').size).to eq(1)
  end

  it 'a wait registration succeeds when another connection writes during its pending re-check' do
    plain_instance('kr-rw')
    storage.try_acquire_lock('kr-rw', 'run#1')
    writer = nil
    in_window = nil
    allow(storage).to receive(:pending_channel_message?).and_wrap_original do |m, **kw|
      pending = m.call(**kw)
      writer = Thread.new do
        storage.db[:channel_messages].insert(channel: 'kr-rw-other', message_id: SecureRandom.uuid,
                                             data_type: 'json', data: '{}', published_at: Time.now.utc)
        :committed
      rescue Sequel::DatabaseError => e
        raise unless e.message.include?('database is locked')

        :busy # SQLite may refuse the writer instead (deadlock avoidance)
      end
      in_window = writer.join(0.3)&.value
      pending
    end

    registered = storage.register_channel_wait(instance_id: 'kr-rw', worker_id: 'run#1', channel: 'kr-rw',
                                               mode: Shikibu::ChannelMode::BROADCAST, activity_id: 'receive:1')
    expect(registered).to be(true)
    expect(app.get_status('kr-rw')).to eq('waiting_for_message')
    # SQLite takes the write lock at BEGIN: the writer commits after the
    # registration or gives up busy, never inside its window
    expect(in_window).not_to eq(:committed) if storage.db.database_type == :sqlite
    outcome = writer.value
    expect(outcome).to eq(:committed).or eq(:busy)
    expect(storage.db[:channel_messages].where(channel: 'kr-rw-other').count).to eq(outcome == :committed ? 1 : 0)
  end

  it 'a cascade cancel that finds a child already ended applies its restart mode' do
    sup = Shikibu::Supervisor
    plain_instance('kr-sup2')
    specs = { 'perm' => sup::PERMANENT, 'perm2' => sup::PERMANENT, 'trans' => sup::TRANSIENT,
              'temp' => sup::TEMPORARY }
    children = sup.initial_state(specs.map do |name, restart|
      sup::ChildSpec.new(name: name, workflow: 'kr_sup_child', restart: restart)
    end)['children']
    children = sup.sync_pass(storage, 'kr-sup2', children, sup::ONE_FOR_ALL)['children']
    storage.update_instance_status('kr-sup2:perm:g1', 'failed')
    # The siblings complete on their own between the sync's read and its cancel
    allow(storage).to receive(:cancel_instance).and_wrap_original do |m, id|
      storage.update_instance_status(id, 'completed')
      m.call(id)
    end

    out = sup.sync_pass(storage, 'kr-sup2', children, sup::ONE_FOR_ALL)
    by_name = out['children'].to_h { |c| [c['spec']['name'], c] }
    expect(by_name['trans']).to include('instance_id' => 'kr-sup2:trans:g1', 'terminal' => true,
                                        'final_status' => 'completed')
    expect(by_name['temp']).to include('instance_id' => 'kr-sup2:temp:g1', 'terminal' => true,
                                       'final_status' => 'completed')
    expect(by_name.values_at('perm', 'perm2').map { |c| c['instance_id'] })
      .to eq(%w[kr-sup2:perm:g2 kr-sup2:perm2:g2])
    expect(storage.get_instance('kr-sup2:trans:g2')).to be_nil
    expect(out['restarted_count']).to eq(2)
  end

  it 'the lock heartbeat keeps going after a transient refresh error' do
    calls = 0
    allow(storage).to receive(:refresh_lock) do
      calls += 1
      raise Sequel::DatabaseError, 'database is locked' if calls == 1

      calls == 2 # held on the retry, lost on the next tick
    end
    owner = Thread.new do
      sleep 5
      :still_running
    rescue Shikibu::LockLostError
      :lock_lost
    end
    engine = app.instance_variable_get(:@replay_engine)

    expect { engine.send(:start_lock_heartbeat, 'kr-hb', 'run#1', 0.3, owner).join(5) }
      .to output(/database is locked/).to_stderr
    expect(owner.value).to eq(:lock_lost)
  end
end
