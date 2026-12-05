# frozen_string_literal: true

module Shikibu
  # Background worker for workflow processing
  class Worker
    WORKFLOW_POLL_INTERVAL = 1
    TIMER_CHECK_INTERVAL = 10
    STALE_LOCK_INTERVAL = 60
    MESSAGE_CHECK_INTERVAL = 5
    MESSAGE_CLEANUP_INTERVAL = 3600 # 1 hour
    DEFAULT_MESSAGE_RETENTION_DAYS = 7

    attr_reader :app, :storage, :worker_id, :leader_lock_id, :resume_wake_event, :message_wake_event, :outbox_wake_event

    def initialize(app)
      @app = app
      @storage = app.storage
      @worker_id = app.worker_id
      # SEMANTICS §1: the leader lock holder is unique to this process even
      # when worker_id is a configured, exclusive identity shared with a
      # restarted predecessor. Instance-lock identities have the same shape.
      @leader_lock_id = new_lock_identity(worker_id)
      @running = false
      @threads = []
      @is_leader = false
      @leader_tasks = []
      # Instances whose run aborted, locked under a hold identity until one
      # poll interval has passed (see hold_back). Only the resumption loop
      # uses it.
      @holds = {}

      # Wake events for NOTIFY integration
      @resume_wake_event = Notify::WakeEvent.new
      @message_wake_event = Notify::WakeEvent.new
      @outbox_wake_event = Notify::WakeEvent.new
    end

    def start
      return if @running

      @running = true

      # All workers run these
      @threads << Thread.new { run_workflow_resumption }
      @threads << Thread.new { run_message_delivery }

      # Leader election and leader-only tasks
      @threads << Thread.new { run_leader_election }
    end

    def stop
      @running = false
      @resume_wake_event.signal
      @message_wake_event.signal
      @outbox_wake_event.signal
      stop_leader_tasks
      @threads.each { |t| t.join(5) }
      @threads.clear
    end

    def running?
      @running
    end

    def leader?
      @is_leader
    end

    # Fire one expired timer (the in-process timer loop and the Sidekiq
    # TimerWorker both come here). Under the instance lock with fenced
    # writes, and only while the instance still waits for a timer, so a stale
    # timer never revives a finished or cancelled instance; a finished
    # instance's timer is deleted. Returns true when the instance was set
    # running, false when it was skipped (retry later while a run holds the
    # lock or the instance is not waiting).
    def fire_timer(timer)
      instance_id = timer[:instance_id]
      timer_id = timer[:timer_id]
      activity_id = timer[:activity_id]
      row_id = timer[:id]
      fired = false

      with_instance_lock(instance_id) do |lock_id|
        status = storage.get_instance(instance_id)&.dig(:status)
        next unless status == Status::WAITING_FOR_TIMER || finished?(status)

        storage.transaction do
          # Delete the row the caller read before recording anything. If it is
          # already gone, the rollback removes every effect of this stale fire.
          raise Sequel::Rollback unless storage.remove_timer_by_id(row_id)

          unless finished?(status)
            storage.append_history(
              lock_id: lock_id,
              instance_id: instance_id,
              activity_id: activity_id || timer_id,
              event_type: EventType::TIMER_EXPIRED,
              event_data: { timer_id: timer_id, expired_at: Time.now.utc.iso8601 }
            )
            # Never from terminal: the fenced update refuses it
            storage.update_instance_status(instance_id, Status::RUNNING, lock_id: lock_id)
            fired = true
          end
        end
      end
      @resume_wake_event.signal if fired
      fired
    rescue InstanceTerminatedError
      false # cancelled meanwhile: the cancel removed the timer
    rescue StandardError => e
      log_error("fire_timer(#{instance_id})", e)
      false
    end

    # Idle workflow-resumption wait before jitter: the base interval doubled
    # once per consecutive empty poll, up to the ceiling. With no positive
    # custom ceiling the ceiling is 32 times the base interval, at most 60
    # seconds. A positive custom ceiling lower than the base interval means
    # the base interval.
    def self.resume_backoff(base, ceiling, consecutive_empty)
      # The exponent is capped only to keep a long idle stretch from building
      # a huge Integer.
      exp = [consecutive_empty, 62].min
      backoff = base * (2**exp)
      ceiling_limit = if ceiling.nil? || ceiling <= 0
                        [32 * base, 60].min
                      else
                        [ceiling, base].max
                      end
      backoff.clamp(..ceiling_limit)
    end

    private

    # Generate an epoch-bearing lock-holder identity (worker_id#<random>).
    # A lease lost and re-acquired by the same worker is a different holder;
    # locked_by equality checks then act as fencing tokens.
    def new_lock_identity(worker_id)
      "#{worker_id}##{SecureRandom.hex(8)}"
    end

    # Resume workflows that are in 'running' status but not locked
    def run_workflow_resumption
      consecutive_empty = 0

      while @running
        begin
          if app.stopping?
            # Another worker takes a held instance over at once.
            release_holds(all: true)
            @resume_wake_event.wait(0.1)
            next
          end

          release_holds
          ran_count = 0

          10.times do
            break unless @running

            lock_id = new_lock_identity(worker_id)
            workflows = storage.claim_resumable_workflows(
              worker_id: lock_id, limit: 1, workflow_names: app.registered_workflows.keys
            )
            break if workflows.empty?

            workflows.each do |wf|
              # Shutting down: hand claimed-but-unstarted instances back
              next storage.release_lock(wf[:instance_id], lock_id) unless @running

              # Continue the claim's lock epoch (no second acquisition)
              hold_back(wf[:instance_id]) unless resume_workflow_safe(wf[:instance_id], lock_id: lock_id)
              ran_count += 1
            end
          end

          if ran_count.zero?
            consecutive_empty += 1
            backoff = [calculate_backoff(consecutive_empty), seconds_until_a_hold_ends].min

            # Wait with wake event support (reset backoff on NOTIFY wake)
            consecutive_empty = 0 if @resume_wake_event.wait(backoff)
          else
            consecutive_empty = 0
          end
        rescue StandardError => e
          log_error('workflow_resumption', e)
          interruptible_sleep(5)
        end
      end
    ensure
      release_holds(all: true)
    end

    # An aborted run leaves its instance running and unlocked, so the next
    # claim would run it again at once, and a cause that persists (a failing
    # storage call, say) would rerun it back to back. Lock the instance under
    # a new identity until one poll interval has passed; release_holds then
    # lets it go. Not while stopping: another worker takes it over at once.
    def hold_back(instance_id)
      return if !@running || app.stopping?

      instance = storage.get_instance(instance_id)
      return unless instance && instance[:status] == Status::RUNNING && instance[:locked_by].nil?

      interval = app.workflow_poll_interval
      hold_id = new_lock_identity(worker_id)
      # A short lease: should this process die during the hold, the lock
      # expires soon after the interval, not after a run's whole lease.
      return unless storage.try_acquire_lock(instance_id, hold_id, timeout: (interval + 5).ceil)

      @holds[instance_id] = { lock_id: hold_id, ends_at: monotonic_now + interval }
    rescue StandardError => e
      log_error("hold_back(#{instance_id})", e)
    end

    # Release the holds whose interval has passed, or all of them.
    def release_holds(all: false)
      now = monotonic_now
      @holds.delete_if do |instance_id, hold|
        next false unless all || hold[:ends_at] <= now

        begin
          storage.release_lock(instance_id, hold[:lock_id])
        rescue StandardError => e
          log_error("release_hold(#{instance_id})", e)
        end
        true
      end
    end

    def seconds_until_a_hold_ends
      return Float::INFINITY if @holds.empty?

      [@holds.values.map { |hold| hold[:ends_at] }.min - monotonic_now, 0].max
    end

    def monotonic_now
      Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end

    # Deliver messages to waiting workflows
    def run_message_delivery
      while @running
        begin
          # Find subscriptions with pending messages
          messages_delivered = process_pending_messages

          # Wait with wake event support
          @message_wake_event.wait(app.message_check_interval) if messages_delivered.zero?
        rescue StandardError => e
          log_error('message_delivery', e)
          interruptible_sleep(5)
        end
      end
    end

    # Leader election using system locks
    def run_leader_election
      while @running
        begin
          acquired = storage.try_acquire_system_lock('shikibu_leader', leader_lock_id, timeout: 30)

          if acquired && !@is_leader
            @is_leader = true
            start_leader_tasks
          elsif !acquired && @is_leader
            @is_leader = false
            stop_leader_tasks
          elsif acquired
            # Refresh lock
            storage.refresh_system_lock('shikibu_leader', leader_lock_id, timeout: 30)
          end

          interruptible_sleep(10 + (rand * 3))
        rescue StandardError => e
          log_error('leader_election', e)
          interruptible_sleep(5)
        end
      end
    ensure
      # Hand the lease back on a graceful stop whether or not @is_leader
      # still says this worker leads; the release matches only this worker's
      # own id, so it cannot take another leader's lock away.
      release_leader_lock
    end

    # Release the leader lease, logging rather than raising during shutdown.
    def release_leader_lock
      storage.release_system_lock('shikibu_leader', leader_lock_id)
    rescue StandardError => e
      log_error('leader_lock_release', e)
    end

    def start_leader_tasks
      @leader_tasks << Thread.new { run_timer_check }
      @leader_tasks << Thread.new { run_stale_lock_cleanup }
      @leader_tasks << Thread.new { run_timeout_check }
      @leader_tasks << Thread.new { run_message_cleanup }
      @leader_tasks << Thread.new { run_outbox_relay } if app.outbox_enabled?
    end

    def stop_leader_tasks
      @is_leader = false # Signal threads to stop (they check @running && @is_leader)
      @leader_tasks.each { |t| t.join(2) } # Wait up to 2 seconds for graceful shutdown
      @leader_tasks.clear
    end

    # Check for expired timers (leader only)
    def run_timer_check
      while @running && @is_leader
        begin
          expired = storage.find_expired_timers(limit: 100)

          expired.each do |timer|
            break unless @running

            handle_timer_expired(timer)
          end

          interruptible_sleep(app.timer_check_interval)
        rescue StandardError => e
          log_error('timer_check', e)
          interruptible_sleep(5)
        end
      end
    end

    # Cleanup stale locks and resume workflows (leader only)
    # rubocop:disable Metrics/CyclomaticComplexity, Metrics/PerceivedComplexity
    def run_stale_lock_cleanup
      while @running && @is_leader
        begin
          # Backstop: requeue channel waits stranded by the residual
          # missed-wakeup race (publisher scan ran before the wait
          # registration committed).
          begin
            requeued = storage.requeue_channel_waits_with_pending
            warn "[Shikibu::Worker] Requeued #{requeued} channel wait(s) with pending messages" if requeued.positive?
          rescue StandardError => e
            log_error('requeue_channel_waits', e)
          end

          # Deliver DOWN notifications for terminated actors and free names
          begin
            downs = storage.emit_actor_down_for_terminated
            warn "[Shikibu::Worker] Emitted #{downs} actor DOWN notifications" if downs.positive?
          rescue StandardError => e
            log_error('emit_actor_down', e)
          end

          begin
            expired = storage.delete_expired_capabilities
            warn "[Shikibu::Worker] Deleted #{expired} expired capabilities" if expired.positive?
          rescue StandardError => e
            log_error('delete_expired_capabilities', e)
          end

          # Backstop for linked-child cancellation: a watcher that ended
          # while its child's run held the lock, or whose post-run pass
          # crashed, is found here. At most 100 links per pass.
          begin
            storage.list_linked_targets('', limit: 100).each do |link|
              break unless @running

              app.cancel_linked_target(link[:target_instance_id], retry_locked: false)
            end
          rescue StandardError => e
            log_error('linked_child_cancel', e)
          end

          # Orphan-task reclaim: 'claimed' rows older than the lock lease
          # were abandoned by a crashed claimant — reopen them.
          begin
            reclaimed = storage.reclaim_stale_tasks(max_age_seconds: 300)
            warn "[Shikibu::Worker] Reclaimed #{reclaimed} stale task(s)" if reclaimed.positive?
          rescue StandardError => e
            log_error('reclaim_stale_tasks', e)
          end

          stale = storage.find_stale_locked_workflows(stale_threshold_seconds: 300)

          stale.each do |wf|
            break unless @running

            instance_id = wf[:instance_id]

            # Force release only the stale holder the scan saw; a worker that
            # re-acquired the lease meanwhile keeps it.
            next unless storage.force_release_lock(instance_id, wf[:locked_by])

            # Resume the workflow (like Edda's auto_resume_stale_workflows_periodically)
            resume_workflow_safe(instance_id)
          end

          interruptible_sleep(app.stale_lock_interval)
        rescue StandardError => e
          log_error('stale_lock_cleanup', e)
          interruptible_sleep(10)
        end
      end
    end

    # rubocop:enable Metrics/CyclomaticComplexity, Metrics/PerceivedComplexity

    # Check for timed out subscriptions (leader only)
    def run_timeout_check
      while @running && @is_leader
        begin
          timed_out = storage.find_timed_out_subscriptions(limit: 100)

          timed_out.each do |sub|
            break unless @running

            handle_subscription_timeout(sub)
          end

          interruptible_sleep(app.timer_check_interval)
        rescue StandardError => e
          log_error('timeout_check', e)
          interruptible_sleep(5)
        end
      end
    end

    # Cleanup old channel messages (leader only)
    # Messages older than retention_days are deleted to prevent database growth
    def run_message_cleanup
      retention_days = app.message_retention_days || DEFAULT_MESSAGE_RETENTION_DAYS

      while @running && @is_leader
        begin
          deleted_count = storage.cleanup_old_channel_messages(retention_days: retention_days)

          warn "[Shikibu::Worker] Cleaned up #{deleted_count} old channel messages" if deleted_count.positive?

          interruptible_sleep(MESSAGE_CLEANUP_INTERVAL)
        rescue StandardError => e
          log_error('message_cleanup', e)
          interruptible_sleep(60)
        end
      end
    end

    # Relay outbox events to external message broker (leader only)
    def run_outbox_relay
      relayer = Outbox::Relayer.new(
        storage: storage,
        broker_url: app.broker_url,
        wake_event: @outbox_wake_event,
        poll_interval: app.outbox_poll_interval,
        max_retries: app.outbox_max_retries,
        max_age_hours: app.outbox_max_age_hours
      )

      relayer.start

      # Wait while still leader
      interruptible_sleep(1) while @running && @is_leader

      relayer.stop
    rescue StandardError => e
      log_error('outbox_relay', e)
    end

    # Resume one claimed instance. False when the run aborted (no outcome,
    # the instance stays running) or the resume raised.
    def resume_workflow_safe(instance_id, lock_id: nil)
      !ReplayEngine.run_aborted?(instance_id) { app.resume_workflow(instance_id, lock_id: lock_id) }
    rescue LockNotAcquiredError
      true # Another worker got it, that's fine
    rescue StandardError => e
      log_error("resume_workflow(#{instance_id})", e)
      false
    ensure
      # A claimed lock is normally released by the run itself; release it
      # here if the run never started (e.g. workflow not registered).
      storage.release_lock(instance_id, lock_id) if lock_id
    end

    def handle_timer_expired(timer)
      fire_timer(timer)
    end

    def handle_subscription_timeout(sub)
      instance_id = sub[:instance_id]
      channel = sub[:channel]
      activity_id = sub[:activity_id]

      timed_out = false
      with_instance_lock(instance_id) do |lock_id|
        # Fire only for the wait the scan saw: not satisfied, re-registered
        # or given a new deadline since.
        current = storage.get_subscription(instance_id: instance_id, channel: channel)
        next unless current && current[:activity_id] == activity_id && current[:timeout_at] == sub[:timeout_at]

        waiting = storage.get_instance(instance_id)&.dig(:status) == Status::WAITING_FOR_MESSAGE
        storage.transaction do
          if waiting
            # Record timeout in history
            storage.append_history(
              lock_id: lock_id,
              instance_id: instance_id,
              activity_id: activity_id,
              event_type: EventType::MESSAGE_TIMEOUT,
              event_data: { channel: channel, timed_out_at: Time.now.utc.iso8601 }
            )

            # Update status to running for resumption (never from terminal)
            storage.update_instance_status(instance_id, Status::RUNNING, lock_id: lock_id)
            timed_out = true
          end

          # Clear the wait (fired, or stale when not waiting), on every
          # subscription it is registered on; the subscriptions (and their
          # broadcast cursors) stay
          storage.end_channel_wait(instance_id: instance_id, channel: channel)
        end
      end
      @resume_wake_event.signal if timed_out
    rescue InstanceTerminatedError
      nil # cancelled meanwhile: the cancel cleared the wait
    rescue StandardError => e
      log_error("handle_subscription_timeout(#{instance_id})", e)
    end

    def process_pending_messages
      # Find channels with waiting subscriptions
      waiting = storage.db[:channel_subscriptions]
                       .where { Sequel.~(activity_id: nil) }
                       .select(:channel, :instance_id, :mode, :activity_id, :cursor_message_id)
                       .limit(100)
                       .all

      delivered_count = 0

      waiting.each do |sub|
        break unless @running

        message = storage.get_next_message(
          channel: sub[:channel],
          mode: sub[:mode],
          instance_id: sub[:instance_id],
          cursor_id: sub[:cursor_message_id]
        )

        next unless message

        # Delivery holds the instance lock, fences its writes and consumes
        # the message (cursor advance / competing delete).
        delivered = storage.deliver_channel_message(
          instance_id: sub[:instance_id],
          channel: sub[:channel],
          message_id: message[:message_id],
          worker_id: worker_id
        )
        delivered_count += 1 if delivered
      end

      @resume_wake_event.signal if delivered_count.positive?
      delivered_count
    end

    # Terminal or deleted instance: its timers/waits are orphans
    def finished?(status)
      status.nil? || Status::TERMINAL.include?(status)
    end

    # Run block holding a fresh epoch lock on the instance; returns nil
    # without running it when the instance is locked elsewhere.
    def with_instance_lock(instance_id)
      lock_id = new_lock_identity(worker_id)
      return nil unless storage.try_acquire_lock(instance_id, lock_id)

      begin
        yield lock_id
      ensure
        storage.release_lock(instance_id, lock_id)
      end
    end

    def calculate_backoff(consecutive_empty)
      base = app.workflow_poll_interval
      self.class.resume_backoff(base, app.max_workflow_poll_interval, consecutive_empty) + (rand * 0.3 * base)
    end

    def interruptible_sleep(seconds)
      deadline = Time.now + seconds
      sleep([0.5, deadline - Time.now].min) while @running && Time.now < deadline
    end

    def log_error(context, error)
      warn "[Shikibu::Worker] Error in #{context}: #{error.class}: #{error.message}"
      warn error.backtrace.first(5).join("\n") if error.backtrace
    end
  end
end
