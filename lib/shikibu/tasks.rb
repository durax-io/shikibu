# frozen_string_literal: true

module Shikibu
  # Task primitive (Vercel Board-style): durable, claimable units of work
  # posted to a channel. Workers compete for tasks via claim_task — the
  # task row is the source of truth; the posted wake notice is
  # best-effort only.
  #
  # Every call is a deterministic step (SEMANTICS §2): from workflow code
  # its outcome is recorded once and replayed; inside an activity body it
  # runs directly.
  #
  # Typical worker loop (subscribe first, so a task posted after an empty
  # claim still wakes the receive):
  #   notices = Shikibu::Tasks.tasks_channel('tasks:build') # "tasks:build:tasks"
  #   Shikibu::Channels.subscribe(ctx, notices, mode: :broadcast)
  #   loop do
  #     task = Shikibu::Tasks.claim_task(ctx, 'tasks:build')
  #     if task.nil?
  #       ctx.receive(notices) # block for wake notice
  #       next
  #     end
  #     result = do_work(task[:data])
  #     Shikibu::Tasks.complete_task(ctx, task[:id], result)
  #   end
  module Tasks
    module_function

    TERMINAL_STATES = %w[done failed].freeze

    # Task-event stream name: all lifecycle notices (posted/claimed/
    # done/failed) are published on this broadcast channel — workers and
    # waiters subscribe here.
    def tasks_channel(channel)
      "#{channel}:tasks"
    end

    # Create a task on channel and publish a "task_posted" notice on
    # tasks_channel(channel). Returns the task ID.
    def post_task(ctx, channel, data)
      Shikibu.deterministic_step(ctx, "post_task:#{channel}") do
        task_id = "task-#{SecureRandom.uuid}"
        payload = data.is_a?(String) ? data : JSON.generate(data)
        ctx.storage.post_task(task_id: task_id, channel: channel, data: payload)
        task_id
      end
    end

    # Atomically claim the oldest open task on channel for this instance, in
    # (created_at, id) order. Returns the task row (hash), or nil when no open
    # task can be claimed now. On PostgreSQL and MySQL an open task held by a
    # claim still in progress is skipped. From workflow code this is one
    # recorded step: the claim and its history record commit together, and a
    # replay returns the recorded outcome instead of claiming again.
    def claim_task(ctx, channel)
      Shikibu.deterministic_step(ctx, "claim_task:#{channel}") do
        ctx.storage.claim_task(channel, ctx.instance_id)
      end
    end

    # Mark a claimed task done. Only the claimant may complete —
    # raises TaskConflictError otherwise, TaskNotFoundError for an unknown ID.
    def complete_task(ctx, task_id, result = nil)
      payload = result.is_a?(String) || result.nil? ? result : JSON.generate(result)
      Shikibu.deterministic_step(ctx, 'complete_task') do
        ctx.storage.complete_task(task_id: task_id, claimant: ctx.instance_id,
                                  result: payload, failed: false)
      end
    end

    # Mark a claimed task failed. Only the claimant may fail it
    # (TaskConflictError); TaskNotFoundError for an unknown ID.
    def fail_task(ctx, task_id, result = nil)
      payload = result.is_a?(String) || result.nil? ? result : JSON.generate(result)
      Shikibu.deterministic_step(ctx, 'fail_task') do
        ctx.storage.complete_task(task_id: task_id, claimant: ctx.instance_id,
                                  result: payload, failed: true)
      end
    end

    # Return tasks on channel filtered by state (nil = all).
    def list_tasks(ctx, channel, state = nil)
      Shikibu.deterministic_step(ctx, "list_tasks:#{channel}") do
        ctx.storage.list_tasks(channel, state)
      end
    end

    # Return messages on channel published after the message_id cursor
    # (nil or "" reads all, oldest first). Use the last message's :message_id
    # as the next cursor for incremental polling; a cursor message that is
    # gone (consumed, cleaned up, other channel) raises CursorNotFoundError
    # — use read_channel_after then. A sealed channel requires a channel_sub
    # capability token, as receive does; another instance's direct channel
    # is refused whatever the seal.
    def read_channel_since(ctx, channel, message_id = nil, capability_token: nil)
      rows = Shikibu.deterministic_step(ctx, "read_channel_since:#{channel}") do
        Channels.enforce_direct_privacy(ctx, channel)
        Channels.enforce_channel_capability(ctx, 'channel_sub', channel, capability_token)
        MessageData.encode_rows(ctx.storage.channel_messages_since(channel, message_id))
      end
      MessageData.decode_rows(rows)
    end

    # Return messages on channel whose numeric :id is above after_id (0 reads
    # all, oldest first). Use the last message's :id as the next cursor: it
    # keeps working after that message is deleted. Sealing and recording as
    # read_channel_since.
    def read_channel_after(ctx, channel, after_id, capability_token: nil)
      rows = Shikibu.deterministic_step(ctx, "read_channel_after:#{channel}") do
        unless after_id.is_a?(Integer)
          raise InvalidArgumentError, "after_id must be an Integer, got #{after_id.inspect}"
        end

        Channels.enforce_direct_privacy(ctx, channel)
        Channels.enforce_channel_capability(ctx, 'channel_sub', channel, capability_token)
        MessageData.encode_rows(ctx.storage.channel_messages_after(channel, after_id))
      end
      MessageData.decode_rows(rows)
    end

    # Block until the task reaches a terminal state (done or failed).
    # Subscribes broadcast to the channel's task-event stream and
    # re-checks the task row on every wake — the workflow durably
    # suspends between notices. The deadline is computed once and
    # recorded; a recorded receive timeout ends the wait.
    # Raises TaskNotFoundError for unknown IDs, MessageTimeoutError on
    # timeout.
    def wait_task(ctx, task_id, timeout: nil)
      durable_wait_registration(ctx) do
        task = poll_task(ctx, task_id)
        raise TaskNotFoundError, task_id if task.nil?
        return task if TERMINAL_STATES.include?(task[:state])

        notify_ch = tasks_channel(task[:channel])
        deadline = wait_deadline(ctx, timeout)
        # Subscribe before polling: a later state change then wakes the receive
        Channels.subscribe(ctx, notify_ch, mode: :broadcast)
        loop do
          task = poll_task(ctx, task_id)
          raise TaskNotFoundError, task_id if task.nil?
          return task if TERMINAL_STATES.include?(task[:state])

          begin
            Channels.receive(ctx, notify_ch, timeout: remaining_seconds(deadline))
          rescue MessageTimeoutError
            task = poll_task(ctx, task_id)
            return task if task && TERMINAL_STATES.include?(task[:state])

            raise MessageTimeoutError.new(notify_ch, timeout)
          end
        end
      end
    end

    # Block until any task on channel reaches a terminal state (earliest
    # done, else earliest failed). MessageTimeoutError on timeout.
    def wait_any_task(ctx, channel, timeout: nil)
      durable_wait_registration(ctx) do
        notify_ch = tasks_channel(channel)
        deadline = wait_deadline(ctx, timeout)
        Channels.subscribe(ctx, notify_ch, mode: :broadcast)
        loop do
          task = poll_terminal_task(ctx, channel)
          return task unless task.nil?

          begin
            Channels.receive(ctx, notify_ch, timeout: remaining_seconds(deadline))
          rescue MessageTimeoutError
            task = poll_terminal_task(ctx, channel)
            return task unless task.nil?

            raise MessageTimeoutError.new(notify_ch, timeout)
          end
        end
      end
    end

    # The polls, deadline and subscription of a durable task wait are part
    # of registering that wait. They still run when shutdown begins, so the
    # run can suspend instead of aborting at its first uncached poll.
    def durable_wait_registration(ctx, &)
      return yield unless ctx.is_a?(WorkflowContext)

      ctx.with_durable_wait_registration(&)
    end

    # Recorded status poll of one task (nil if unknown)
    def poll_task(ctx, task_id)
      Shikibu.deterministic_step(ctx, 'get_task') { ctx.storage.get_task(task_id) }
    end

    # Recorded poll: earliest done task on channel, else earliest failed
    def poll_terminal_task(ctx, channel)
      Shikibu.deterministic_step(ctx, "poll_tasks:#{channel}") do
        ctx.storage.list_tasks(channel, 'done').first || ctx.storage.list_tasks(channel, 'failed').first
      end
    end

    # Absolute wait deadline, computed once and recorded (nil = no timeout)
    def wait_deadline(ctx, timeout)
      return nil unless timeout

      Time.iso8601(Shikibu.deterministic_step(ctx, 'wait_deadline') { (Time.now.utc + timeout).iso8601(6) })
    end

    # Receive timeout: the time left until the recorded deadline. Only a
    # fresh receive uses it; a replayed receive returns its recording.
    def remaining_seconds(deadline)
      deadline && [deadline - Time.now, 0].max
    end
  end
end
