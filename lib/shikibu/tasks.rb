# frozen_string_literal: true

module Shikibu
  # Task primitive (Vercel Board-style): durable, claimable units of work
  # posted to a channel. Workers compete for tasks via claim_task — the
  # task row is the source of truth; the posted wake notice is
  # best-effort only.
  #
  # Typical worker loop:
  #   loop do
  #     task = Shikibu::Tasks.claim_task(ctx, 'tasks:build')
  #     if task.nil?
  #       ctx.receive('tasks:build') # block for wake notice
  #       next
  #     end
  #     result = do_work(task[:data])
  #     Shikibu::Tasks.complete_task(ctx, task[:id], result)
  #   end
  module Tasks
    module_function

    # Task-event stream name: all lifecycle notices (posted/claimed/
    # done/failed) are published on this broadcast channel — workers and
    # waiters subscribe here.
    def tasks_channel(channel)
      "#{channel}:tasks"
    end

    # Create a task on channel and publish a "task_posted" notice on
    # tasks_channel(channel). Returns the task ID.
    def post_task(ctx, channel, data)
      task_id = "task-#{SecureRandom.uuid}"
      payload = data.is_a?(String) ? data : JSON.generate(data)
      ctx.storage.post_task(task_id: task_id, channel: channel, data: payload)
      task_id
    end

    # Atomically claim the oldest open task on channel for this instance.
    # Returns the task row (hash) or nil.
    def claim_task(ctx, channel)
      ctx.storage.claim_task(channel, ctx.instance_id)
    end

    # Mark a claimed task done. Only the claimant may complete —
    # raises TaskConflictError otherwise.
    def complete_task(ctx, task_id, result = nil)
      payload = result.is_a?(String) || result.nil? ? result : JSON.generate(result)
      ctx.storage.complete_task(task_id: task_id, claimant: ctx.instance_id,
                                result: payload, failed: false)
    end

    # Mark a claimed task failed. Only the claimant may fail it.
    def fail_task(ctx, task_id, result = nil)
      payload = result.is_a?(String) || result.nil? ? result : JSON.generate(result)
      ctx.storage.complete_task(task_id: task_id, claimant: ctx.instance_id,
                                result: payload, failed: true)
    end

    # Return tasks on channel filtered by state (nil = all).
    def list_tasks(ctx, channel, state = nil)
      ctx.storage.list_tasks(channel, state)
    end

    # Return messages on channel published after the message_id cursor
    # (nil reads all, oldest first). Use the last message's :message_id
    # as the next cursor for incremental polling.
    def read_channel_since(ctx, channel, message_id = nil)
      ctx.storage.channel_messages_since(channel, message_id)
    end

    # Block until the task reaches a terminal state (done or failed).
    # Subscribes broadcast to the channel's task-event stream and
    # re-checks the task row on every wake — the workflow durably
    # suspends between notices.
    # Raises TaskNotFoundError for unknown IDs, MessageTimeoutError on
    # timeout.
    def wait_task(ctx, task_id, timeout: nil)
      task = ctx.storage.get_task(task_id)
      raise TaskNotFoundError, task_id if task.nil?

      notify_ch = tasks_channel(task[:channel])
      deadline = timeout ? Time.now + timeout : nil
      until %w[done failed].include?(task[:state])
        Channels.subscribe(ctx, notify_ch, mode: :broadcast)
        remaining = deadline ? deadline - Time.now : nil
        raise MessageTimeoutError.new(notify_ch, timeout) if remaining && remaining <= 0

        begin
          Channels.receive(ctx, notify_ch, timeout: remaining)
        rescue MessageTimeoutError
          next if deadline.nil? || Time.now < deadline

          task = ctx.storage.get_task(task_id)
          return task if task && %w[done failed].include?(task[:state])

          raise
        end
        task = ctx.storage.get_task(task_id)
        raise TaskNotFoundError, task_id if task.nil?
      end
      task
    end

    # Block until any task on channel reaches a terminal state (earliest
    # done, else earliest failed). MessageTimeoutError on timeout.
    def wait_any_task(ctx, channel, timeout: nil)
      notify_ch = tasks_channel(channel)
      deadline = timeout ? Time.now + timeout : nil
      terminal = lambda do
        %w[done failed].each do |state|
          tasks = ctx.storage.list_tasks(channel, state)
          return tasks.first unless tasks.empty?
        end
        nil
      end
      loop do
        task = terminal.call
        return task unless task.nil?

        Channels.subscribe(ctx, notify_ch, mode: :broadcast)
        remaining = deadline ? deadline - Time.now : nil
        raise MessageTimeoutError.new(notify_ch, timeout) if remaining && remaining <= 0

        begin
          Channels.receive(ctx, notify_ch, timeout: remaining)
        rescue MessageTimeoutError
          next if deadline.nil? || Time.now < deadline

          task = terminal.call
          return task unless task.nil?

          raise
        end
      end
    end
  end
end
