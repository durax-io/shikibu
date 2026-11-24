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

    # Create a task on channel and publish a wake notice. Returns task ID.
    def post_task(ctx, channel, data)
      task_id = "task-#{SecureRandom.uuid}"
      payload = data.is_a?(String) ? data : JSON.generate(data)
      ctx.storage.post_task(task_id: task_id, channel: channel, data: payload)
      begin
        ctx.storage.publish_message(channel: channel,
                                    data: { type: 'task_posted', task_id: task_id })
      rescue StandardError
        nil # wake notice is best-effort
      end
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
  end
end
