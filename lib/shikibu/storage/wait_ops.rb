# frozen_string_literal: true

module Shikibu
  module Storage
    # The end of a channel wait. A wait can be registered on several
    # subscriptions of an instance (wait_event waits on the event type and
    # the instance's own direct channel), and it ends on all of them.
    module ChannelWaitOps
      # End the wait registered on instance_id's subscription to channel, on
      # every subscription of the instance that carries the same wait
      # (wait_event waits on the event type and the instance's direct channel).
      def end_channel_wait(instance_id:, channel:)
        activity_id = @db[:channel_subscriptions].where(instance_id: instance_id, channel: channel).get(:activity_id)
        waits = @db[:channel_subscriptions].where(instance_id: instance_id)
        waits = if activity_id
                  waits.where(Sequel.|({ channel: channel }, { activity_id: activity_id }))
                else
                  waits.where(channel: channel)
                end
        waits.update(activity_id: nil, timeout_at: nil)
      end

      # Return instance_id to running when it waits on channel alone, after a
      # message for it was stored on its direct channel "{channel}:{instance_id}":
      # a wait_event that began before targeted events were stored there,
      # whose wait does not cover that channel. Its next wait_event reads the
      # message there; a wait_event that waits on both got it from the delivery.
      # @return [Boolean] whether the instance was resumed
      def resume_wait_on_channel_alone(instance_id:, channel:, worker_id:)
        mailbox = "#{channel}:#{instance_id}"
        waiting = lambda do
          sub = get_subscription(instance_id: instance_id, channel: channel)
          box = get_subscription(instance_id: instance_id, channel: mailbox)
          sub&.dig(:activity_id) && !box&.dig(:activity_id) ? sub[:activity_id] : nil
        end
        activity_id = waiting.call
        return false unless activity_id

        lock_id = "#{worker_id}##{SecureRandom.hex(8)}"
        return false unless try_acquire_lock(instance_id, lock_id)

        begin
          resumed = immediate_transaction do
            next false unless waiting.call == activity_id

            changed = @db[:workflow_instances]
                      .where(instance_id: instance_id, locked_by: lock_id, status: Status::WAITING_FOR_MESSAGE)
                      .update(status: Status::RUNNING, updated_at: current_timestamp)
            next false if changed.zero?

            end_channel_wait(instance_id: instance_id, channel: channel)
            true
          end
          send_notify(Notify::Channel::WORKFLOW_RESUMABLE, { wf_id: instance_id }) if resumed
          resumed
        ensure
          release_lock(instance_id, lock_id)
        end
      end
    end
  end
end
