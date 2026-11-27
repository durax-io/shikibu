# frozen_string_literal: true

module Shikibu
  module Storage
    # Durable broadcast cursors. Unlike subscription rows, these survive
    # recur iteration cleanup and carry delivery progress into the next iteration.
    module BroadcastCursorOps
      # Durable broadcast cursor (nil when the instance never subscribed).
      # Unlike the subscription row, this cursor survives recur iteration cleanup.
      def broadcast_delivery_cursor(instance_id:, channel:)
        row = @db[:channel_delivery_cursors]
              .where(instance_id: instance_id, channel: channel)
              .first
        row && row[:last_delivered_id]
      end

      # Upsert the durable broadcast cursor. Consumption advances it in the
      # same transaction as the message consumption/history record.
      def record_broadcast_delivery_cursor(instance_id:, channel:, cursor_id:)
        now = current_timestamp
        values = {
          channel: channel, instance_id: instance_id, last_delivered_id: cursor_id, updated_at: now
        }
        if mysql?
          @db[:channel_delivery_cursors].on_duplicate_key_update(
            last_delivered_id: cursor_id, updated_at: now
          ).insert(values)
        else
          @db[:channel_delivery_cursors].insert_conflict(
            target: %i[channel instance_id],
            update: { last_delivered_id: cursor_id, updated_at: now }
          ).insert(values)
        end
      end
    end
  end
end
