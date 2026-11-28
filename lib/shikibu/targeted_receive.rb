# frozen_string_literal: true

module Shikibu
  # The channels the receive of wait_event reads (SEMANTICS §3c): the event
  # type's channel and the instance's own direct channel
  # "{type}:{instance_id}", where the events targeted at the instance are
  # stored. A direct channel is a mailbox, so a targeted event that arrived
  # before the wait is waiting there.
  module TargetedReceive
    module_function

    # The [channel, mode] pairs to take a message from: for wait_event
    # (targeted_events) also the direct channel, the one with the oldest
    # pending message first (one with none goes last)
    def sources(ctx, channel, actual_channel, mode, targeted_events)
      sources = [[actual_channel, mode]]
      return sources if !targeted_events || mode == ChannelMode::DIRECT

      sources << ["#{channel}:#{ctx.instance_id}", ChannelMode::DIRECT]
      sources.each_with_index.sort_by do |(source_channel, source_mode), index|
        [next_pending_id(ctx, source_channel, source_mode) || Float::INFINITY, index]
      end.map(&:first)
    end

    # The further channels the wait is registered on, as [channel, mode]
    def also_channels(sources, actual_channel)
      sources.reject { |source_channel, _| source_channel == actual_channel }
             .map { |source_channel, _| [source_channel, ChannelMode::COMPETING] }
    end

    # The row id of the next message a receive would take from channel, or nil
    def next_pending_id(ctx, channel, mode)
      sub = ctx.storage.get_subscription(instance_id: ctx.instance_id, channel: channel)
      return nil if sub.nil? && mode == ChannelMode::BROADCAST

      cursor_id = ctx.storage.broadcast_delivery_cursor(instance_id: ctx.instance_id, channel: channel) ||
                  sub&.dig(:cursor_message_id)
      ctx.storage.get_next_message(
        channel: channel,
        mode: mode == ChannelMode::DIRECT ? ChannelMode::COMPETING : mode,
        instance_id: ctx.instance_id,
        cursor_id: cursor_id
      )&.dig(:id)
    end
  end
end
