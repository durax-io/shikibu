# frozen_string_literal: true

module Shikibu
  module Cron
    # The offset facts needed to resolve wall-clock minutes in one IANA zone.
    # A repeated minute resolves to its first occurrence; a skipped minute
    # resolves to the first instant after the gap.
    class ZoneTable
      Transition = Struct.new(:at, :before, :after, keyword_init: true)

      attr_reader :timezone, :offsets, :transitions

      def initialize(timezone, start_time, end_time)
        @timezone = timezone
        @offsets = []
        @transitions = []
        add_offset(timezone.period_for_utc(start_time).utc_total_offset)
        timezone.transitions_up_to(end_time, start_time).each do |transition|
          before = transition.previous_offset.utc_total_offset
          after = transition.offset.utc_total_offset
          add_offset(before)
          add_offset(after)
          next if before == after

          at = Time.at(transition.at.to_i).utc
          @transitions << Transition.new(at: at, before: before, after: after)
        end
        @offsets = @offsets.uniq.sort
      end

      # wall is a civil minute encoded as a UTC Time. Returns a UTC Time or
      # nil when the zone data cannot account for it.
      def resolve(wall)
        earliest = nil
        offsets.each do |offset|
          candidate = wall - offset
          next unless same_wall_minute?(timezone.utc_to_local(candidate), wall)

          earliest = candidate if earliest.nil? || candidate < earliest
        end
        return earliest if earliest

        transitions.each do |transition|
          next unless transition.after > transition.before

          gap_start = transition.at + transition.before
          gap_end = transition.at + transition.after
          return transition.at if wall >= gap_start && wall < gap_end
        end
        nil
      end

      private

      def add_offset(offset)
        @offsets << offset unless @offsets.include?(offset)
      end

      def same_wall_minute?(got, wall)
        got.year == wall.year && got.month == wall.month && got.day == wall.day &&
          got.hour == wall.hour && got.min == wall.min && got.sec.zero? && got.subsec.zero?
      end
    end
  end
end
