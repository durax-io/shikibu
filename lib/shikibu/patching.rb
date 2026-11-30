# frozen_string_literal: true

module Shikibu
  # Patching lets running workflow instances adopt new code only when they
  # have not already gone past the patched call (SEMANTICS §2b).
  module Patching
    MARKER_ACTIVITY_PREFIX = 'shikibu.patch:'
    MAX_PATCH_ID_BYTES = 200

    # The part of a run's initial history that patch decisions use: the row
    # IDs of entries replay can hand back, their maximum, and the markers.
    class PatchHistory
      attr_reader :max_recorded_row_id

      def initialize
        @recorded_row_ids = {}
        @markers = Set.new
        @max_recorded_row_id = 0
      end

      # Events are read in row order, so a repeated activity ID keeps the row
      # of the entry the cache keeps: the last one.
      def note_recorded(activity_id, row_id)
        return unless row_id

        row_id = row_id.to_i
        @recorded_row_ids[activity_id] = row_id
        @max_recorded_row_id = row_id if row_id > @max_recorded_row_id
      end

      # A malformed marker cannot answer for any patch id.
      def note_marker(event)
        data = event[:data]
        return unless data.is_a?(Hash)

        patch_id = data[:patch_id] || data['patch_id']
        @markers << patch_id if patch_id.is_a?(String) && !patch_id.empty?
      end

      def recorded_row_id(activity_id)
        @recorded_row_ids[activity_id]
      end

      def marker?(patch_id)
        @markers.include?(patch_id)
      end
    end

    # One run's patch decision state: immutable initial history, how far
    # replay has read through it, and the answers already given.
    class PatchDecider
      NO_MEMOIZED_ANSWER = Object.new.freeze

      def initialize(history = nil)
        @history = history || PatchHistory.new
        @replayed_row_id = 0
        @memo = {}
        @mutex = Mutex.new
      end

      # Entries recorded during this run are not in the initial history, so
      # reading them back does not count as replay.
      def note_cache_hit(activity_id)
        row_id = @history.recorded_row_id(activity_id)
        return unless row_id

        @mutex.synchronize do
          @replayed_row_id = row_id if row_id > @replayed_row_id
        end
      end

      def memoized_answer(patch_id)
        @mutex.synchronize do
          @memo.key?(patch_id) ? @memo[patch_id] : NO_MEMOIZED_ANSWER
        end
      end

      # The memo is written before the marker append, so this run's answer
      # cannot change whether or not the append succeeds.
      def decide(patch_id)
        @mutex.synchronize do
          return [@memo[patch_id], false] if @memo.key?(patch_id)

          answer, write_marker = self.class.decide_patch_answer(
            @history.marker?(patch_id), @history.max_recorded_row_id, @replayed_row_id
          )
          @memo[patch_id] = answer
          [answer, write_marker]
        end
      end

      # The pure decision table: marker first; then unreplayed recorded
      # history beyond replay's position means old code went past the call.
      def self.decide_patch_answer(has_marker, max_recorded_row_id, replayed_row_id)
        return [true, false] if has_marker
        return [false, false] if max_recorded_row_id > replayed_row_id

        [true, true]
      end
    end
  end
end
