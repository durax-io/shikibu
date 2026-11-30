# frozen_string_literal: true

module Shikibu
  # The size of the instance's current iteration history. From workflow
  # code the answer is a recorded read step; inside an activity it is live.
  HistoryStats = Struct.new(:events, :bytes)
end
