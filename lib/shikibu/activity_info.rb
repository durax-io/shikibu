# frozen_string_literal: true

require 'digest'
require 'json'

module Shikibu
  # Immutable information about the activity call or compensation whose body
  # is currently executing.
  ActivityInfo = Data.define(
    :instance_id,
    :workflow_name,
    :activity_id,
    :attempt,
    :compensation,
    :idempotency_key
  ) do
    # Build the info of an activity call. iteration identifies the recur
    # iteration and is part of the key, so the same activity id in two
    # iterations is a different call for an external system.
    def self.for_activity(instance_id:, workflow_name:, activity_id:, attempt:, iteration:)
      key = digest(['shikibu.activity.v1', instance_id, iteration, activity_id])
      new(
        instance_id: instance_id,
        workflow_name: workflow_name,
        activity_id: activity_id,
        attempt: attempt,
        compensation: false,
        idempotency_key: key
      )
    end

    # Build the info of a compensation entry. Its key is tied to the entry's
    # workflow_compensations row id, not to the activity it compensates.
    def self.for_compensation(instance_id:, workflow_name:, activity_id:, compensation_id:)
      key = digest(['shikibu.compensation.v1', instance_id, compensation_id])
      new(
        instance_id: instance_id,
        workflow_name: workflow_name,
        activity_id: activity_id,
        attempt: 1,
        compensation: true,
        idempotency_key: key
      )
    end

    def self.digest(parts)
      Digest::SHA256.hexdigest(JSON.generate(parts))
    end
  end
end
