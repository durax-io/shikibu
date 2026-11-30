# frozen_string_literal: true

module Shikibu
  # Application-level channel sends (SEMANTICS §3e). Unlike workflow-code
  # publish/send_to these are not recorded steps: the caller is outside a
  # workflow, so storing the message is the operation.
  module ExternalMessages
    module_function

    # Send data to instance_id's direct channel "{channel}:{instance_id}".
    # @return [String] Message ID
    def send_to_workflow(app, instance_id, channel, data, metadata: nil, capability_token: nil)
      validate_channel!(channel)
      validate_instance_id!(instance_id)
      validate_payload!(data, metadata)

      instance = app.storage.get_instance(instance_id)
      raise WorkflowNotFoundError, instance_id unless instance

      case instance[:status]
      when Status::COMPLETED then raise WorkflowAlreadyCompletedError, instance_id
      when Status::FAILED then raise WorkflowAlreadyFailedError, instance_id
      when Status::CANCELLED then raise WorkflowAlreadyCancelledError, instance_id
      end

      physical_channel = "#{channel}:#{instance_id}"
      message_id = store_message(app, physical_channel, data, metadata, capability_token)
      wake_after_commit(app, physical_channel, message_id,
                        target_instance_id: instance_id, logical_channel: channel)
      message_id
    end

    # Publish data on channel for its subscribers.
    # @return [String] Message ID
    def publish_to_channel(app, channel, data, metadata: nil, capability_token: nil)
      validate_channel!(channel)
      validate_payload!(data, metadata)

      message_id = store_message(app, channel, data, metadata, capability_token)
      wake_after_commit(app, channel, message_id)
      message_id
    end

    def store_message(app, channel, data, metadata, capability_token)
      Channels.enforce_capability(app.storage, 'channel_pub', channel, capability_token)
      full_metadata = (metadata || {}).merge(
        source_service: app.service_name,
        published_at: Time.now.iso8601
      )
      app.storage.publish_message(channel: channel, data: data, metadata: full_metadata)
    end
    private_class_method :store_message

    # Wake after the caller's transaction commits when it has one, as the
    # ingress does. Without a transaction after_commit runs immediately.
    def wake_after_commit(app, channel, message_id, target_instance_id: nil, logical_channel: nil)
      app.storage.after_commit do
        if target_instance_id
          app.send(:deliver_to_instance, target_instance_id, logical_channel, channel, message_id)
        else
          app.send(:wake_waiting_subscribers, channel, message_id)
        end
      end
    end
    private_class_method :wake_after_commit

    def validate_channel!(channel)
      return if channel.is_a?(String) && !channel.empty?

      raise InvalidArgumentError, 'empty channel'
    end

    def validate_instance_id!(instance_id)
      return if instance_id.is_a?(String) && !instance_id.empty?

      raise InvalidArgumentError, 'empty instance ID'
    end

    def validate_payload!(data, metadata)
      validate_json!(data, 'data') unless MessageData.bytes?(data)
      return if metadata.nil?
      raise InvalidArgumentError, 'metadata must be a JSON object' unless metadata.is_a?(Hash)

      validate_json!(metadata, 'metadata')
    end
    private_class_method :validate_payload!

    def validate_json!(value, name)
      JSON.generate(value)
    rescue JSON::GeneratorError, TypeError, JSON::NestingError => e
      raise InvalidArgumentError, "#{name} is not JSON-serializable: #{e.message}"
    end
  end
end
