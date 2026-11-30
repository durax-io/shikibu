# frozen_string_literal: true

module Shikibu
  # Small JSON values a workflow publishes for code outside it. They live
  # in the actor filesystem, so they survive recur and instance completion.
  module Values
    MAX_KEY_BYTES = 200

    module_function

    def validate_key!(key)
      return if key.is_a?(String) && key.bytesize.between?(1, MAX_KEY_BYTES) && !key.include?('/')

      raise InvalidArgumentError, "value key must be 1 to #{MAX_KEY_BYTES} bytes and contain no '/'"
    end

    def path(instance_id, key)
      "/actor/#{instance_id}/.durax/values/#{key}"
    end

    # Set value under key. From workflow code this is the recorded effect
    # step shikibu.set_value; inside an activity body it runs directly in
    # the activity's transaction.
    def set(ctx, key, value)
      ctx.step('shikibu.set_value') do
        validate_key!(key)
        json = serialize_value!(key, value)
        value_path = path(ctx.instance_id, key)
        object = ctx.storage.fs_get(value_path)
        version = object ? object[:version] : 0
        ctx.storage.fs_put(value_path, json, ctx.instance_id, version)
        nil
      end
    end

    # Read the latest value for an instance from outside workflow code.
    def get(app, instance_id, key, default = nil)
      validate_key!(key)
      raise InvalidArgumentError, 'empty instance ID' if instance_id.nil? || instance_id.empty?

      instance = app.storage.get_instance(instance_id)
      raise WorkflowNotFoundError, instance_id unless instance

      object = app.storage.fs_get(path(instance_id, key))
      return default unless object

      JSON.parse(object[:data].to_s, symbolize_names: true)
    end

    def serialize_value!(key, value)
      JSON.generate(value)
    rescue JSON::GeneratorError, TypeError, JSON::NestingError => e
      raise InvalidArgumentError, "failed to serialize value for key #{key.inspect}: #{e.message}"
    end
  end
end
