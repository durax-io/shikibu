# frozen_string_literal: true

module Shikibu
  # Point-to-point requests with durable answers (SEMANTICS §3f). The
  # channel names and wire JSON are shared with romancy and edda.
  module Requests
    REQUEST_CHANNEL_PREFIX = 'durax.request.'
    REPLY_CHANNEL_PREFIX = 'durax.reply:'
    MAX_REQUEST_ID_BYTES = 200
    POLL_MIN_SECONDS = 0.05
    POLL_MAX_SECONDS = 0.25

    # A request receive_request returned. The workflow answers it once with
    # respond or reject; the context is held the way Shikibu's other
    # request-like objects hold it.
    class IncomingRequest
      attr_reader :id, :data, :ctx, :reply_channel

      def initialize(ctx:, id:, data:, reply_channel:)
        @ctx = ctx
        @id = id
        @data = data
        @reply_channel = reply_channel
      end

      def respond(value)
        Requests.respond(ctx, reply_channel, id, value)
        nil
      end

      def reject(reason)
        Requests.reject(ctx, reply_channel, id, reason)
        nil
      end
    end

    module_function

    def request_channel(name)
      "#{REQUEST_CHANNEL_PREFIX}#{name}"
    end

    def reply_channel(instance_id, request_id)
      "#{REPLY_CHANNEL_PREFIX}#{instance_id}:#{request_id}"
    end

    # Receive the next request sent to this instance under name. Malformed
    # messages and duplicates are consumed and skipped; invalid typed data
    # is rejected and skipped.
    def receive(ctx, name, timeout: nil, type: nil)
      raise InvalidArgumentError, 'receive_request must be called from workflow code' if ctx.current_activity_id

      channel = request_channel(name)
      ctx.subscribe(channel, mode: :direct)
      loop do
        message = ctx.receive(channel, timeout: timeout, mode: :direct)
        wire = message.data
        unless valid_request_wire?(wire)
          warn "[Shikibu::Requests] Skipping malformed request on #{channel} " \
               "(instance #{ctx.instance_id}, message #{message.id})"
          next
        end

        request_id = wire[:id] || wire['id']
        reply = reply_channel(ctx.instance_id, request_id)
        next unless accept(ctx, reply)

        data = wire.key?(:data) ? wire[:data] : wire['data']
        if type
          begin
            data = TypedPayload.from_h(data, type)
          rescue StandardError => e
            reject(ctx, reply, request_id, "failed to decode request data: #{e.message}")
            next
          end
        end
        return IncomingRequest.new(ctx: ctx, id: request_id, data: data, reply_channel: reply)
      end
    end

    # Publish accepted unless the reply channel already holds any message:
    # the request is then a duplicate and must be skipped.
    def accept(ctx, reply)
      ctx.with_durable_wait_registration do
        ctx.step('shikibu.accept_request') do
          messages = ctx.storage.channel_messages_after(reply, 0)
          if messages.empty?
            publish_reply(ctx, reply, { 'state' => 'accepted' })
            true
          else
            false
          end
        end
      end
    end

    # Publish the done state once. A second answer is invalid_argument.
    def respond(ctx, reply, request_id, value)
      ctx.step('shikibu.respond') do
        raise_already_answered!(ctx, reply, request_id)
        begin
          JSON.generate(value)
        rescue JSON::GeneratorError, TypeError, JSON::NestingError => e
          raise InvalidArgumentError, "failed to serialize response: #{e.message}"
        end
        publish_reply(ctx, reply, { 'state' => 'done', 'data' => value })
        nil
      end
    end

    # Publish the rejected state once. A second answer is invalid_argument.
    def reject(ctx, reply, request_id, reason)
      ctx.step('shikibu.reject') do
        raise_already_answered!(ctx, reply, request_id)
        publish_reply(ctx, reply, { 'state' => 'rejected', 'reason' => reason.to_s })
        nil
      end
    end

    # Caller side: send a request and wait for its durable answer.
    def request(app, instance_id, name, data, request_id: nil, timeout: nil, channel: nil)
      validate_caller_arguments!(instance_id, name, data)
      request_id ||= SecureRandom.uuid
      validate_request_id!(request_id)
      request_chan = channel || request_channel(name)
      reply = reply_channel(instance_id, request_id)

      accepted, final = scan_replies(app.storage.channel_messages_after(reply, 0))
      return decode_final(final, instance_id, name, request_id) if final

      unless accepted
        wire = { 'id' => request_id, 'data' => data }
        app.send_to_workflow(instance_id, request_chan, wire)
      end

      wait_for_answer(app, instance_id, name, request_id, reply, timeout, channel: request_chan)
    end

    def wait_for_answer(app, instance_id, name, request_id, reply, timeout, channel: nil)
      started = Time.now
      poll = POLL_MIN_SECONDS
      loop do
        _accepted, final = scan_replies(app.storage.channel_messages_after(reply, 0))
        return decode_final(final, instance_id, name, request_id) if final

        instance = app.storage.get_instance(instance_id)
        raise WorkflowNotFoundError, instance_id unless instance

        if Status::TERMINAL.include?(instance[:status])
          # The answer and the terminal status are separate commits; read once more.
          _accepted, final = scan_replies(app.storage.channel_messages_after(reply, 0))
          return decode_final(final, instance_id, name, request_id) if final

          raise RequestUnansweredError.new(instance_id, name, request_id, instance[:status])
        end

        if timeout && Time.now - started >= timeout
          raise MessageTimeoutError.new(channel || request_channel(name),
                                        timeout)
        end

        sleep [poll, remaining_timeout(started, timeout)].compact.min
        poll = [poll * 2, POLL_MAX_SECONDS].min
      end
    end

    def remaining_timeout(started, timeout)
      return nil unless timeout

      [timeout - (Time.now - started), 0].max
    end

    # Scan raw channel rows. Binary and unparsable rows are skipped; the
    # first final state wins. Returns [accepted, final].
    def scan_replies(rows)
      accepted = false
      final = nil
      rows.each do |row|
        next if row[:data_type] == DataType::BINARY

        parsed = begin
          JSON.parse(row[:data].to_s)
        rescue JSON::ParserError, TypeError
          nil
        end
        next unless parsed.is_a?(Hash)

        case parsed['state']
        when 'accepted'
          accepted = true
        when 'done', 'rejected'
          final ||= parsed
        end
      end
      [accepted, final]
    end

    def decode_final(final, instance_id, name, request_id)
      case final['state']
      when 'done'
        # Ruby storage APIs expose JSON objects with symbol keys.
        JSON.parse(JSON.generate(final['data']), symbolize_names: true)
      when 'rejected'
        raise RequestRejectedError.new(instance_id, name, request_id, final['reason'].to_s)
      end
    end

    def valid_request_wire?(wire)
      return false unless wire.is_a?(Hash)

      request_id = wire[:id] || wire['id']
      has_data_key = wire.key?(:data) || wire.key?('data')
      request_id.is_a?(String) && !request_id.empty? && has_data_key
    end

    def raise_already_answered!(ctx, reply, request_id)
      _accepted, final = scan_replies(ctx.storage.channel_messages_after(reply, 0))
      return unless final

      raise InvalidArgumentError, "request #{request_id.inspect} is already answered"
    end

    def publish_reply(ctx, reply, payload)
      ctx.storage.publish_message(channel: reply, data: payload, metadata: nil)
    end

    def validate_caller_arguments!(instance_id, name, data)
      raise InvalidArgumentError, 'empty instance ID' unless instance_id.is_a?(String) && !instance_id.empty?
      raise InvalidArgumentError, 'empty request name' unless name.is_a?(String) && !name.empty?

      begin
        JSON.generate(data)
      rescue JSON::GeneratorError, TypeError, JSON::NestingError => e
        raise InvalidArgumentError, "failed to serialize request: #{e.message}"
      end
    end

    def validate_request_id!(request_id)
      valid = request_id.is_a?(String) && request_id.bytesize.between?(1, MAX_REQUEST_ID_BYTES)
      return if valid

      raise InvalidArgumentError, "request ID must be 1 to #{MAX_REQUEST_ID_BYTES} bytes"
    end
  end
end
