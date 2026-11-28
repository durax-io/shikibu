# frozen_string_literal: true

require 'rack'
require 'json'

module Shikibu
  module Middleware
    # Rack application for handling CloudEvents
    #
    # @example config.ru
    #   require 'shikibu'
    #
    #   Shikibu.configure do |config|
    #     config.database_url = ENV['DATABASE_URL']
    #     config.auto_migrate = true
    #   end
    #
    #   Shikibu.app.register OrderSaga
    #   Shikibu.app.start
    #
    #   run Shikibu::Middleware::RackApp.new
    #
    # @example Rails middleware
    #   # config/application.rb
    #   config.middleware.use Shikibu::Middleware::RackApp
    #
    class RackApp
      CONTENT_TYPE_JSON = 'application/json'
      CONTENT_TYPE_CLOUDEVENTS = 'application/cloudevents+json'
      CONTENT_TYPE_CLOUDEVENTS_BATCH = 'application/cloudevents-batch+json'
      # The attributes that every CloudEvent has (SEMANTICS §3c).
      REQUIRED_ATTRIBUTES = %i[specversion id source type].freeze
      # The context attributes that the CloudEvents spec defines, which a
      # stored event keeps under ce_{name} (SEMANTICS §3c); the others are its
      # extensions.
      CONTEXT_ATTRIBUTES = (REQUIRED_ATTRIBUTES + %i[time datacontenttype dataschema subject]).freeze

      # A request that holds no CloudEvent the endpoint can read.
      class UnreadableEvent < StandardError; end

      def initialize(app = nil)
        @app = app
      end

      def call(env)
        request = Rack::Request.new(env)
        path = request.path_info

        case path
        when '/shikibu/events', '/events'
          handle_event(request)
        when '/shikibu/health', '/health'
          health_check
        when '/shikibu/health/live', '/health/live'
          liveness_check
        when '/shikibu/health/ready', '/health/ready'
          readiness_check
        when %r{^/shikibu/workflows/([^/]+)/status$}
          handle_status(::Regexp.last_match(1))
        when %r{^/shikibu/workflows/([^/]+)/result$}
          handle_result(::Regexp.last_match(1))
        when %r{^/shikibu/workflows/([^/]+)/cancel$}
          handle_cancel(request, ::Regexp.last_match(1))
        else
          # Pass to next middleware if available
          @app ? @app.call(env) : not_found
        end
      end

      private

      def handle_event(request)
        return method_not_allowed unless request.post?

        body = request.body.read
        event = parse_cloudevent(request, body)
        missing = missing_attributes(event)
        return bad_request("Invalid CloudEvent: missing #{missing.join(', ')}") unless missing.empty?

        # Route event to workflow
        event_type = event[:type]
        target_instance_id = event[:shikibuinstanceid]
        token = event[:capabilitytoken]
        authorize_publish(event_type, target_instance_id, token)

        # Send event to waiting workflows (Point-to-Point or Broadcast). The
        # answer is 202 once the event is stored (SEMANTICS §3c): its channel
        # message, and an instance of the workflow that handles its type. An
        # error before that is a retryable 500.
        Shikibu.app.send_event(
          event_type,
          event[:data],
          metadata: cloudevent_metadata(event),
          target_instance_id: target_instance_id
        )

        # Check if there's a workflow registered for this event type (only for broadcast)
        unless target_instance_id
          workflow_class = find_event_handler(event_type)
          start_event_workflow(workflow_class, event[:data]) if workflow_class
        end

        accepted
      rescue ChannelPermissionError => e
        forbidden(e.message)
      rescue JSON::ParserError
        bad_request('Invalid JSON')
      rescue UnreadableEvent => e
        bad_request(e.message)
      rescue StandardError => e
        internal_error(e)
      end

      # Store an instance of the workflow that handles an event, then run its
      # first run. The event's data gives the input (none unless it is an
      # object). Once the instance is stored the event is accepted, so an
      # error in the first run is logged, not answered: the workflow failed,
      # or the instance stays running and a worker resumes it.
      def start_event_workflow(workflow_class, data)
        _instance_id, first_run = Shikibu.app.create_workflow(workflow_class, **(data.is_a?(Hash) ? data : {}))
        begin
          first_run.call
        rescue LockNotAcquiredError
          nil # a worker claimed the new instance first and runs it
        rescue StandardError => e
          warn "[Shikibu::RackApp] Error in the first run of #{workflow_class.workflow_name}: " \
               "#{e.class}: #{e.message}"
        end
      end

      # A sealed channel takes events only with a valid channel_pub token
      # (the CloudEvents attribute capabilitytoken), like a publish.
      def authorize_publish(event_type, target_instance_id, token)
        channel = target_instance_id ? "#{event_type}:#{target_instance_id}" : event_type.to_s
        Channels.enforce_capability(Shikibu.app.storage, 'channel_pub', channel, token)
      end

      def handle_status(instance_id)
        status = Shikibu.status(instance_id)
        json_response(200, { instance_id: instance_id, status: status })
      rescue WorkflowNotFoundError
        not_found
      end

      def handle_result(instance_id)
        result = Shikibu.result(instance_id)
        json_response(200, { instance_id: instance_id, **result })
      rescue WorkflowNotFoundError
        not_found
      end

      def handle_cancel(request, instance_id)
        return method_not_allowed unless request.post?

        body = request.body.read
        data = body.empty? ? {} : JSON.parse(body, symbolize_names: true)
        reason = data[:reason]

        success = Shikibu.app.cancel_workflow(instance_id, reason: reason)

        if success
          json_response(200, { instance_id: instance_id, status: 'cancelled' })
        else
          json_response(409, { error: 'Cannot cancel workflow in terminal state' })
        end
      rescue WorkflowNotFoundError
        not_found
      end

      # Reads the event of a request in either content mode of the CloudEvents
      # HTTP binding (SEMANTICS §3c): structured when its Content-Type is
      # application/cloudevents+json, binary when it has a ce-specversion
      # header. The body of any other request is read as a structured event.
      def parse_cloudevent(request, body)
        content_type = request.content_type.to_s
        if content_type.include?(CONTENT_TYPE_CLOUDEVENTS_BATCH)
          raise UnreadableEvent, 'The batched content mode is not supported: send one event per request'
        end

        if content_type.include?(CONTENT_TYPE_CLOUDEVENTS) || !request.get_header('HTTP_CE_SPECVERSION')
          structured_event(body)
        else
          binary_event(request, body)
        end
      end

      # A structured event: the body is the event. Its data is the data
      # member, or the bytes of data_base64, read by its datacontenttype.
      def structured_event(body)
        event = JSON.parse(body, symbolize_names: true)
        return event unless event.is_a?(Hash)

        media_type = media_type_of(event[:datacontenttype])
        if event.key?(:data_base64)
          event.merge(data: event_data(base64_data(event[:data_base64]), media_type, untyped: :bytes))
        elsif event.key?(:data) && media_type && !json_media_type?(media_type)
          # The data member of a type that is not JSON is the text of the data
          unless event[:data].is_a?(String)
            raise UnreadableEvent, "The data of an event of datacontenttype #{media_type} must be a string"
          end

          event.merge(data: event_data(event[:data].b, media_type, untyped: :bytes))
        else
          event
        end
      end

      # A binary-mode event: its attributes are the ce-* headers, its data
      # the body, and its datacontenttype the Content-Type.
      def binary_event(request, body)
        event = request.env.each_with_object({}) do |(key, value), attributes|
          attributes[key.delete_prefix('HTTP_CE_').downcase.to_sym] = value if key.start_with?('HTTP_CE_')
        end
        event[:datacontenttype] ||= request.content_type if request.content_type
        event.merge(data: event_data(body.b, media_type_of(event[:datacontenttype]), untyped: :json_if_it_parses))
      end

      # An event's data as its channel message stores it (SEMANTICS §3c), by
      # its datacontenttype, whichever content mode it came in: the JSON
      # value of a JSON type (*/json, */*+json; data that is not JSON is
      # refused), the text of a text/* type if it is UTF-8, and the bytes
      # (a String in the binary encoding) of any other type. Untyped data is
      # bytes, or its JSON value if it is JSON and untyped is
      # :json_if_it_parses. Empty data is no data.
      def event_data(bytes, media_type, untyped:)
        return nil if bytes.empty?

        if media_type.nil?
          return bytes unless untyped == :json_if_it_parses

          json_value(bytes) { bytes }
        elsif json_media_type?(media_type)
          json_value(bytes) { raise UnreadableEvent, "The data is not JSON, but its datacontenttype is #{media_type}" }
        elsif media_type.start_with?('text/')
          text = bytes.dup.force_encoding(Encoding::UTF_8)
          text.valid_encoding? ? text : bytes
        else
          bytes
        end
      end

      # The JSON value of bytes, or what the block returns if they are not
      # JSON.
      def json_value(bytes)
        text = bytes.dup.force_encoding(Encoding::UTF_8)
        return yield unless text.valid_encoding?

        JSON.parse(text, symbolize_names: true)
      rescue JSON::ParserError
        yield
      end

      def base64_data(encoded)
        raise UnreadableEvent, 'data_base64 must be a string' unless encoded.is_a?(String)

        encoded.unpack1('m0')
      rescue ArgumentError
        raise UnreadableEvent, 'data_base64 is not base64'
      end

      # A media type: a content type without its parameters, lowercased; nil
      # for none.
      def media_type_of(content_type)
        media_type = content_type.to_s.split(';', 2).first.to_s.strip.downcase
        media_type.empty? ? nil : media_type
      end

      def json_media_type?(media_type)
        media_type.end_with?('/json', '+json')
      end

      # The metadata of the channel message that stores an event: its
      # attributes under ce_ keys, the form that the endpoints of Edda and
      # Romancy store too (SEMANTICS §3c). The capability token is not kept.
      def cloudevent_metadata(event)
        metadata = CONTEXT_ATTRIBUTES.each_with_object({}) do |name, attributes|
          attributes[:"ce_#{name}"] = event[name] unless event[name].nil?
        end
        extensions = event.except(*CONTEXT_ATTRIBUTES, :data, :data_base64, :capabilitytoken)
        metadata[:ce_extensions] = extensions unless extensions.empty?
        metadata
      end

      # The required attributes that an event lacks or leaves empty. The type
      # names the channel; the id tells a retried event from a new one.
      def missing_attributes(event)
        return REQUIRED_ATTRIBUTES unless event.is_a?(Hash)

        REQUIRED_ATTRIBUTES.reject { |name| event[name].is_a?(String) && !event[name].empty? }
      end

      def find_event_handler(event_type)
        Shikibu.workflow_registry.values.find do |wf|
          wf.event_handler && wf.workflow_name == event_type
        end
      end

      def health_check
        json_response(200, {
                        status: 'ok',
                        service: 'shikibu',
                        running: Shikibu.app&.running? || false
                      })
      end

      def liveness_check
        json_response(200, { status: 'ok' })
      end

      def readiness_check
        if Shikibu.app&.running?
          json_response(200, { status: 'ready' })
        else
          json_response(503, { status: 'not_ready' })
        end
      end

      def json_response(status, body)
        [status, { 'Content-Type' => CONTENT_TYPE_JSON }, [JSON.generate(body)]]
      end

      def accepted
        json_response(202, { status: 'accepted' })
      end

      def bad_request(message)
        json_response(400, { error: message, error_type: 'BadRequest', retryable: false })
      end

      def forbidden(message)
        json_response(403, { error: message, error_type: 'Forbidden', retryable: false })
      end

      def not_found
        json_response(404, { error: 'Not found' })
      end

      def method_not_allowed
        json_response(405, { error: 'Method not allowed' })
      end

      def internal_error(error)
        json_response(500, { error: error.message, error_type: error.class.name, retryable: true })
      end
    end
  end
end
