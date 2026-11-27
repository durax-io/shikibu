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

        return bad_request('Invalid CloudEvent') unless event

        # Route event to workflow
        event_type = event[:type]
        target_instance_id = event[:shikibuinstanceid]
        token = event[:capabilitytoken]
        authorize_publish(event_type, target_instance_id, token)

        # Send event to waiting workflows (Point-to-Point or Broadcast)
        Shikibu.app.send_event(
          event_type,
          event[:data],
          metadata: event.except(:capabilitytoken),
          target_instance_id: target_instance_id
        )

        # Check if there's a workflow registered for this event type (only for broadcast)
        unless target_instance_id
          workflow_class = find_event_handler(event_type)
          Shikibu.run(workflow_class, **(event[:data] || {})) if workflow_class
        end

        accepted
      rescue ChannelPermissionError => e
        forbidden(e.message)
      rescue JSON::ParserError
        bad_request('Invalid JSON')
      rescue StandardError => e
        internal_error(e.message)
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

      def parse_cloudevent(request, body)
        content_type = request.content_type

        if content_type&.include?(CONTENT_TYPE_CLOUDEVENTS)
          # Structured format
          JSON.parse(body, symbolize_names: true)
        else
          # Binary format - headers contain CloudEvents attributes
          {
            id: request.get_header('HTTP_CE_ID'),
            source: request.get_header('HTTP_CE_SOURCE'),
            type: request.get_header('HTTP_CE_TYPE'),
            specversion: request.get_header('HTTP_CE_SPECVERSION') || '1.0',
            shikibuinstanceid: request.get_header('HTTP_CE_SHIKIBUINSTANCEID'),
            capabilitytoken: request.get_header('HTTP_CE_CAPABILITYTOKEN'),
            data: JSON.parse(body, symbolize_names: true)
          }
        end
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
        json_response(400, { error: message })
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

      def internal_error(message)
        json_response(500, { error: message })
      end
    end
  end
end
