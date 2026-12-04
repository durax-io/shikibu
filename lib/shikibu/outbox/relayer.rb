# frozen_string_literal: true

require 'net/http'
require 'json'
require 'time'
require_relative '../media_type'

module Shikibu
  module Outbox
    # Background relayer for publishing outbox events to external message brokers.
    #
    # The relayer polls the database for pending events and publishes them
    # as CloudEvents to a configured HTTP endpoint. It implements exponential
    # backoff for retries and graceful shutdown.
    #
    # @example
    #   relayer = Shikibu::Outbox::Relayer.new(
    #     storage: storage,
    #     broker_url: 'http://broker-ingress.default.svc.cluster.local'
    #   )
    #   relayer.start
    #   # ... later ...
    #   relayer.stop
    #
    class Relayer
      include Shikibu::MediaType

      DEFAULT_POLL_INTERVAL = 1.0
      DEFAULT_MAX_RETRIES = 3
      DEFAULT_BATCH_SIZE = 10
      MAX_BACKOFF = 30.0
      HTTP_OPEN_TIMEOUT = 10
      HTTP_READ_TIMEOUT = 30

      attr_reader :storage, :broker_url, :poll_interval, :max_retries, :batch_size, :max_age_hours

      def initialize(storage:, broker_url:, wake_event: nil, poll_interval: DEFAULT_POLL_INTERVAL,
                     max_retries: DEFAULT_MAX_RETRIES, batch_size: DEFAULT_BATCH_SIZE, max_age_hours: nil)
        @storage = storage
        @broker_url = URI.parse(broker_url)
        @wake_event = wake_event
        @poll_interval = poll_interval
        @max_retries = max_retries
        @batch_size = batch_size
        @max_age_hours = max_age_hours
        @running = false
        @thread = nil
      end

      def start
        return if @running

        @running = true
        @thread = Thread.new { poll_loop }
        log_info("started (broker=#{@broker_url}, poll_interval=#{@poll_interval}s)")
      end

      def stop
        return unless @running

        @running = false
        @wake_event&.signal # Wake up if waiting
        # The join is bounded: a publish still in progress after these 5 seconds
        # releases the rest of its claimed batch when it returns.
        @thread&.join(5)
        log_info('stopped')
      end

      def running?
        @running
      end

      private

      def poll_loop
        consecutive_empty = 0

        while @running
          begin
            count = poll_and_publish
            consecutive_empty = count.zero? ? consecutive_empty + 1 : 0
          rescue StandardError => e
            log_error('poll_loop', e)
            consecutive_empty = 0 # Reset on error to avoid long backoffs
          end

          backoff = calculate_backoff(consecutive_empty)
          wait_with_wake(backoff)
        end
      end

      def poll_and_publish
        events = @storage.get_pending_outbox_events(limit: @batch_size)
        return 0 if events.empty?

        log_debug("processing #{events.size} pending outbox events")

        next_index = 0
        begin
          while next_index < events.size && @running
            event = events[next_index]
            next_index += 1
            publish_event(event)
          end
        ensure
          release_unattempted_events(events, next_index)
        end

        events.size
      end

      def release_unattempted_events(events, next_index)
        event_ids = events.drop(next_index).map { |event| event[:event_id] }
        @storage.release_outbox_events(event_ids) unless event_ids.empty?
      end

      def publish_event(event)
        event_id = event[:event_id]
        retry_count = event[:retry_count] || 0

        # Check max age
        if expired?(event)
          @storage.mark_outbox_expired(event_id, "Exceeded max age (#{@max_age_hours} hours)")
          log_warn("event #{event_id} exceeded max age, marking as expired")
          return
        end

        # Check max retries
        if retry_count >= @max_retries
          @storage.mark_outbox_invalid(event_id, "Exceeded max retries (#{@max_retries})")
          log_warn("event #{event_id} exceeded max retries, marking as invalid")
          return
        end

        # Build and send CloudEvent
        response = send_cloud_event(event)

        case response
        when Net::HTTPSuccess
          @storage.mark_outbox_published(event_id)
          log_info("published event #{event_id}")
        when Net::HTTPClientError
          # 4xx errors are permanent failures
          @storage.mark_outbox_invalid(event_id, "HTTP #{response.code}: #{response.message}")
          log_error_msg("permanent error for event #{event_id}: HTTP #{response.code}")
        else
          # 5xx or other errors are retryable
          @storage.mark_outbox_failed(event_id, "HTTP #{response.code}: #{response.message}")
          retry_msg = "retry #{retry_count + 1}/#{@max_retries}"
          log_warn("server error for event #{event_id} (#{retry_msg}): HTTP #{response.code}")
        end
      rescue SocketError, Errno::ECONNREFUSED, Errno::ETIMEDOUT, Net::OpenTimeout, Net::ReadTimeout => e
        # Network errors are retryable
        @storage.mark_outbox_failed(event_id, "#{e.class}: #{e.message}")
        log_warn("network error for event #{event_id} (retry #{retry_count + 1}/#{@max_retries}): #{e.message}")
      rescue StandardError => e
        # Unknown errors are retryable (safety net)
        @storage.mark_outbox_failed(event_id, "#{e.class}: #{e.message}")
        log_error('publish_event', e)
      end

      def send_cloud_event(event)
        http = Net::HTTP.new(@broker_url.host, @broker_url.port)
        http.use_ssl = @broker_url.scheme == 'https'
        http.open_timeout = HTTP_OPEN_TIMEOUT
        http.read_timeout = HTTP_READ_TIMEOUT

        path = @broker_url.path.empty? ? '/' : @broker_url.path
        request = Net::HTTP::Post.new(path)
        request['Content-Type'] = 'application/cloudevents+json'

        content_type = outbox_content_type(event)
        cloud_event = {
          specversion: '1.0',
          id: event[:event_id],
          type: event[:event_type],
          source: event[:event_source],
          datacontenttype: content_type,
          time: format_time(event[:created_at])
        }
        if binary_outbox_event?(event)
          cloud_event[:data_base64] = [event[:data].to_s].pack('m0')
        else
          cloud_event[:data] = outbox_json_data(event[:data], content_type)
        end

        request.body = cloud_event.to_json
        http.request(request)
      end

      # A row's content type, or the default of its kind when the row has
      # none (older rows, or rows another runtime wrote).
      def outbox_content_type(event)
        content_type = event[:content_type].to_s
        return content_type unless content_type.empty?

        binary_outbox_event?(event) ? 'application/octet-stream' : 'application/json'
      end

      # Every row whose data_type is not exactly binary is a JSON row
      # (romancy wrote an empty data_type before v0.9.1).
      def binary_outbox_event?(event)
        event[:data_type] == DataType::BINARY
      end

      # The data member of a structured CloudEvent, in the form the ingress
      # reads back as it was written (SEMANTICS §3d): the JSON value for a
      # JSON media type; otherwise a JSON string as its text and any other
      # JSON value as its JSON text.
      def outbox_json_data(data, content_type)
        media_type = media_type_of(content_type)
        return data if json_media_type?(media_type)
        return data if data.is_a?(String)

        JSON.generate(data)
      end

      # RFC 3339 UTC. SQLite reads its TEXT timestamps back as strings whose
      # wall clock is already UTC; a string without a zone is therefore
      # parsed as UTC, while an explicit zone is honored.
      def format_time(time)
        time = time_in_utc(time)
        time.usec.zero? ? time.iso8601 : time.iso8601(6)
      rescue ArgumentError, TypeError
        time.to_s
      end

      def time_in_utc(time)
        unless time.is_a?(Time)
          text = time.to_s
          text = "#{text} UTC" unless text.match?(/(?:z|[+-]\d{2}:?\d{2})\s*\z/i)
          time = Time.parse(text)
        end

        time.getutc
      end

      def expired?(event)
        return false unless @max_age_hours

        created_at = event[:created_at]
        return false unless created_at

        age_hours = (Time.now.utc - time_in_utc(created_at)) / 3600.0
        age_hours > @max_age_hours
      end

      def calculate_backoff(consecutive_empty)
        return @poll_interval if consecutive_empty.zero?

        # Exponential backoff: 2s, 4s, 8s, 16s, max 30s
        exp = [consecutive_empty, 4].min
        backoff = @poll_interval * (2**exp)
        jitter = rand * backoff * 0.3
        [backoff + jitter, MAX_BACKOFF].min
      end

      def wait_with_wake(backoff)
        if @wake_event
          @wake_event.wait(backoff)
        else
          sleep(backoff)
        end
      end

      def log_info(message)
        warn "[Shikibu::Outbox::Relayer] #{message}"
      end

      def log_warn(message)
        warn "[Shikibu::Outbox::Relayer] WARNING: #{message}"
      end

      def log_debug(message)
        # Only log in debug mode if needed
        # warn "[Shikibu::Outbox::Relayer] DEBUG: #{message}"
      end

      def log_error(context, error)
        warn "[Shikibu::Outbox::Relayer] ERROR in #{context}: #{error.class}: #{error.message}"
        warn error.backtrace.first(5).join("\n") if error.backtrace
      end

      def log_error_msg(message)
        warn "[Shikibu::Outbox::Relayer] ERROR: #{message}"
      end
    end
  end
end
