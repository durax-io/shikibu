# frozen_string_literal: true

require 'pg'
require 'json'
require 'concurrent'
require_relative 'notify_base'

module Shikibu
  module Notify
    # PostgreSQL LISTEN/NOTIFY listener using pg gem
    # Uses a dedicated connection separate from the Sequel connection pool
    #
    # @example
    #   listener = PostgresNotifyListener.new('postgres://localhost/mydb')
    #   listener.subscribe('workflow_resumable') { |payload| puts payload }
    #   listener.start
    #   # ... later
    #   listener.stop
    class PostgresNotifyListener < NotifyListener
      DEFAULT_RECONNECT_INTERVAL = 5
      MAX_RECONNECT_INTERVAL = 60

      # @param database_url [String] PostgreSQL connection URL
      # @param reconnect_interval [Numeric] Seconds between reconnection attempts
      def initialize(database_url, reconnect_interval: DEFAULT_RECONNECT_INTERVAL)
        super()
        @database_url = database_url
        @reconnect_interval = reconnect_interval
        @connection = nil
        @callbacks = {} # channel => [callbacks]
        @running = false
        @listen_thread = nil
        @mutex = Mutex.new
        @pending_commands = [] # [:listen | :unlisten, channel] for the listen thread
        @reconnect_count = 0
        @executor = Concurrent::ThreadPoolExecutor.new(
          min_threads: 1,
          max_threads: 4,
          max_queue: 100,
          fallback_policy: :discard
        )
      end

      # Start the notification listener
      # Establishes connection and begins listening for notifications
      def start
        return if @running

        @running = true
        establish_connection
        start_listen_thread
        log_info('PostgresNotifyListener started')
      end

      # Stop the notification listener
      # Closes connection and stops the listener thread
      def stop
        @running = false
        @executor.shutdown
        @executor.wait_for_termination(5)
        @listen_thread&.join(5)
        @listen_thread = nil
        close_connection
        @callbacks.clear
        log_info('PostgresNotifyListener stopped')
      end

      # Subscribe to notifications on a channel
      # @param channel [String] PostgreSQL channel name
      # @yield [payload] Block called when notification received
      # @yieldparam payload [String] Notification payload (JSON string)
      def subscribe(channel, &callback)
        @mutex.synchronize do
          @callbacks[channel] ||= []
          @callbacks[channel] << callback

          # While the listen thread runs it owns the connection: it runs the
          # LISTEN before its next wait. Before start, connecting LISTENs on
          # every registered channel.
          if listen_thread_running?
            @pending_commands << [:listen, channel]
          elsif connected?
            listen_to_channel(channel)
          end
        end
      end

      # Unsubscribe from notifications on a channel
      # @param channel [String] PostgreSQL channel name
      def unsubscribe(channel)
        @mutex.synchronize do
          @callbacks.delete(channel)
          if listen_thread_running?
            @pending_commands << [:unlisten, channel]
          elsif connected?
            unlisten_from_channel(channel)
          end
        end
      end

      # Check if listener is connected to PostgreSQL
      # @return [Boolean]
      def connected?
        !@connection.nil? && !@connection.finished?
      end

      private

      def establish_connection
        @connection = PG.connect(@database_url)
        @connection.setnonblocking(true)

        # Subscribe to all registered channels
        @mutex.synchronize { @callbacks.keys }.each { |channel| listen_to_channel(channel) }

        @reconnect_count = 0
        log_info('Connected to PostgreSQL')
      rescue PG::Error => e
        log_error("Failed to connect: #{e.message}")
        @connection = nil
        raise
      end

      def close_connection
        return unless @connection

        begin
          @connection.close
        rescue StandardError
          nil
        end
        @connection = nil
      end

      def listen_to_channel(channel)
        return unless connected?

        # Use identifier quoting for safety
        escaped_channel = @connection.escape_identifier(channel)
        @connection.exec("LISTEN #{escaped_channel}")
        log_debug("Listening on channel: #{channel}")
      rescue PG::Error => e
        log_error("Failed to LISTEN on #{channel}: #{e.message}")
      end

      def unlisten_from_channel(channel)
        return unless connected?

        escaped_channel = @connection.escape_identifier(channel)
        @connection.exec("UNLISTEN #{escaped_channel}")
        log_debug("Unlistened from channel: #{channel}")
      rescue PG::Error => e
        log_error("Failed to UNLISTEN from #{channel}: #{e.message}")
      end

      def start_listen_thread
        @listen_thread = Thread.new do
          Thread.current.name = 'shikibu-pg-notify'
          reconnect_loop
        end
      end

      def reconnect_loop
        while @running
          begin
            establish_connection unless connected?
            listen_for_notifications
          rescue PG::Error => e
            handle_connection_error(e)
          rescue StandardError => e
            log_error("Unexpected error: #{e.message}")
            sleep(@reconnect_interval) if @running
          end
        end
      end

      def listen_for_notifications
        while @running && connected?
          run_pending_commands
          # Wait for notifications with 1 second timeout
          # This allows checking @running flag periodically
          @connection.wait_for_notify(1) do |channel, _pid, payload|
            dispatch_notification(channel, payload)
          end
        end
      end

      # LISTEN/UNLISTEN requested by other threads (see #subscribe)
      def run_pending_commands
        commands = @mutex.synchronize { @pending_commands.slice!(0..) }
        commands.each do |command, channel|
          command == :listen ? listen_to_channel(channel) : unlisten_from_channel(channel)
        end
      end

      def listen_thread_running?
        !@listen_thread.nil? && @listen_thread.alive? && !Thread.current.equal?(@listen_thread)
      end

      def dispatch_notification(channel, payload)
        callbacks = @mutex.synchronize { @callbacks[channel]&.dup }
        return unless callbacks

        callbacks.each do |callback|
          @executor.post do
            callback.call(payload)
          rescue StandardError => e
            log_error("Error in notification callback for #{channel}: #{e.message}")
          end
        end
      end

      def handle_connection_error(error)
        log_error("Connection error: #{error.message}, reconnecting...")
        close_connection

        @reconnect_count += 1
        delay = calculate_reconnect_delay

        sleep(delay) if @running
      end

      def calculate_reconnect_delay
        # Exponential backoff: 5, 10, 20, 40, 60, 60, ...
        exp = [@reconnect_count - 1, 5].min
        [@reconnect_interval * (2**exp), MAX_RECONNECT_INTERVAL].min
      end

      def log_info(message)
        warn "[Shikibu::PostgresNotifyListener] #{message}"
      end

      def log_debug(message)
        # No-op in production
      end

      def log_error(message)
        warn "[Shikibu::PostgresNotifyListener] ERROR: #{message}"
      end
    end
  end
end
