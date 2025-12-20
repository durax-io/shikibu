# frozen_string_literal: true

require 'socket'
require 'securerandom'

module Shikibu
  # Utilities for distributed locking
  module Locking
    class << self
      # Generate a unique worker ID
      # @param service_name [String] Service name prefix
      # @return [String] Worker ID in format "service-pid-uuid"
      def generate_worker_id(service_name = 'shikibu')
        hostname = Socket.gethostname.gsub(/[^a-zA-Z0-9]/, '')[0, 8]
        pid = Process.pid
        uuid = SecureRandom.uuid[0, 8]
        "#{service_name}-#{hostname}-#{pid}-#{uuid}"
      end

      # Acquire lock with retry and exponential backoff
      # @param storage [Storage::SequelStorage] Storage instance
      # @param instance_id [String] Workflow instance ID
      # @param worker_id [String] Worker ID
      # @param timeout [Integer] Lock timeout in seconds
      # @param max_attempts [Integer] Maximum acquire attempts
      # @param base_delay [Float] Initial delay between attempts
      # @return [Boolean] Whether lock was acquired
      def acquire_with_retry(storage, instance_id, worker_id, timeout: 300, max_attempts: 5, base_delay: 0.1)
        attempts = 0

        loop do
          attempts += 1

          if storage.try_acquire_lock(instance_id, worker_id, timeout: timeout)
            return true
          end

          return false if attempts >= max_attempts

          # Exponential backoff with jitter
          delay = base_delay * (2**(attempts - 1))
          delay += rand * delay * 0.3 # Add up to 30% jitter
          sleep(delay)
        end
      end

      # Ensure we still hold a lock, raise if not
      # @param storage [Storage::SequelStorage] Storage instance
      # @param instance_id [String] Workflow instance ID
      # @param worker_id [String] Worker ID
      # @raise [LockNotAcquiredError] If lock is not held
      def ensure_lock_held!(storage, instance_id, worker_id)
        unless storage.lock_held_by?(instance_id, worker_id)
          raise LockNotAcquiredError, instance_id
        end
      end

      # Refresh a lock to extend its timeout
      # @param storage [Storage::SequelStorage] Storage instance
      # @param instance_id [String] Workflow instance ID
      # @param worker_id [String] Worker ID
      # @param timeout [Integer] New timeout in seconds
      # @return [Boolean] Whether refresh was successful
      def refresh_lock(storage, instance_id, worker_id, timeout: 300)
        storage.refresh_lock(instance_id, worker_id, timeout: timeout)
      end
    end

    # Lock guard for automatic release
    class LockGuard
      attr_reader :storage, :instance_id, :worker_id

      def initialize(storage, instance_id, worker_id)
        @storage = storage
        @instance_id = instance_id
        @worker_id = worker_id
        @acquired = false
      end

      # Acquire the lock
      # @param timeout [Integer] Lock timeout
      # @return [Boolean]
      def acquire(timeout: 300)
        @acquired = storage.try_acquire_lock(instance_id, worker_id, timeout: timeout)
      end

      # Release the lock
      def release
        return unless @acquired

        storage.release_lock(instance_id, worker_id)
        @acquired = false
      end

      # Check if lock is held
      def acquired?
        @acquired
      end

      # Execute block with lock
      def with_lock(timeout: 300)
        return unless acquire(timeout: timeout)

        begin
          yield
        ensure
          release
        end
      end
    end
  end
end
