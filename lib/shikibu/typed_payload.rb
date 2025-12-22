# frozen_string_literal: true

module Shikibu
  # Module to detect and handle typed payload classes
  # Supports dry-struct, Ruby 3.2+ Data classes, and duck-typed objects
  #
  # @example with dry-struct
  #   require 'dry-struct'
  #   class OrderInput < Dry::Struct
  #     attribute :order_id, Types::String
  #     attribute :amount, Types::Coercible::Decimal
  #   end
  #
  #   TypedPayload.typed_class?(OrderInput)  # => true
  #   TypedPayload.to_h(OrderInput.new(order_id: '123', amount: 99.99))
  #   # => { order_id: '123', amount: 99.99 }
  #
  # @example with Data class
  #   OrderInput = Data.define(:order_id, :amount)
  #   TypedPayload.typed_class?(OrderInput)  # => true
  #
  module TypedPayload
    class << self
      # Check if dry-struct is available
      # @return [Boolean]
      def dry_struct_available?
        return @dry_struct_available if defined?(@dry_struct_available)

        @dry_struct_available = begin
          require 'dry-struct'
          true
        rescue LoadError
          false
        end
      end

      # Check if an object is a typed payload class (not instance)
      # @param obj [Object] Object to check
      # @return [Boolean]
      def typed_class?(obj)
        return false unless obj.is_a?(Class)

        # Check for dry-struct
        return true if dry_struct_class?(obj)

        # Check for Ruby 3.2+ Data class
        return true if data_class?(obj)

        # Check for duck-typed class with required methods
        duck_typed_class?(obj)
      end

      # Check if an object is a typed payload instance
      # @param obj [Object] Object to check
      # @return [Boolean]
      def typed_instance?(obj)
        return true if dry_struct_instance?(obj)
        return true if data_instance?(obj)

        duck_typed_instance?(obj)
      end

      # Serialize a typed instance to a hash
      # @param obj [Object] Typed instance or any object
      # @return [Hash, Object] Serialized hash or original object
      def to_h(obj)
        deep_serialize(obj)
      end

      # Deserialize a hash to a typed instance
      # @param hash [Hash] Hash to deserialize
      # @param type_class [Class] Target type class
      # @return [Object] Typed instance or original hash
      def from_h(hash, type_class)
        return hash unless typed_class?(type_class)
        return hash unless hash.is_a?(Hash)

        # Symbolize keys for compatibility
        symbolized = deep_symbolize_keys(hash)

        # All typed classes support .new(**hash) interface
        type_class.new(**symbolized)
      end

      # Deserialize an array of typed objects
      # @param array [Array<Hash>] Array of hashes
      # @param element_type [Class] Element type class
      # @return [Array] Array of typed instances
      def from_array(array, element_type)
        return array unless array.is_a?(Array)
        return array unless typed_class?(element_type)

        array.map do |item|
          item.is_a?(Hash) ? from_h(item, element_type) : item
        end
      end

      private

      def dry_struct_class?(obj)
        return false unless dry_struct_available?

        obj.is_a?(Class) && obj < Dry::Struct
      end

      def dry_struct_instance?(obj)
        return false unless dry_struct_available?

        obj.is_a?(Dry::Struct)
      end

      def data_class?(obj)
        return false unless defined?(Data)

        obj.is_a?(Class) && obj < Data
      end

      def data_instance?(obj)
        return false unless defined?(Data)

        obj.is_a?(Data)
      end

      def duck_typed_class?(obj)
        # A class is considered typed if it has new and instances have to_h
        # but exclude Hash itself
        return false if obj == Hash

        obj.respond_to?(:new) &&
          obj.method_defined?(:to_h)
      end

      def duck_typed_instance?(obj)
        # An instance is typed if it has to_h but is not a Hash/Array
        return false if obj.is_a?(Hash)
        return false if obj.is_a?(Array)
        return false unless obj.respond_to?(:to_h)

        # Additional check: should have proper to_h implementation
        # (not just Object#to_h which doesn't exist or returns weird things)
        begin
          result = obj.to_h
          result.is_a?(Hash)
        rescue StandardError
          false
        end
      end

      # Recursively serialize typed objects to hashes
      # Note: Symbols are preserved here. They are converted to strings
      # only during JSON serialization in the storage layer.
      def deep_serialize(obj)
        case obj
        when Hash
          obj.transform_values { |v| deep_serialize(v) }
        when Array
          obj.map { |v| deep_serialize(v) }
        when ->(o) { dry_struct_instance?(o) || data_instance?(o) }
          deep_serialize(obj.to_h)
        when Time, DateTime
          obj.iso8601
        when Date
          obj.to_s
        when BigDecimal
          obj.to_s('F')
        else
          # Symbols, Integers, Strings, etc. are preserved as-is
          obj
        end
      end

      # Recursively symbolize hash keys
      def deep_symbolize_keys(hash)
        return hash unless hash.is_a?(Hash)

        symbolized = hash.transform_keys do |key|
          key.is_a?(String) ? key.to_sym : key
        end
        symbolized.transform_values do |value|
          case value
          when Hash then deep_symbolize_keys(value)
          when Array then value.map { |v| v.is_a?(Hash) ? deep_symbolize_keys(v) : v }
          else value
          end
        end
      end
    end
  end
end
