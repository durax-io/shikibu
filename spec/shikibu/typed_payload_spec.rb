# frozen_string_literal: true

require 'spec_helper'
require 'dry-struct'

module Types
  include Dry.Types()
end

# Test structs (defined outside RSpec block to avoid Lint/ConstantDefinitionInBlock)
class TestAddress < Dry::Struct
  attribute :street, Types::String
  attribute :city, Types::String
  attribute :zip, Types::String.optional
end

class TestLineItem < Dry::Struct
  attribute :sku, Types::String
  attribute :name, Types::String
  attribute :quantity, Types::Coercible::Integer
  attribute :price, Types::Coercible::Decimal
end

class TestOrderInput < Dry::Struct
  attribute :order_id, Types::String
  attribute :amount, Types::Coercible::Decimal
  attribute :address, TestAddress
  attribute :items, Types::Array.of(TestLineItem)
end

# Data class (Ruby 3.2+)
TestDataPoint = Data.define(:x, :y, :label)

RSpec.describe Shikibu::TypedPayload do
  describe '.dry_struct_available?' do
    it 'returns true when dry-struct is available' do
      expect(described_class.dry_struct_available?).to be true
    end
  end

  describe '.typed_class?' do
    context 'with dry-struct classes' do
      it 'returns true for Dry::Struct subclasses' do
        expect(described_class.typed_class?(TestAddress)).to be true
        expect(described_class.typed_class?(TestOrderInput)).to be true
      end
    end

    context 'with Data classes' do
      it 'returns true for Data subclasses' do
        expect(described_class.typed_class?(TestDataPoint)).to be true
      end
    end

    context 'with non-typed classes' do
      it 'returns false for Hash' do
        expect(described_class.typed_class?(Hash)).to be false
      end

      it 'returns false for String' do
        expect(described_class.typed_class?(String)).to be false
      end

      it 'returns false for non-class objects' do
        expect(described_class.typed_class?('string')).to be false
        expect(described_class.typed_class?(123)).to be false
      end
    end
  end

  describe '.typed_instance?' do
    context 'with dry-struct instances' do
      it 'returns true for Dry::Struct instances' do
        address = TestAddress.new(street: '123 Main St', city: 'Tokyo', zip: nil)
        expect(described_class.typed_instance?(address)).to be true
      end
    end

    context 'with Data instances' do
      it 'returns true for Data instances' do
        point = TestDataPoint.new(x: 1, y: 2, label: 'origin')
        expect(described_class.typed_instance?(point)).to be true
      end
    end

    context 'with non-typed objects' do
      it 'returns false for Hash' do
        expect(described_class.typed_instance?({ a: 1 })).to be false
      end

      it 'returns false for Array' do
        expect(described_class.typed_instance?([1, 2, 3])).to be false
      end

      it 'returns false for primitives' do
        expect(described_class.typed_instance?('string')).to be false
        expect(described_class.typed_instance?(123)).to be false
      end
    end
  end

  describe '.to_h' do
    context 'with simple dry-struct' do
      it 'converts to hash' do
        address = TestAddress.new(street: '123 Main St', city: 'Tokyo', zip: '100-0001')
        result = described_class.to_h(address)

        expect(result).to eq({
                               street: '123 Main St',
                               city: 'Tokyo',
                               zip: '100-0001'
                             })
      end

      it 'handles nil optional values' do
        address = TestAddress.new(street: '123 Main St', city: 'Tokyo', zip: nil)
        result = described_class.to_h(address)

        expect(result[:zip]).to be_nil
      end
    end

    context 'with nested dry-struct' do
      it 'recursively converts nested structs' do
        order = TestOrderInput.new(
          order_id: 'ORD-123',
          amount: '99.99',
          address: { street: '123 Main St', city: 'Tokyo', zip: nil },
          items: [
            { sku: 'SKU-1', name: 'Item 1', quantity: 2, price: '49.99' }
          ]
        )

        result = described_class.to_h(order)

        expect(result[:order_id]).to eq('ORD-123')
        expect(result[:amount]).to eq('99.99') # BigDecimal serialized as string
        expect(result[:address]).to be_a(Hash)
        expect(result[:address][:city]).to eq('Tokyo')
        expect(result[:items]).to be_an(Array)
        expect(result[:items].first[:sku]).to eq('SKU-1')
      end
    end

    context 'with Data class' do
      it 'converts to hash' do
        point = TestDataPoint.new(x: 1, y: 2, label: 'origin')
        result = described_class.to_h(point)

        expect(result).to eq({ x: 1, y: 2, label: 'origin' })
      end
    end

    context 'with special types' do
      it 'serializes Time to ISO8601' do
        time = Time.utc(2024, 12, 21, 10, 30, 0)
        result = described_class.to_h({ timestamp: time })

        expect(result[:timestamp]).to eq('2024-12-21T10:30:00Z')
      end

      it 'serializes Date to string' do
        date = Date.new(2024, 12, 21)
        result = described_class.to_h({ date: date })

        expect(result[:date]).to eq('2024-12-21')
      end

      it 'preserves Symbol values' do
        # Symbols are preserved in to_h; they are converted to strings
        # only during JSON serialization in the storage layer
        result = described_class.to_h({ status: :pending })

        expect(result[:status]).to eq(:pending)
      end
    end

    context 'with plain hash' do
      it 'returns transformed hash' do
        hash = { a: 1, b: :symbol, c: { nested: true } }
        result = described_class.to_h(hash)

        expect(result[:a]).to eq(1)
        expect(result[:b]).to eq(:symbol) # Symbols preserved
        expect(result[:c]).to eq({ nested: true })
      end
    end
  end

  describe '.from_h' do
    context 'with dry-struct class' do
      it 'deserializes hash to struct' do
        hash = { street: '123 Main St', city: 'Tokyo', zip: '100-0001' }
        result = described_class.from_h(hash, TestAddress)

        expect(result).to be_a(TestAddress)
        expect(result.street).to eq('123 Main St')
        expect(result.city).to eq('Tokyo')
        expect(result.zip).to eq('100-0001')
      end

      it 'handles string keys' do
        hash = { 'street' => '123 Main St', 'city' => 'Tokyo', 'zip' => nil }
        result = described_class.from_h(hash, TestAddress)

        expect(result).to be_a(TestAddress)
        expect(result.street).to eq('123 Main St')
      end
    end

    context 'with nested structures' do
      it 'deserializes nested structs' do
        hash = {
          order_id: 'ORD-123',
          amount: '99.99',
          address: { street: '123 Main St', city: 'Tokyo', zip: nil },
          items: [
            { sku: 'SKU-1', name: 'Item 1', quantity: '2', price: '49.99' }
          ]
        }

        result = described_class.from_h(hash, TestOrderInput)

        expect(result).to be_a(TestOrderInput)
        expect(result.order_id).to eq('ORD-123')
        expect(result.amount).to eq(BigDecimal('99.99'))
        expect(result.address).to be_a(TestAddress)
        expect(result.address.city).to eq('Tokyo')
        expect(result.items).to be_an(Array)
        expect(result.items.first).to be_a(TestLineItem)
        expect(result.items.first.quantity).to eq(2)
      end
    end

    context 'with Data class' do
      it 'deserializes hash to Data instance' do
        hash = { x: 1, y: 2, label: 'origin' }
        result = described_class.from_h(hash, TestDataPoint)

        expect(result).to be_a(TestDataPoint)
        expect(result.x).to eq(1)
        expect(result.y).to eq(2)
        expect(result.label).to eq('origin')
      end
    end

    context 'with non-typed class' do
      it 'returns the original hash' do
        hash = { a: 1, b: 2 }
        result = described_class.from_h(hash, String)

        expect(result).to eq(hash)
      end
    end

    context 'with non-hash input' do
      it 'returns the original value' do
        result = described_class.from_h('string', TestAddress)

        expect(result).to eq('string')
      end
    end
  end

  describe '.from_array' do
    it 'deserializes array of hashes to typed instances' do
      array = [
        { sku: 'SKU-1', name: 'Item 1', quantity: 1, price: '10.00' },
        { sku: 'SKU-2', name: 'Item 2', quantity: 2, price: '20.00' }
      ]

      result = described_class.from_array(array, TestLineItem)

      expect(result).to all(be_a(TestLineItem))
      expect(result.first.sku).to eq('SKU-1')
      expect(result.last.sku).to eq('SKU-2')
    end

    it 'returns original array for non-typed class' do
      array = [{ a: 1 }, { b: 2 }]
      result = described_class.from_array(array, String)

      expect(result).to eq(array)
    end
  end
end
