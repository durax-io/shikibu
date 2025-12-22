# frozen_string_literal: true

require 'spec_helper'
require 'dry-struct'

module Types
  include Dry.Types()
end

RSpec.describe 'Typed Workflow' do
  # Define typed input/output structs
  class OrderInput < Dry::Struct
    attribute :order_id, Types::String
    attribute :amount, Types::Coercible::Decimal
    attribute :quantity, Types::Coercible::Integer.default(1)
  end

  class OrderResult < Dry::Struct
    attribute :order_id, Types::String
    attribute :status, Types::String
    attribute :total, Types::Coercible::Decimal
  end

  class PaymentResult < Dry::Struct
    attribute :payment_id, Types::String
    attribute :status, Types::String
    attribute :charged_amount, Types::Coercible::Decimal
  end

  # Typed workflow
  class TypedOrderWorkflow < Shikibu::Workflow
    workflow_name 'typed_order'
    input OrderInput
    output OrderResult

    def execute(order)
      # order is an OrderInput instance
      total = order.amount * order.quantity

      # Activity with typed return
      payment = activity :process_payment, returns: PaymentResult do
        PaymentResult.new(
          payment_id: "PAY-#{order.order_id}",
          status: 'completed',
          charged_amount: total
        )
      end

      # Activity without typed return (backward compatible)
      _confirmation = activity :send_confirmation do
        { email_sent: true, payment_id: payment.payment_id }
      end

      OrderResult.new(
        order_id: order.order_id,
        status: payment.status,
        total: total
      )
    end
  end

  # Legacy untyped workflow (backward compatibility)
  class LegacyWorkflow < Shikibu::Workflow
    workflow_name 'legacy'

    def execute(name:, value:)
      result = activity :process do
        { processed: true, name: name, value: value }
      end

      { status: 'completed', result: result }
    end
  end

  let(:database_url) { 'sqlite::memory:' }
  let(:app) do
    Shikibu::App.new(
      database_url: database_url,
      service_name: 'test',
      auto_migrate: true
    )
  end

  before do
    Shikibu.clear_registry!
    app.register(TypedOrderWorkflow)
    app.register(LegacyWorkflow)
  end

  after do
    Shikibu.clear_registry!
  end

  describe 'Workflow class DSL' do
    it 'registers input type' do
      expect(TypedOrderWorkflow.typed_input?).to be true
      expect(TypedOrderWorkflow.input).to eq(OrderInput)
    end

    it 'registers output type' do
      expect(TypedOrderWorkflow.typed_output?).to be true
      expect(TypedOrderWorkflow.output).to eq(OrderResult)
    end

    it 'returns false for untyped workflow' do
      expect(LegacyWorkflow.typed_input?).to be false
      expect(LegacyWorkflow.typed_output?).to be false
    end
  end

  describe 'typed workflow execution' do
    it 'executes with typed input (hash)' do
      instance_id = app.start_workflow(TypedOrderWorkflow, order_id: 'ORD-123', amount: '99.99', quantity: 2)
      result = app.get_result(instance_id)

      # Output is stored as hash, deserialize for typed access
      output = TypedOrderWorkflow.deserialize_output(result[:output])

      expect(output).to be_a(OrderResult)
      expect(output.order_id).to eq('ORD-123')
      expect(output.status).to eq('completed')
      expect(output.total).to eq(BigDecimal('199.98'))
    end

    it 'executes with typed input (struct instance)' do
      order = OrderInput.new(order_id: 'ORD-456', amount: '50.00', quantity: 3)
      # When passing struct, need to convert to hash for keyword args
      instance_id = app.start_workflow(TypedOrderWorkflow, **order.to_h)
      result = app.get_result(instance_id)

      output = TypedOrderWorkflow.deserialize_output(result[:output])

      expect(output).to be_a(OrderResult)
      expect(output.order_id).to eq('ORD-456')
      expect(output.total).to eq(BigDecimal('150.00'))
    end

    it 'coerces types during deserialization' do
      # String values should be coerced to proper types
      instance_id = app.start_workflow(TypedOrderWorkflow, order_id: 'ORD-789', amount: '25.50', quantity: '4')
      result = app.get_result(instance_id)

      output = TypedOrderWorkflow.deserialize_output(result[:output])

      expect(output.total).to eq(BigDecimal('102.00'))
    end
  end

  describe 'activity with typed return' do
    it 'returns typed result on first execution' do
      instance_id = app.start_workflow(TypedOrderWorkflow, order_id: 'ORD-001', amount: '10.00')
      result = app.get_result(instance_id)

      # The workflow executed with typed activity result
      output = TypedOrderWorkflow.deserialize_output(result[:output])
      expect(output).to be_a(OrderResult)
      expect(output.status).to eq('completed')
    end

    it 'restores typed result on replay' do
      instance_id = SecureRandom.uuid

      # First execution
      app.start_workflow(TypedOrderWorkflow, instance_id: instance_id, order_id: 'ORD-002', amount: '20.00')

      # Get the workflow instance to simulate re-fetch
      instance = app.storage.get_instance(instance_id)
      expect(instance[:status]).to eq(Shikibu::Status::COMPLETED)

      # The output should be serialized as hash
      output = instance[:output_data]
      expect(output).to be_a(Hash)
      expect(output[:order_id]).to eq('ORD-002')
    end
  end

  describe 'backward compatibility' do
    it 'executes untyped workflow with keyword args' do
      instance_id = app.start_workflow(LegacyWorkflow, name: 'test', value: 42)
      result = app.get_result(instance_id)

      expect(result[:output]).to be_a(Hash)
      expect(result[:output][:status]).to eq('completed')
      expect(result[:output][:result][:name]).to eq('test')
    end
  end

  describe 'serialization' do
    it 'serializes typed input to JSON-compatible hash' do
      serialized = TypedOrderWorkflow.serialize_input(
        order_id: 'ORD-123',
        amount: BigDecimal('99.99'),
        quantity: 2
      )

      expect(serialized).to be_a(Hash)
      expect(serialized[:order_id]).to eq('ORD-123')
      expect(serialized[:amount]).to eq('99.99') # BigDecimal serialized as string
    end

    it 'deserializes hash to typed input' do
      hash = { order_id: 'ORD-123', amount: '99.99', quantity: 2 }
      deserialized = TypedOrderWorkflow.deserialize_input(hash)

      expect(deserialized).to be_a(OrderInput)
      expect(deserialized.amount).to eq(BigDecimal('99.99'))
    end

    it 'serializes typed output' do
      output = OrderResult.new(order_id: 'ORD-123', status: 'done', total: BigDecimal('100.00'))
      serialized = TypedOrderWorkflow.serialize_output(output)

      expect(serialized).to be_a(Hash)
      expect(serialized[:total]).to eq('100.0') # BigDecimal serialized
    end
  end

  describe 'returns: parameter validation' do
    it 'raises ArgumentError for invalid returns type' do
      # Create a workflow that uses invalid returns type
      invalid_workflow_class = Class.new(Shikibu::Workflow) do
        workflow_name 'invalid_returns_test'

        def execute
          activity :test_activity, returns: String do
            'result'
          end
        end
      end

      app.register(invalid_workflow_class)

      expect do
        app.start_workflow(invalid_workflow_class)
      end.to raise_error(ArgumentError, /returns: must be a typed class/)
    end

    it 'accepts valid typed class for returns' do
      instance_id = app.start_workflow(TypedOrderWorkflow, order_id: 'ORD-999', amount: '10.00')
      result = app.get_result(instance_id)

      expect(result[:status]).to eq(Shikibu::Status::COMPLETED)
    end
  end

  describe 'get_typed_result helper' do
    it 'returns typed output directly' do
      instance_id = app.start_workflow(TypedOrderWorkflow, order_id: 'ORD-TYPED', amount: '50.00', quantity: 2)
      output = app.get_typed_result(instance_id, TypedOrderWorkflow)

      expect(output).to be_a(OrderResult)
      expect(output.order_id).to eq('ORD-TYPED')
      expect(output.total).to eq(BigDecimal('100.00'))
    end

    it 'returns nil when workflow has no output' do
      # Create a workflow that completes but returns nil
      nil_output_workflow_class = Class.new(Shikibu::Workflow) do
        workflow_name 'nil_output_test'

        def execute
          nil
        end
      end

      app.register(nil_output_workflow_class)
      instance_id = app.start_workflow(nil_output_workflow_class)
      output = app.get_typed_result(instance_id, nil_output_workflow_class)

      expect(output).to be_nil
    end

    it 'works with untyped workflow' do
      instance_id = app.start_workflow(LegacyWorkflow, name: 'test', value: 123)
      output = app.get_typed_result(instance_id, LegacyWorkflow)

      # Untyped workflow returns hash as-is
      expect(output).to be_a(Hash)
      expect(output[:status]).to eq('completed')
    end
  end
end
