# frozen_string_literal: true

RSpec.describe Shikibu::RetryPolicy do
  describe '#retryable?' do
    let(:policy) { described_class.new }

    it 'returns true for standard errors' do
      expect(policy.retryable?(StandardError.new)).to be true
    end

    it 'returns false for TerminalError' do
      expect(policy.retryable?(Shikibu::TerminalError.new('test'))).to be false
    end

    context 'with custom non_retryable_errors' do
      let(:policy) { described_class.new(non_retryable_errors: [ArgumentError]) }

      it 'returns false for specified errors' do
        expect(policy.retryable?(ArgumentError.new)).to be false
      end

      it 'returns true for other errors' do
        expect(policy.retryable?(RuntimeError.new)).to be true
      end
    end
  end

  describe '#should_retry?' do
    context 'with max_attempts' do
      let(:policy) { described_class.new(max_attempts: 3) }

      it 'returns true when under limit' do
        expect(policy.should_retry?(1)).to be true
        expect(policy.should_retry?(2)).to be true
      end

      it 'returns false when at or over limit' do
        expect(policy.should_retry?(3)).to be false
        expect(policy.should_retry?(4)).to be false
      end
    end

    context 'with max_duration' do
      let(:policy) { described_class.new(max_attempts: nil, max_duration: 10.0) }

      it 'returns true when within duration' do
        started_at = Time.now
        expect(policy.should_retry?(100, started_at)).to be true
      end

      it 'returns false when exceeded duration' do
        started_at = Time.now - 15
        expect(policy.should_retry?(1, started_at)).to be false
      end
    end
  end

  describe '#delay_for' do
    let(:policy) do
      described_class.new(
        base_delay: 1.0,
        backoff_coefficient: 2.0,
        max_delay: 10.0
      )
    end

    it 'calculates exponential backoff' do
      expect(policy.delay_for(1)).to eq(1.0)
      expect(policy.delay_for(2)).to eq(2.0)
      expect(policy.delay_for(3)).to eq(4.0)
      expect(policy.delay_for(4)).to eq(8.0)
    end

    it 'caps at max_delay' do
      expect(policy.delay_for(5)).to eq(10.0) # Would be 16 but capped
      expect(policy.delay_for(10)).to eq(10.0)
    end
  end

  describe '.default' do
    it 'returns a policy with sensible defaults' do
      policy = described_class.default
      expect(policy.max_attempts).to eq(5)
      expect(policy.base_delay).to eq(1.0)
    end
  end

  describe '.none' do
    it 'returns a policy with single attempt' do
      policy = described_class.none
      expect(policy.max_attempts).to eq(1)
    end
  end
end
