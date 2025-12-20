# frozen_string_literal: true

RSpec.describe Shikibu do
  it 'has a version number' do
    expect(Shikibu::VERSION).not_to be_nil
  end

  describe '.workflow_registry' do
    before { Shikibu.clear_registry! }

    it 'returns empty hash by default' do
      expect(Shikibu.workflow_registry).to eq({})
    end
  end
end
