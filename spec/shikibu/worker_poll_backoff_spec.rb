# frozen_string_literal: true

require 'spec_helper'

RSpec.describe 'workflow resumption poll backoff' do
  describe '.resume_backoff' do
    it 'uses the default ceiling of 32 times the base, capped at 60 seconds' do
      expect(Shikibu::Worker.resume_backoff(1, nil, 5)).to eq(32)
      expect(Shikibu::Worker.resume_backoff(3, nil, 5)).to eq(60)
      expect(Shikibu::Worker.resume_backoff(3, 0, 5)).to eq(60)
      expect(Shikibu::Worker.resume_backoff(3, -1, 5)).to eq(60)
    end

    it 'uses a custom ceiling' do
      expect(Shikibu::Worker.resume_backoff(1, 10, 5)).to eq(10)
      expect(Shikibu::Worker.resume_backoff(2, 6, 3)).to eq(6)
    end

    it 'doubles up to a custom ceiling above the default one' do
      expect(Shikibu::Worker.resume_backoff(1, 120, 6)).to eq(64)
      expect(Shikibu::Worker.resume_backoff(1, 120, 7)).to eq(120)
      expect(Shikibu::Worker.resume_backoff(1, 120, 10_000)).to eq(120)
      expect(Shikibu::Worker.resume_backoff(1, nil, 10_000)).to eq(32)
    end

    it 'treats a ceiling below the base interval as the base interval' do
      expect(Shikibu::Worker.resume_backoff(4, 2, 0)).to eq(4)
      expect(Shikibu::Worker.resume_backoff(4, 2, 5)).to eq(4)
    end

    it 'returns the base interval when there have been no empty polls' do
      expect(Shikibu::Worker.resume_backoff(3, nil, 0)).to eq(3)
      expect(Shikibu::Worker.resume_backoff(3, 2, 0)).to eq(3)
    end
  end

  describe 'configuration and jitter' do
    it 'exposes max_workflow_poll_interval on the app' do
      default_app = Shikibu::App.new(database_url: 'sqlite::memory:', service_name: 'backoff-default')
      custom_app = Shikibu::App.new(database_url: 'sqlite::memory:', service_name: 'backoff-custom',
                                    max_workflow_poll_interval: 7)

      expect(default_app.max_workflow_poll_interval).to be_nil
      expect(custom_app.max_workflow_poll_interval).to eq(7)
    ensure
      default_app&.storage&.close
      custom_app&.storage&.close
    end

    it 'adds at most 30 percent of the base interval as jitter above the ceiling' do
      app = Shikibu::App.new(database_url: 'sqlite::memory:', service_name: 'backoff-jitter',
                             workflow_poll_interval: 2, max_workflow_poll_interval: 5)
      worker = Shikibu::Worker.new(app)

      100.times do
        backoff = worker.send(:calculate_backoff, 10)
        expect(backoff).to be >= 5
        expect(backoff).to be < 5.6
      end
    ensure
      app&.storage&.close
    end
  end
end
