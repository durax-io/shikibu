# frozen_string_literal: true

# Runs the unit specs against PostgreSQL or MySQL instead of SQLite:
#
#   SHIKIBU_TEST_URL=postgres://user:pass@127.0.0.1:5432/shikibu_multidb \
#     bundle exec rspec -r ./spec/support/multidb.rb spec/shikibu
#
# Every SQLite URL a spec opens is re-pointed at SHIKIBU_TEST_URL, and the
# database is dropped and created again before every example.
require_relative '../spec_helper'
require 'sequel'
require 'uri'

MULTIDB_URL = ENV.fetch('SHIKIBU_TEST_URL')

module MultiDBReset
  def self.reset!
    uri = URI.parse(MULTIDB_URL)
    name = uri.path.delete_prefix('/')
    admin = uri.dup
    admin.path = uri.scheme.start_with?('postgres') ? '/postgres' : '/'
    Sequel.connect(admin.to_s) do |db|
      force = db.database_type == :postgres ? ' WITH (FORCE)' : ''
      db.run("DROP DATABASE IF EXISTS #{name}#{force}")
      db.run("CREATE DATABASE #{name}")
    end
  end
end

module TestDatabase
  def self.url = MULTIDB_URL
  def self.cleanup = nil
end

class << Shikibu::Storage::SequelStorage
  alias __multidb_original_new new

  def new(url, *, **)
    __multidb_original_new(url.to_s.start_with?('sqlite') ? MULTIDB_URL : url, *, **)
  end
end

RSpec.configure do |config|
  config.before(:each) { MultiDBReset.reset! }
end
