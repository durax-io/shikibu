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
      if db.database_type == :postgres
        db.run("DROP DATABASE IF EXISTS #{name} WITH (FORCE)")
      else
        close_connections(db, name)
        db.run("DROP DATABASE IF EXISTS #{name}")
      end
      db.run("CREATE DATABASE #{name}")
    end
  end

  # MySQL keeps the connections to a dropped database open, and an earlier
  # example's connections would pile up to max_connections (PostgreSQL's
  # FORCE closes them). A connection idle in a transaction would also block
  # the DROP on its metadata locks.
  def self.close_connections(db, name)
    ids = db.fetch('SELECT id FROM information_schema.processlist WHERE db = ? AND id <> CONNECTION_ID()', name)
            .map { |row| row[:id] }
    ids.each do |id|
      db.run("KILL #{Integer(id)}")
    rescue Sequel::DatabaseError
      nil # it ended meanwhile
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
