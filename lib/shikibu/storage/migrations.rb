# frozen_string_literal: true

require 'sequel'

module Shikibu
  module Storage
    # Handles database schema migrations from shared durax-io/schema
    class Migrations
      SCHEMA_PATH = File.expand_path('../../../schema/db/migrations', __dir__)

      class << self
        # Apply migrations to the database
        # @param db [Sequel::Database] The database connection
        def apply(db)
          db_type = detect_db_type(db)
          migration_dir = File.join(SCHEMA_PATH, db_type)

          unless File.directory?(migration_dir)
            raise Error, "Migration directory not found: #{migration_dir}"
          end

          # Get sorted migration files
          migration_files = Dir.glob(File.join(migration_dir, '*.sql')).sort

          migration_files.each do |file|
            apply_migration(db, file)
          end
        end

        private

        def detect_db_type(db)
          case db.database_type
          when :postgres then 'postgresql'
          when :mysql, :mysql2 then 'mysql'
          else 'sqlite'
          end
        end

        def apply_migration(db, file)
          sql = File.read(file)

          # Extract migrate:up section
          up_sql = extract_up_section(sql)
          return if up_sql.nil? || up_sql.strip.empty?

          # Execute each statement
          statements = split_statements(up_sql)
          statements.each do |statement|
            next if statement.strip.empty?

            begin
              db.run(statement)
            rescue Sequel::DatabaseError => e
              # Ignore "table already exists" errors for idempotent migrations
              raise unless e.message.include?('already exists') ||
                           e.message.include?('duplicate')
            end
          end
        end

        def extract_up_section(sql)
          # Split by "-- migrate:down" and take the first part
          parts = sql.split(/--\s*migrate:down/i)
          up_section = parts.first

          # Remove "-- migrate:up" marker
          up_section&.sub(/--\s*migrate:up/i, '')
        end

        def split_statements(sql)
          # Split by semicolon, but be careful with strings
          # Simple approach: split by ; at end of line
          sql.split(/;\s*$/).map(&:strip).reject(&:empty?)
        end
      end
    end
  end
end
