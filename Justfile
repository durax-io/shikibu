# Shikibu - Development Commands
# Run `just` to see available commands

# Default recipe - show available commands
default:
    @just --list

# Install dependencies
install:
    bundle install

# Run tests
test:
    bundle exec rspec

# Run specific test file
test-file FILE:
    bundle exec rspec {{FILE}} -f d

# Run integration tests (requires Docker for testcontainers)
test-integration:
    RUN_INTEGRATION_TESTS=1 bundle exec rspec --tag integration

# Run PostgreSQL integration tests only
test-pg:
    RUN_INTEGRATION_TESTS=1 bundle exec rspec spec/integration/postgresql_spec.rb

# Run MySQL integration tests only
test-mysql:
    RUN_INTEGRATION_TESTS=1 bundle exec rspec spec/integration/mysql_spec.rb

# Lint code with RuboCop
lint:
    bundle exec rubocop

# Auto-fix lint issues
fix:
    bundle exec rubocop -a

# Run all checks (lint + test)
check: lint test

# Clean build artifacts and caches
clean:
    rm -rf .bundle/cache
    rm -rf tmp/*
    rm -rf .ruby-lsp
    rm -rf .cache
    rm -f *.db
