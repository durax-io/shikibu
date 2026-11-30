# frozen_string_literal: true

require_relative 'lib/shikibu/version'

Gem::Specification.new do |spec|
  spec.name = 'shikibu'
  spec.version = Shikibu::VERSION
  spec.authors = ['Yasushi Itoh']

  spec.summary = 'CloudEvents-native Durable Execution framework for Ruby'
  spec.description = 'Shikibu is a Ruby port of Edda, providing deterministic replay, ' \
                     'saga pattern, and channel-based messaging for durable workflows.'
  spec.homepage = 'https://github.com/durax-io/shikibu'
  spec.license = 'MIT'
  spec.required_ruby_version = '>= 3.3.0'

  spec.metadata['homepage_uri'] = spec.homepage
  spec.metadata['source_code_uri'] = spec.homepage
  spec.metadata['changelog_uri'] = "#{spec.homepage}/blob/main/CHANGELOG.md"
  spec.metadata['rubygems_mfa_required'] = 'true'

  git_files = `git ls-files -z`.split("\x0").select do |f|
    f.start_with?('lib/') || %w[LICENSE README.md CHANGELOG.md].include?(f)
  end
  schema_files = Dir['schema/**/*'].select { |f| File.file?(f) }
  spec.files = git_files + schema_files
  spec.require_paths = ['lib']

  # Runtime dependencies
  spec.add_dependency 'concurrent-ruby', '~> 1.3'
  spec.add_dependency 'connection_pool', '~> 2.4'
  spec.add_dependency 'rack', '~> 3.1'
  spec.add_dependency 'sequel', '~> 5.0'
  spec.add_dependency 'sqlite3', '~> 2.0'
  spec.add_dependency 'tzinfo', '~> 2.0'

  # Development dependencies
  spec.add_development_dependency 'dry-struct', '~> 1.6'
  spec.add_development_dependency 'mysql2', '~> 0.5'
  spec.add_development_dependency 'pg', '~> 1.5'
  spec.add_development_dependency 'rake', '~> 13.0'
  spec.add_development_dependency 'rspec', '~> 3.13'
  spec.add_development_dependency 'rubocop', '~> 1.68'
  spec.add_development_dependency 'testcontainers', '~> 0.1'
end
