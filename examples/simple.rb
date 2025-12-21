# frozen_string_literal: true

# Example: Simple Workflow
#
# This example shows:
# - Basic workflow and activity definitions
# - Sequential activity execution
# - Activity results
#
# Run with:
#   ruby examples/simple.rb

require_relative '../lib/shikibu'

# Simulated services
module GreetingService
  GREETINGS = {
    'en' => 'Hello',
    'ja' => 'こんにちは',
    'es' => 'Hola',
    'fr' => 'Bonjour',
    'de' => 'Hallo'
  }.freeze

  def self.get_greeting(language)
    puts "  [GreetingService] Getting greeting for: #{language}"
    GREETINGS[language] || 'Hello'
  end

  def self.format_message(greeting, name)
    puts "  [GreetingService] Formatting message for: #{name}"
    "#{greeting}, #{name}!"
  end
end

# Define a simple greeting workflow
class GreetingWorkflow < Shikibu::Workflow
  workflow_name 'greeting_workflow'

  def execute(name:, language: 'en')
    puts "[Workflow] Starting greeting workflow for: #{name}"

    # Step 1: Get the greeting based on language
    greeting = activity :get_greeting do
      GreetingService.get_greeting(language)
    end

    # Step 2: Format the message with the name
    message = activity :format_message do
      GreetingService.format_message(greeting, name)
    end

    puts "[Workflow] Completed: #{message}"

    {
      message: message,
      timestamp: Time.now.iso8601
    }
  end
end

# Configure Shikibu
Shikibu.configure do |config|
  config.database_url = 'sqlite://examples/simple.db'
  config.auto_migrate = true
  config.service_name = 'simple-demo'
end

# Run the example
puts '=' * 60
puts 'Simple Workflow Example'
puts '=' * 60

# Run workflows with different languages
[
  { name: 'Alice', language: 'en' },
  { name: 'Taro', language: 'ja' },
  { name: 'Carlos', language: 'es' }
].each do |input|
  puts "\n--- Starting workflow for #{input[:name]} (#{input[:language]}) ---"

  instance_id = Shikibu.run(GreetingWorkflow, **input)
  puts "Instance ID: #{instance_id}"

  result = Shikibu.result(instance_id)
  puts "Result: #{result[:output][:message]}"
end

puts "\n" + '=' * 60
puts 'All workflows completed!'
puts '=' * 60
