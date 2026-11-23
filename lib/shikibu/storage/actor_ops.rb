# frozen_string_literal: true

module Shikibu
  module Storage
    # Actor name registry + monitors (Erlang register/whereis/monitor).
    # Mixed into SequelStorage — shares @db and helpers.
    module ActorOps
      # Bind a unique actor name to an instance. Raises on name conflict.
      def register_actor_name(name, instance_id, framework: FRAMEWORK)
        @db[:actor_names].insert(
          name: name, instance_id: instance_id, framework: framework,
          created_at: current_timestamp
        )
      end

      # Remove an actor name binding (idempotent).
      def unregister_actor_name(name)
        @db[:actor_names].where(name: name).delete
      end

      # Resolve an actor name to an instance ID (nil if unbound).
      def whereis_actor(name)
        row = @db[:actor_names].where(name: name).first
        row && row[:instance_id]
      end

      # Register that watcher is notified on channel when target terminates.
      def monitor_actor(watcher_instance_id, target_instance_id, channel)
        if @db.database_type == :postgres
          @db[:actor_monitors].insert_conflict(
            target: %i[watcher_instance_id target_instance_id]
          ).insert(
            watcher_instance_id: watcher_instance_id,
            target_instance_id: target_instance_id,
            channel: channel, created_at: current_timestamp
          )
        else
          # MySQL and SQLite both accept Sequel's insert_ignore
          @db[:actor_monitors].insert_ignore.insert(
            watcher_instance_id: watcher_instance_id,
            target_instance_id: target_instance_id,
            channel: channel, created_at: current_timestamp
          )
        end
      end

      # Remove a monitor registration (idempotent).
      def unmonitor_actor(watcher_instance_id, target_instance_id)
        @db[:actor_monitors]
          .where(watcher_instance_id: watcher_instance_id, target_instance_id: target_instance_id)
          .delete
      end

      # Publish DOWN messages for monitored actors already in a terminal
      # status, then remove their monitor rows and free their names — all in
      # one transaction (leader sweep, safe to run repeatedly).
      # Returns the number of notifications emitted.
      def emit_actor_down_for_terminated
        @db.transaction do
          rows = @db[:actor_monitors]
                 .join(:workflow_instances, instance_id: :target_instance_id)
                 .where(status: %w[completed failed cancelled recurred])
                 .select(
                   Sequel[:actor_monitors][:id].as(:id),
                   Sequel[:actor_monitors][:target_instance_id].as(:target_instance_id),
                   Sequel[:actor_monitors][:channel].as(:channel),
                   Sequel[:workflow_instances][:status].as(:status)
                 ).all
          return 0 if rows.empty?

          now = current_timestamp
          rows.each do |m|
            payload = JSON.generate('type' => 'DOWN', 'actor' => m[:target_instance_id],
                                    'status' => m[:status])
            @db[:channel_messages].insert(
              channel: m[:channel], message_id: SecureRandom.uuid,
              data_type: 'json', data: payload, published_at: now
            )
            @db[:actor_monitors].where(id: m[:id]).delete
          end
          targets = rows.map { |m| m[:target_instance_id] }.uniq
          @db[:actor_names].where(instance_id: targets).delete
          rows.size
        end
      end
    end
  end
end
