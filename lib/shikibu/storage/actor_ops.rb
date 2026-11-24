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

      # Persist a capability grant (secret stored only as a hash).
      def grant_capability(capability_id:, kind:, target:, secret_hash:, granted_by: nil, expires_at: nil)
        @db[:actor_capabilities].insert(
          id: capability_id, kind: kind, target: target,
          secret_hash: secret_hash, granted_by: granted_by,
          expires_at: expires_at, created_at: current_timestamp
        )
      end

      # Remove a capability grant by ID (idempotent).
      def revoke_capability(capability_id)
        @db[:actor_capabilities].where(id: capability_id).delete
      end

      # True if a non-expired grant exists for (kind, target, secret_hash).

      # Store data under its content hash (idempotent CAS write).
      def put_blob(hash, data, created_by: nil)
        if @db.database_type == :postgres
          @db[:payload_blobs].insert_conflict(target: :hash).insert(
            hash: hash, data: Sequel.blob(data), size_bytes: data.bytesize,
            created_by: created_by, created_at: current_timestamp
          )
        else
          @db[:payload_blobs].insert_ignore.insert(
            hash: hash, data: Sequel.blob(data), size_bytes: data.bytesize,
            created_by: created_by, created_at: current_timestamp
          )
        end
      end

      # Return the blob for hash (nil if absent).
      def get_blob(hash)
        row = @db[:payload_blobs].where(hash: hash).first
        row && row[:data]
      end

      def check_capability(kind, target, secret_hash)
        row = @db[:actor_capabilities]
              .where(kind: kind, target: target, secret_hash: secret_hash)
              .first
        return false unless row

        exp = row[:expires_at]
        if exp.is_a?(String)
          # Naive timestamps are stored in UTC; parse them as such, not
          # as local time.
          exp = Time.parse("#{exp} UTC").utc
        end
        exp.nil? || exp > Time.now.utc
      end

      # Return FS object at path ({data:, version:, owner:}) or nil.
      def fs_get(path)
        @db[:actor_fs].where(path: path).first
      end

      # CAS write: expected 0 = create, >0 = update iff version matches.
      # Raises FSConflictError on mismatch.
      def fs_put(path, data, owner, expected_version)
        n = if expected_version.zero?
              begin
                @db[:actor_fs].insert(
                  path: path, owner: owner, data: Sequel.blob(data), version: 1,
                  created_at: current_timestamp, updated_at: current_timestamp
                )
              rescue Sequel::UniqueConstraintViolation
                0
              end
            else
              @db[:actor_fs].where(path: path, version: expected_version)
                            .update(data: Sequel.blob(data), owner: owner,
                                    version: Sequel[:version] + 1, updated_at: current_timestamp)
            end
        raise FSConflictError, "actor_fs version conflict: #{path}" if n.zero?
      end

      # Delete path (expected 0 = unconditional, >0 = version-checked).
      def fs_delete(path, expected_version)
        return @db[:actor_fs].where(path: path).delete if expected_version.zero?

        n = @db[:actor_fs].where(path: path, version: expected_version).delete
        raise FSConflictError, "actor_fs version conflict: #{path}" if n.zero?
      end

      # Return blob metadata ({size_bytes:, created_by:, created_at:}) or nil.
      def get_blob_info(hash)
        @db[:payload_blobs].where(hash: hash)
                           .select(:size_bytes, :created_by, :created_at).first
      end

      # Remove expired capability grants (leader sweep). Returns count.
      def delete_expired_capabilities
        @db[:actor_capabilities]
          .exclude(expires_at: nil)
          .where { expires_at <= Time.now.utc }
          .delete
      end
    end
  end
end
