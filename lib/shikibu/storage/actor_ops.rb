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

      def capability_grants?(kind, target)
        @db[:actor_capabilities].where(kind: kind, target: target).any?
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

      # Return FS objects (path/owner/version — no data) under prefix,
      # ordered by path. LIKE metachars in prefix are matched literally.
      def fs_list(prefix)
        escaped = prefix.gsub(/[\\%_]/) { |c| "\\#{c}" }
        @db[:actor_fs].where(Sequel.like(:path, "#{escaped}%", '\\'))
                      .select(:path, :owner, :version).order(:path).all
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

      # Insert a new open task on a channel + "task_posted" notice on
      # the channel's task-event stream ({channel}:tasks).
      def post_task(task_id:, channel:, data:)
        @db[:actor_tasks].insert(
          id: task_id, channel: channel, data: data, state: 'open',
          created_at: current_timestamp, updated_at: current_timestamp
        )
        publish_message(channel: "#{channel}:tasks",
                        data: { type: 'task_posted', task_id: task_id, channel: channel })
      end

      # Return the task by ID, or nil.
      def get_task(task_id)
        @db[:actor_tasks].where(id: task_id).first
      end

      # Orphan reclaim: 'claimed' rows older than max_age_seconds were
      # abandoned by a crashed claimant — return them to 'open' so another
      # worker can pick them up. Returns the reclaimed count.
      def reclaim_stale_tasks(max_age_seconds: 300)
        @db[:actor_tasks]
          .where(state: 'claimed')
          .where { claimed_at < Time.now.utc - max_age_seconds }
          .update(state: 'open', claimed_by: nil, claimed_at: nil,
                  updated_at: current_timestamp)
      end

      # Atomically claim the oldest open task on channel for claimant.
      # Returns the task row or nil when no open task exists.
      def claim_task(channel, claimant)
        3.times do
          candidate = @db[:actor_tasks].where(channel: channel, state: 'open')
                                       .order(:created_at).limit(1).first
          return nil if candidate.nil?

          n = @db[:actor_tasks].where(id: candidate[:id], state: 'open')
                               .update(state: 'claimed', claimed_by: claimant,
                                       claimed_at: current_timestamp,
                                       attempts: Sequel[:attempts] + 1,
                                       updated_at: current_timestamp)
          next if n.zero? # lost the race to another claimant — retry

          publish_message(channel: "#{channel}:tasks",
                          data: { type: 'task_claimed', task_id: candidate[:id],
                                  claimed_by: claimant })
          return @db[:actor_tasks].where(id: candidate[:id]).first
        end
        nil
      end

      # Mark a claimed task done/failed. Only the claimant may transition —
      # raises TaskConflictError otherwise.
      def complete_task(task_id:, claimant:, result: nil, failed: false)
        n = @db[:actor_tasks]
            .where(id: task_id, claimed_by: claimant, state: 'claimed')
            .update(state: failed ? 'failed' : 'done', result: result,
                    updated_at: current_timestamp)
        raise TaskConflictError, "actor_tasks conflict: #{task_id}" if n.zero?

        state = failed ? 'failed' : 'done'
        channel = @db[:actor_tasks].where(id: task_id).get(:channel)
        publish_message(channel: "#{channel}:tasks",
                        data: { type: 'task_state', task_id: task_id, state: state })
      end

      # Return tasks on channel filtered by state (nil = all).
      def list_tasks(channel, state = nil)
        ds = @db[:actor_tasks].where(channel: channel).order(:created_at)
        ds = ds.where(state: state) if state
        ds.all
      end

      # Return messages on channel published after the message_id cursor
      # (nil reads all, oldest first).
      def channel_messages_since(channel, message_id = nil)
        ds = @db[:channel_messages].where(channel: channel).order(:id)
        if message_id
          cursor_id = @db[:channel_messages].where(message_id: message_id)
                                            .get(:id)
          ds = ds.where { id > (cursor_id || 0) } if cursor_id
        end
        ds.all
      end
    end
  end
end
