# frozen_string_literal: true

module Shikibu
  module Storage
    # Actor name registry + monitors (Erlang register/whereis/monitor).
    # Mixed into SequelStorage — shares @db and helpers.
    module ActorOps
      # Bind a unique actor name to an instance. Idempotent for the holder;
      # raises ActorNameTakenError when another instance holds the name. A
      # conflicting insert is skipped, not rescued: on PostgreSQL a unique
      # violation would abort an enclosing transaction.
      def register_actor_name(name, instance_id, framework: FRAMEWORK)
        names = @db[:actor_names]
        names = mysql? ? names.on_duplicate_key_update(name: Sequel[:name]) : names.insert_conflict
        names.insert(
          name: name, instance_id: instance_id, framework: framework,
          created_at: current_timestamp
        )
        holder = whereis_actor(name)
        raise ActorNameTakenError, "actor name '#{name}' is bound to #{holder}" unless holder == instance_id
      end

      # Remove an actor name binding (idempotent).
      def unregister_actor_name(name)
        @db[:actor_names].where(name: name).delete
      end

      # Unbind name only if owner holds it: one conditional DELETE. A name
      # bound to another instance raises NotOwnerError; an unbound name is a
      # no-op.
      def unregister_own_actor_name(name, owner)
        return if @db[:actor_names].where(name: name, instance_id: owner).delete.positive?

        holder = whereis_actor(name)
        raise NotOwnerError, "actor name '#{name}' is bound to #{holder}" if holder
      end

      # Resolve an actor name to an instance ID (nil if unbound).
      def whereis_actor(name)
        row = @db[:actor_names].where(name: name).first
        row && row[:instance_id]
      end

      # Register that watcher is notified on channel when target terminates.
      def monitor_actor(watcher_instance_id, target_instance_id, channel)
        insert_unless_exists(:actor_monitors, %i[watcher_instance_id target_instance_id],
                             watcher_instance_id: watcher_instance_id,
                             target_instance_id: target_instance_id,
                             channel: channel, created_at: current_timestamp)
      end

      # Remove a monitor registration (idempotent).
      def unmonitor_actor(watcher_instance_id, target_instance_id)
        @db[:actor_monitors]
          .where(watcher_instance_id: watcher_instance_id, target_instance_id: target_instance_id)
          .delete
      end

      # Monitors one transaction of the DOWN sweep consumes. Each DOWN takes
      # the insert lock of its channel (ChannelLockOps), and PostgreSQL keeps
      # advisory locks in a shared table of fixed size (max_locks_per_transaction
      # x max_connections, 6400 by default): a sweep of thousands of watchers
      # in one transaction would run out of it, and fail on every sweep after.
      DOWN_SWEEP_BATCH = 100
      # Transactions one sweep runs at most; the next sweep continues
      DOWN_SWEEP_MAX_BATCHES = 100

      # Publish DOWN messages for monitored actors already in a terminal
      # status (recurred is alive) and remove their monitor rows,
      # DOWN_SWEEP_BATCH monitors per transaction, freeing the targets' names
      # in the same transaction; then free the names of every terminated
      # instance, monitored or not (leader sweep, safe to run repeatedly). A
      # monitor row is deleted before its DOWN is published and only the
      # delete that removed it publishes, so overlapping sweeps emit each
      # DOWN exactly once. Returns the number of notifications emitted.
      def emit_actor_down_for_terminated
        emitted = 0
        DOWN_SWEEP_MAX_BATCHES.times do
          messages, full = emit_actor_down_batch
          emitted += messages.length
          break unless full
        end
        # A recurred instance's lineage lives on: its names are not freed
        terminated = @db[:workflow_instances].where(status: %w[completed failed cancelled]).select(:instance_id)
        @db[:actor_names].where(instance_id: terminated).delete
        emitted
      end

      # Emit the DOWNs of one terminated target, immediately after the run
      # that ended it. Returns the inserted message rows (hashes with at
      # least channel and message_id) so the caller can wake their waiters;
      # a target that does not exist or is not terminal answers an empty
      # array. Exactly as in the sweep, only the delete that consumes a
      # monitor row publishes its DOWN.
      def emit_actor_down_for_target(target_instance_id)
        row = @db[:workflow_instances].where(instance_id: target_instance_id).select(:status).first
        return [] unless row && Status::TERMINAL.include?(row[:status])

        messages = []
        loop do
          batch, full = emit_actor_down_batch(target_instance_id)
          messages.concat(batch)
          break unless full
        end
        @db[:actor_names].where(instance_id: target_instance_id).delete
        messages
      end

      # Link monitors whose watcher is terminal and whose target can still
      # be cancelled. watcher_instance_id restricts the query to one ended
      # parent; the empty string scans the backstop set. Ordered by monitor
      # id and bounded (100 by default), as in romancy.
      def list_linked_targets(watcher_instance_id = '', limit: 100)
        dataset = @db[:actor_monitors]
                  .join(:workflow_instances, instance_id: :target_instance_id)
                  .join(Sequel[:workflow_instances].as(:watcher),
                        instance_id: Sequel[:actor_monitors][:watcher_instance_id])
                  .where(Sequel[:watcher][:status] => Status::TERMINAL)
                  .where(Sequel[:workflow_instances][:status] => Status::CANCELLABLE)
                  .where(Sequel.like(Sequel[:actor_monitors][:channel], 'shikibu.link.%'))
                  .order(Sequel[:actor_monitors][:id])
                  .limit(limit)
                  .select(
                    Sequel[:actor_monitors][:watcher_instance_id].as(:watcher_instance_id),
                    Sequel[:actor_monitors][:target_instance_id].as(:target_instance_id)
                  )
        unless watcher_instance_id.empty?
          dataset = dataset.where(Sequel[:actor_monitors][:watcher_instance_id] => watcher_instance_id)
        end
        dataset.all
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

      # Remove a capability grant only if owner issued it (granted_by): one
      # conditional DELETE. A grant issued by another instance raises
      # NotOwnerError; an unknown ID is a no-op.
      def revoke_own_capability(capability_id, owner)
        return if @db[:actor_capabilities].where(id: capability_id, granted_by: owner).delete.positive?

        row = @db[:actor_capabilities].where(id: capability_id).first
        raise NotOwnerError, "capability #{capability_id} was issued by #{row[:granted_by]}" if row
      end

      # Store data under its content hash (idempotent CAS write).
      def put_blob(hash, data, created_by: nil)
        insert_unless_exists(:payload_blobs, :hash,
                             hash: hash, data: Sequel.blob(data), size_bytes: data.bytesize,
                             created_by: created_by, created_at: current_timestamp)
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
                # Savepoint: a create conflict must not abort the enclosing
                # activity transaction (PostgreSQL). The insert's return value
                # is adapter-specific (PG: the path), so count it explicitly.
                @db.transaction(savepoint: true) do
                  @db[:actor_fs].insert(
                    path: path, owner: owner, data: Sequel.blob(data), version: 1,
                    created_at: current_timestamp, updated_at: current_timestamp
                  )
                end
                1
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
        # Backslash is the LIKE escape on every dialect (Sequel adds
        # ESCAPE '\' where it is not the default).
        @db[:actor_fs].where(Sequel.like(:path, "#{escaped}%"))
                      .select(:path, :owner, :version).order(:path).all
      end

      # Return blob metadata ({size_bytes:, created_by:, created_at:}) or nil.
      def get_blob_info(hash)
        @db[:payload_blobs].where(hash: hash)
                           .select(:size_bytes, :created_by, :created_at).first
      end

      # Remove expired capability grants (leader sweep), except that the
      # newest grant of a (kind, target) stays unless another grant that is
      # unexpired or newer (created_at, then id) remains: an expired grant
      # still seals its channel, only a revoke re-opens it. The doomed ids
      # go through a derived table because MySQL cannot read the DELETE's
      # target table in a subquery (error 1093). Returns count.
      def delete_expired_capabilities
        now = Time.now.utc
        grant = Sequel[:actor_capabilities]
        other = Sequel[:other]
        supersedes = Sequel.|(
          Sequel.expr(other[:expires_at] => nil), other[:expires_at] > now,
          other[:created_at] > grant[:created_at],
          Sequel.&(Sequel.expr(other[:created_at] => grant[:created_at]), other[:id] > grant[:id])
        )
        siblings = @db[Sequel[:actor_capabilities].as(:other)]
                   .where(other[:kind] => grant[:kind], other[:target] => grant[:target])
                   .where(supersedes)
        doomed = @db[:actor_capabilities].exclude(expires_at: nil).where { expires_at <= now }
                                         .where(siblings.exists).select(:id)
        @db[:actor_capabilities].where(id: @db.from(doomed.as(:doomed)).select(:id)).delete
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

      # Atomically claim the oldest open task on channel for claimant, in
      # (created_at, id) order. Returns the task row, or nil when no open task
      # can be claimed now; on PostgreSQL and MySQL, open tasks whose rows are
      # held by claims still in progress are skipped.
      #
      # The pick, the conditional update and the task_claimed notice are one
      # transaction. A caller's transaction (a workflow step's, for instance)
      # is joined, so on PostgreSQL and MySQL the pick's FOR UPDATE SKIP LOCKED
      # row lock holds until that transaction commits; without one the claim
      # commits a transaction of its own (immediate on SQLite: it reads, then
      # writes). A 0-row update means another claim committed the candidate
      # first, so the pick runs again until it either claims a task or finds
      # none.
      def claim_task(channel, claimant)
        loop do
          outcome, task = immediate_transaction do
            dataset = @db[:actor_tasks].where(channel: channel, state: 'open')
                                       .order(:created_at, :id).limit(1)
            dataset = dataset.for_update.skip_locked if supports_skip_locked?
            candidate = dataset.first

            if candidate.nil?
              [:empty, nil]
            else
              n = @db[:actor_tasks].where(id: candidate[:id], state: 'open')
                                   .update(state: 'claimed', claimed_by: claimant,
                                           claimed_at: current_timestamp,
                                           attempts: Sequel[:attempts] + 1,
                                           updated_at: current_timestamp)
              if n.zero?
                [:lost, nil]
              else
                publish_message(channel: "#{channel}:tasks",
                                data: { type: 'task_claimed', task_id: candidate[:id],
                                        claimed_by: claimant })
                [:claimed, @db[:actor_tasks].where(id: candidate[:id]).first]
              end
            end
          end
          return nil if outcome == :empty
          return task if outcome == :claimed
        end
      end

      # Mark a claimed task done/failed. Only the claimant may transition —
      # raises TaskConflictError otherwise. Settling it again into the same
      # state (same claimant) is an idempotent no-op.
      def complete_task(task_id:, claimant:, result: nil, failed: false)
        state = failed ? 'failed' : 'done'
        n = @db[:actor_tasks]
            .where(id: task_id, claimed_by: claimant, state: 'claimed')
            .update(state: state, result: result,
                    updated_at: current_timestamp)
        if n.zero?
          current = @db[:actor_tasks].where(id: task_id).first
          raise TaskNotFoundError, "actor_tasks: no task #{task_id}" if current.nil?
          return nil if current[:claimed_by] == claimant && current[:state] == state

          raise TaskConflictError, "actor_tasks conflict: #{task_id}"
        end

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
      # (nil or "" reads all, oldest first). A cursor that is not a message
      # of this channel raises CursorNotFoundError.
      def channel_messages_since(channel, message_id = nil)
        ds = @db[:channel_messages].where(channel: channel).order(:id)
        return ds.all if message_id.nil? || message_id == ''

        cursor_id = @db[:channel_messages].where(channel: channel, message_id: message_id).get(:id)
        raise CursorNotFoundError, "no message #{message_id} on channel #{channel}" unless cursor_id

        ds.where { id > cursor_id }.all
      end

      # Return messages on channel with a row id above after_id (0 = all),
      # oldest first. Unlike channel_messages_since it needs no surviving
      # cursor message.
      def channel_messages_after(channel, after_id)
        @db[:channel_messages].where(channel: channel).where { id > after_id }.order(:id).all
      end

      private

      # Consume up to DOWN_SWEEP_BATCH monitors of terminated targets in one
      # transaction, each with its DOWN. target_instance_id restricts it to
      # one target; nil means every terminated target. Returns the inserted
      # DOWN message rows and whether the batch was full (more may wait).
      def emit_actor_down_batch(target_instance_id = nil)
        immediate_transaction do
          # The oldest monitors first: overlapping sweeps take the monitors,
          # and the channel locks after them, in the same order.
          dataset = @db[:actor_monitors]
                    .join(:workflow_instances, instance_id: :target_instance_id)
                    .where(status: Status::TERMINAL)
                    .order(Sequel[:actor_monitors][:id])
                    .limit(DOWN_SWEEP_BATCH)
                    .select(
                      Sequel[:actor_monitors][:id].as(:id),
                      Sequel[:actor_monitors][:target_instance_id].as(:target_instance_id),
                      Sequel[:actor_monitors][:channel].as(:channel),
                      Sequel[:workflow_instances][:status].as(:status)
                    )
          if target_instance_id
            dataset = dataset.where(Sequel[:actor_monitors][:target_instance_id] => target_instance_id)
          end
          monitors = dataset.all

          now = current_timestamp
          messages = []
          monitors.each do |m|
            next unless @db[:actor_monitors].where(id: m[:id]).delete == 1

            payload = JSON.generate('type' => 'DOWN', 'actor' => m[:target_instance_id],
                                    'status' => m[:status])
            message_id = "down-#{SecureRandom.uuid}"
            insert_on_channel(m[:channel]) do
              @db[:channel_messages].insert(channel: m[:channel], message_id: message_id,
                                            data_type: 'json', data: payload, published_at: now)
            end
            messages << { channel: m[:channel], message_id: message_id }
          end
          # A watcher that sees a DOWN finds the target's names free (a
          # restarted child registers the name again): they are freed with
          # the first batch that sends a DOWN for the target, and the status
          # is absorbing.
          targets = monitors.map { |m| m[:target_instance_id] }.uniq.sort
          @db[:actor_names].where(instance_id: targets).delete unless targets.empty?
          [messages, monitors.size == DOWN_SWEEP_BATCH]
        end
      end
    end
  end
end
