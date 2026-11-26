# frozen_string_literal: true

require 'digest'
require 'securerandom'

module Shikibu
  # Actor-style API: name registry (Erlang register/whereis) and monitors
  # (Erlang monitor/'DOWN' messages) layered on the durable kernel.
  #
  # A DOWN notification is delivered as a channel message
  # {"type":"DOWN","actor":"<instance_id>","status":"<terminal_status>"} on
  # the watcher's direct channel "{channel}:{watcher_instance_id}" — the
  # same channel send_to() uses, so receive it via receive() with a
  # ModeDirect subscription on that channel. Emission runs in the leader's
  # periodic sweep, so it arrives at most one sweep interval after
  # termination.
  module Actors
    module_function

    # Bind a unique actor name to this workflow instance.
    # Raises on name conflict.
    def register_name(ctx, name)
      ctx.storage.register_actor_name(name, ctx.instance_id)
    end

    # Remove an actor name binding (idempotent).
    def unregister_name(ctx, name)
      ctx.storage.unregister_actor_name(name)
    end

    # Resolve an actor name to an instance ID (nil if unbound).
    def whereis(ctx, name)
      ctx.storage.whereis_actor(name)
    end

    # Monitor target_instance_id; on its termination a DOWN message is
    # published to "{channel}:{ctx.instance_id}".
    def monitor(ctx, target_instance_id, channel)
      ctx.storage.monitor_actor(
        ctx.instance_id, target_instance_id, "#{channel}:#{ctx.instance_id}"
      )
    end

    # Remove a monitor registration (idempotent).
    def unmonitor(ctx, target_instance_id)
      ctx.storage.unmonitor_actor(ctx.instance_id, target_instance_id)
    end

    CAPABILITY_KINDS = %w[actor channel_pub channel_sub fs_write].freeze

    # Mint a capability for (kind, target). Returns
    # [token, capability_id] — the bearer token "cap:{kind}:{target}:{secret}"
    # and the grant ID needed by revoke_capability. Only the hash of the
    # secret is stored; the plaintext is returned exactly once here.
    def issue_capability(ctx, kind, target, expires_at: nil)
      raise ArgumentError, "unknown capability kind: #{kind}" unless CAPABILITY_KINDS.include?(kind)

      instance = ctx.storage.get_instance(ctx.instance_id)
      raise ArgumentError, "workflow instance #{ctx.instance_id} not found" unless instance
      raise SandboxedError, "sandboxed workflow #{ctx.instance_id} cannot issue capabilities" if instance[:sandboxed]

      secret = SecureRandom.hex(24)
      cap_id = "cap-#{SecureRandom.uuid}"
      ctx.storage.grant_capability(
        capability_id: cap_id, kind: kind, target: target,
        secret_hash: Digest::SHA256.hexdigest(secret),
        granted_by: ctx.instance_id, expires_at: expires_at
      )
      ["cap:#{kind}:#{target}:#{secret}", cap_id]
    end

    # Verify a capability token for (kind, target). Accepts either the raw
    # secret or the full "cap:kind:target:secret" token form.
    def check_capability(ctx, kind, target, token)
      token = token.split(':').last if token.start_with?('cap:')
      ctx.storage.check_capability(kind, target, Digest::SHA256.hexdigest(token))
    end

    # Remove a capability grant by ID (idempotent).
    def revoke_capability(ctx, capability_id)
      ctx.storage.revoke_capability(capability_id)
    end
  end
end
