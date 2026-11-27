# frozen_string_literal: true

require 'digest'
require 'openssl'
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
  #
  # Every call is a deterministic step (SEMANTICS §2): from workflow code
  # its outcome is recorded once and replayed; inside an activity body it
  # runs directly.
  module Actors
    module_function

    # Bind a unique actor name to this workflow instance.
    # Raises on name conflict.
    def register_name(ctx, name)
      Shikibu.deterministic_step(ctx, 'register_name') do
        ctx.storage.register_actor_name(name, ctx.instance_id)
      end
    end

    # Remove an actor name binding (idempotent). Only the holder may
    # unbind it: another instance gets NotOwnerError.
    def unregister_name(ctx, name)
      Shikibu.deterministic_step(ctx, 'unregister_name') do
        ctx.storage.unregister_own_actor_name(name, ctx.instance_id)
      end
    end

    # Resolve an actor name to an instance ID (nil if unbound).
    def whereis(ctx, name)
      Shikibu.deterministic_step(ctx, 'whereis') { ctx.storage.whereis_actor(name) }
    end

    # Monitor target_instance_id; on its termination a DOWN message is
    # published to "{channel}:{ctx.instance_id}".
    def monitor(ctx, target_instance_id, channel)
      Shikibu.deterministic_step(ctx, 'monitor') do
        ctx.storage.monitor_actor(
          ctx.instance_id, target_instance_id, "#{channel}:#{ctx.instance_id}"
        )
      end
    end

    # Remove a monitor registration (idempotent).
    def unmonitor(ctx, target_instance_id)
      Shikibu.deterministic_step(ctx, 'unmonitor') do
        ctx.storage.unmonitor_actor(ctx.instance_id, target_instance_id)
      end
    end

    CAPABILITY_KINDS = %w[actor channel_pub channel_sub fs_write].freeze

    # Mint a capability for (kind, target). Returns
    # [token, capability_id] — the bearer token "cap:{kind}:{target}:{secret}"
    # and the grant ID needed by revoke_capability. Only the hash of the
    # secret is stored in the grant.
    #
    # Without a capability key the secret is random and the token is part of
    # the recorded step, so it sits in plaintext in workflow history. With
    # one (App capability_key: / DURAX_CAPABILITY_KEY) the secret is
    # HMAC-SHA256(key, capability_id): the step records only
    # {id, kind, target, derived: true} and a replay derives the token
    # again. Keep the key unchanged while instances that issued capabilities
    # are alive.
    # expires_at is a UTC instant: a Time is converted to UTC, a String is
    # taken as a UTC wall-clock "YYYY-MM-DD HH:MM:SS".
    def issue_capability(ctx, kind, target, expires_at: nil)
      expires_at = expires_at.getutc if expires_at.respond_to?(:getutc)
      key = ctx.capability_key if ctx.respond_to?(:capability_key)
      recorded = Shikibu.deterministic_step(ctx, 'issue_capability') do
        raise InvalidArgumentError, "unknown capability kind: #{kind}" unless CAPABILITY_KINDS.include?(kind)

        instance = ctx.storage.get_instance(ctx.instance_id)
        raise InvalidArgumentError, "workflow instance #{ctx.instance_id} not found" unless instance
        raise SandboxedError, "sandboxed workflow #{ctx.instance_id} cannot issue capabilities" if instance[:sandboxed]

        cap_id = "cap-#{SecureRandom.uuid}"
        secret = key ? derive_secret(key, cap_id) : SecureRandom.hex(24)
        ctx.storage.grant_capability(
          capability_id: cap_id, kind: kind, target: target,
          secret_hash: Digest::SHA256.hexdigest(secret),
          granted_by: ctx.instance_id, expires_at: expires_at
        )
        next ["cap:#{kind}:#{target}:#{secret}", cap_id] unless key

        { id: cap_id, kind: kind, target: target, derived: true }
      end
      return recorded unless recorded.is_a?(Hash)

      raise InvalidArgumentError, 'a capability key is needed to replay a derived capability' unless key

      secret = derive_secret(key, recorded[:id])
      ["cap:#{recorded[:kind]}:#{recorded[:target]}:#{secret}", recorded[:id]]
    end

    def derive_secret(key, capability_id)
      OpenSSL::HMAC.hexdigest('SHA256', key, capability_id)
    end

    # Verify a capability token for (kind, target). Accepts either the raw
    # secret or the full "cap:kind:target:secret" token form.
    def check_capability(ctx, kind, target, token)
      token = token.split(':').last if token.start_with?('cap:')
      Shikibu.deterministic_step(ctx, 'check_capability') do
        ctx.storage.check_capability(kind, target, Digest::SHA256.hexdigest(token))
      end
    end

    # Remove a capability grant by ID (idempotent). Only the instance that
    # issued it may revoke it: another instance gets NotOwnerError.
    def revoke_capability(ctx, capability_id)
      Shikibu.deterministic_step(ctx, 'revoke_capability') do
        ctx.storage.revoke_own_capability(capability_id, ctx.instance_id)
      end
    end
  end
end
