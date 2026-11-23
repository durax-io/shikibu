# frozen_string_literal: true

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
  end
end
