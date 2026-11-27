# frozen_string_literal: true

module Shikibu
  # Shared actor filesystem: versioned files under "/actor/{id}/" (private)
  # and "/shared/" (common space).
  #
  # Writes are CAS on version — fs_read returns the version, pass it to
  # fs_write as expected_version; a mismatch raises FSConflictError.
  #
  # Permissions: "/actor/{id}/" is read/written only by its owner
  # (ownership derived from the path); "/shared/" reads are open, writes
  # require an fs_write capability token for the path or "/shared/".
  #
  # FS operations are non-deterministic I/O and MUST run inside an
  # activity: they are allowed exactly while an activity body executes
  # (also in a resumed run — replayed activities never run their bodies);
  # anywhere else they raise FSOutsideActivityError.
  module FS
    module_function

    def check_activity!(ctx)
      raise FSOutsideActivityError, 'fs operations must run inside an activity' \
        if ctx.current_activity_id.nil?
    end

    def authorize!(ctx, path, capability_token)
      if path.start_with?('/actor/')
        owner = path.delete_prefix('/actor/').split('/', 2).first
        raise FSForbiddenError, "/actor/#{owner} is owned by another instance" \
          unless owner == ctx.instance_id

        return
      end
      if path.start_with?('/shared/')
        raise FSForbiddenError, '/shared/ writes require an fs_write capability' \
          if capability_token.nil?

        ok = Actors.check_capability(ctx, 'fs_write', path, capability_token)
        ok ||= Actors.check_capability(ctx, 'fs_write', '/shared/', capability_token)
        raise FSForbiddenError, "invalid fs_write capability for #{path}" unless ok

        return
      end
      raise FSForbiddenError, 'path must be under /actor/{id}/ or /shared/'
    end

    # Read path; returns [data, version] or [nil, 0] when absent.
    def read(ctx, path)
      check_activity!(ctx)
      if path.start_with?('/actor/')
        owner = path.delete_prefix('/actor/').split('/', 2).first
        raise FSForbiddenError, "cannot read another actor's private path" \
          unless owner == ctx.instance_id
      end
      obj = ctx.storage.fs_get(path)
      obj ? [obj[:data], obj[:version]] : [nil, 0]
    end

    # CAS write: expected 0 = create (fails if exists), >0 = update iff
    # stored version matches. Raises FSConflictError on mismatch.
    def write(ctx, path, data, expected_version, capability_token: nil)
      check_activity!(ctx)
      authorize!(ctx, path, capability_token)
      ctx.storage.fs_put(path, data, ctx.instance_id, expected_version)
    end

    # List FS objects (path/owner/version — no data) under prefix, ordered
    # by path. Permissions follow read: an actor may only list its own
    # /actor/{id}/ space; /shared/ is open. The prefix is normalized to the
    # owner boundary ("/actor/{id}" -> "/actor/{id}/", "/shared" ->
    # "/shared/") so it cannot match a sibling such as "/actor/{id}-2/".
    def list(ctx, prefix)
      check_activity!(ctx)
      own = "/actor/#{ctx.instance_id}/"
      prefix = own if prefix == own.chomp('/')
      prefix = '/shared/' if prefix == '/shared'
      if prefix.start_with?('/actor/')
        raise FSForbiddenError, "cannot list another actor's private space" \
          unless prefix.start_with?(own)
      elsif !prefix.start_with?('/shared/')
        raise FSForbiddenError, 'prefix must be under /actor/{id}/ or /shared/'
      end
      ctx.storage.fs_list(prefix)
    end

    # Delete path (expected_version 0 = unconditional).
    def delete(ctx, path, expected_version, capability_token: nil)
      check_activity!(ctx)
      authorize!(ctx, path, capability_token)
      ctx.storage.fs_delete(path, expected_version)
    end
  end
end
