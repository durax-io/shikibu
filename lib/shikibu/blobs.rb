# frozen_string_literal: true

require 'digest'

module Shikibu
  # Content-addressed blob store with payload references.
  #
  # Large payloads are stored once by content hash and referenced as
  # "blob:sha256:<hex>" inside channel messages, event data, etc. Writes
  # are idempotent — identical payloads share a single blob.
  #
  # NOTE: blobs are readable by anyone who knows the content hash — the
  # store is content-addressed, not permissioned. Do not store secrets in
  # plaintext; encrypt sensitive payloads before store_payload.
  module Blobs
    BLOB_REF_PREFIX = 'blob:sha256:'

    module_function

    # Store data and return its "blob:sha256:<hash>" reference.
    def store_payload(ctx, data)
      hash = Digest::SHA256.hexdigest(data)
      ctx.storage.put_blob(hash, data, created_by: ctx.instance_id)
      "#{BLOB_REF_PREFIX}#{hash}"
    end

    # Return blob metadata ({size_bytes:, created_by:, created_at:}) or nil.
    def stat_payload(ctx, ref)
      ctx.storage.get_blob_info(ref.delete_prefix(BLOB_REF_PREFIX))
    end

    # Resolve a blob reference (or bare hash) to its data.
    # Raises KeyError if absent.
    def load_payload(ctx, ref)
      hash = ref.delete_prefix(BLOB_REF_PREFIX)
      data = ctx.storage.get_blob(hash)
      raise KeyError, "blob not found: #{ref}" if data.nil?

      data
    end
  end
end
