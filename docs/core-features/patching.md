# Patching

Patching lets workflow code change while instances of that workflow are still running. A patch marker in the instance's history records that the instance may take the new branch; an instance that already went past the call keeps its old branch.

## Basic usage

```ruby
def execute(order_id:)
  order = activity(:load_order) { Order.load(order_id) }

  if patched?('send-receipt-email')
    activity(:send_receipt) { ReceiptMailer.send(order) }
  else
    # Keep the code that instances before the patch ran.
  end

  { status: 'done' }
end
```

The first time an instance reaches the call, Shikibu appends a `PatchMarker` event and `patched?` returns `true`. If the instance's history already contains work recorded after the point of the call, the answer is `false` and no marker is written. The answer is memoized for the rest of the run.

Inside an activity body or compensation, `patched?` always returns `true` and records nothing: that code is never replayed. A patch ID must be a string of 1 to 200 bytes; an invalid ID raises `Shikibu::InvalidArgumentError`.

## Removing a patch

There is no deprecation call. Once every instance that may still need the old branch has ended, remove both the `patched?` call and the old branch. Markers left in history are ignored.

A recur starts a fresh current-iteration history, so the next iteration answers as a new instance does.
