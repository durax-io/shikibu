---
title: "Child Workflows"
---

A child workflow is started by another workflow, its parent. Starting one is the recorded step `shikibu.start_child`, so replay never starts it twice. Waiting for it is durable: the parent suspends and resumes when the child ends.

## Starting and waiting

```ruby
class OrderWorkflow < Shikibu::Workflow
  def execute(order:)
    receipt = execute_child(ChargeWorkflow, { order: order })
    { receipt: receipt }
  end
end
```

`execute_child` is `start_child` followed by `result`. Use `start_child` to fan out:

```ruby
children = items.map { |item| start_child(ChargeWorkflow, { item: item }) }
receipts = children.map(&:result)
```

`result` returns the completed child's output. A failed child raises `Shikibu::ChildWorkflowFailedError`; a cancelled one raises `Shikibu::ChildWorkflowCancelledError`. Both carry `instance_id`, `status` and `message` through their parent class `Shikibu::ChildWorkflowError`. Calling `result` again on the same handle in the same run returns the same outcome without more steps.

Pass `instance_id:` to choose the child ID. If the instance already exists, `start_child` raises the recorded `Shikibu::InstanceExistsError` (`instance_exists`). A sandboxed parent's child is sandboxed too.

## Linked and detached children

By default children are linked: when the parent completes, fails or is cancelled before they end, they are cancelled through the ordinary cancellation path, including compensations. A locked child is retried in the background, and the leader sweep is the backstop. With `detached: true`, the child survives the parent; the parent can still wait for its result.

```ruby
audit = start_child(AuditWorkflow, { event: event }, detached: true)
```

Recur is not the end of the parent, so linked children keep running. Handles do not survive into the next iteration; collect results before recurring or use channels for long-lived children.

Names beginning with `shikibu.` are reserved. Child monitors use the `shikibu.link.` and `shikibu.watch.` channels.
