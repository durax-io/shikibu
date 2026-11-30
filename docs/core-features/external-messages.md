# Sending Messages from Outside Workflows

Application code can store channel messages without running inside a workflow.

## Send to one instance

```ruby
app.send_to_workflow(instance_id, 'approval', { approved: true })
```

The message is stored on the instance's direct channel, `approval:{instance_id}`. The workflow receives it after `subscribe 'approval', mode: :direct` with `receive 'approval', mode: :direct`, or with `wait_event('approval')` when using the event channel name. A direct channel is a mailbox: a message sent before the subscription is still received.

The target must exist and must not be completed, failed or cancelled. Otherwise the call raises `Shikibu::WorkflowNotFoundError` or the matching already-ended error and stores nothing.

## Publish on a channel

```ruby
app.publish_to_channel('news', { text: 'hello' })
```

Broadcast subscribers each receive the message; exactly one competing subscriber receives it. Binary data is a Ruby String in the binary encoding (`Encoding::BINARY`) and is stored as a binary channel message. Other data and metadata must be JSON-serializable.

Both calls accept `metadata:` and `capability_token:`. When the channel is sealed for `channel_pub`, a valid token is required, as at the CloudEvents ingress.

The calls return after the message is stored. Inside a storage transaction the message commits or rolls back with that transaction, and waiting subscribers are woken after the commit.
