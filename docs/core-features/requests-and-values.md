# Requests and Values

Requests are point-to-point messages with a durable answer. Values are small pieces of workflow state published for code outside the workflow. Both protocols are shared with Romancy (Go) and Edda (Python): the channel names, wire JSON, actor-FS paths and stored bytes are the same.

## Receiving a request

```ruby
class ApprovalWorkflow < Shikibu::Workflow
  workflow_name 'approval'

  def execute
    request = receive_request('approve', timeout: 300)
    if request.data[:amount] < 1_000
      request.respond({ approved: true })
    else
      request.reject('amount too large')
    end

    { status: 'answered' }
  end
end
```

`receive_request(name, timeout: nil)` subscribes to the request channel in direct mode and returns a `Shikibu::IncomingRequest` with `id` and `data`. `timeout:` has the same meaning as in `receive`. Workflows that use typed payloads may pass `type:`; data that does not validate is rejected and the receive loop continues.

A request is answered once. A second `respond` or `reject` raises `Shikibu::InvalidArgumentError`. Malformed and duplicate request messages are skipped.

## Calling a workflow

```ruby
answer = app.request(instance_id, 'approve', { amount: 250 }, timeout: 10)
# => { approved: true }
```

`app.request(instance_id, name, data, request_id: nil, timeout: nil)` returns the response data. When `request_id` is omitted a UUID is generated. Reusing the ID of an answered request returns the recorded answer instead of delivering the request again.

Errors:

- `Shikibu::RequestRejectedError` — the workflow rejected the request; `reason` carries the reason;
- `Shikibu::RequestUnansweredError` — the instance ended without answering; `status` carries its terminal status;
- `Shikibu::WorkflowNotFoundError` — the instance does not exist;
- `Shikibu::MessageTimeoutError` — the caller's timeout passed.

The wire protocol is:

- request channel `durax.request.{name}:{instance}`, message `{"id":"...","data":...}`;
- reply channel `durax.reply:{instance}:{request id}`, messages `{"state":"accepted"}`, then `{"state":"done","data":...}` or `{"state":"rejected","reason":"..."}`.

## Publishing values

```ruby
def execute(order_id:)
  set_value('progress', { step: 'payment' })
  activity(:charge) { Payment.charge(order_id) }
  set_value('progress', { step: 'done' })
end
```

`set_value(key, value)` is a recorded effect step. Inside an activity body it runs in the activity's transaction. The value must serialize to JSON. A key is 1 to 200 bytes and must not contain `/`.

Outside workflows:

```ruby
app.get_value(instance_id, 'progress')          # => { step: 'done' }
app.get_value(instance_id, 'missing', 'none')   # => 'none'
```

Values live at `/actor/{instance}/.durax/values/{key}` in the actor filesystem. They survive recur and remain readable after the instance ends. The latest value replaces the previous one.
