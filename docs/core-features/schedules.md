---
title: "Schedules"
---

A schedule starts runs of a workflow on a cron expression or a fixed interval. Each schedule is an instance of the built-in workflow `shikibu.schedule`, registered automatically. Its state is the instance input and every change recurs, so it survives worker restarts with bounded history.

## Creating schedules

```ruby
app.create_schedule(Shikibu::Schedule.new(
  id: 'nightly-report',
  workflow: 'report',
  input: { tenant: 'example' },
  cron: '0 2 * * *',
  time_zone: 'Asia/Tokyo'
))
```

`id` is 1 to 200 bytes and unique among live schedules. Exactly one of `cron` and `every` is required. `every` and `offset` are seconds: fires are at `epoch + offset + k * every`; `every` is at least one second and `0 <= offset < every`. `time_zone` is valid only with cron.

Cron uses five Vixie fields — minute, hour, day of month, month, day of week — with lists, ranges and steps. Month and weekday names are case-insensitive, and weekday 0 and 7 are Sunday. When neither day field starts with `*`, either day may match; otherwise both must match. `@yearly`/`@annually`, `@monthly`, `@weekly`, `@daily`/`@midnight` and `@hourly` are supported; seconds, `@every`, `L`, `W`, `#` and `H` are not.

The time zone is an IANA zone read with TZInfo. In a backward DST transition a repeated minute fires only at its first occurrence. In a forward transition a skipped minute fires at the first instant after the gap.

## Runs and overlap

Run IDs are deterministic: `{schedule id}-{fire time}`, where the fire time is UTC RFC 3339 with `Z`, with fractional seconds only when needed. A duplicate fire therefore cannot start twice. A run starts within about ten seconds of its fire time: the leader notices the schedule's expired wait at its receive-timeout check, every `timer_check_interval` (10 seconds by default).

While an earlier run is active, `overlap` selects the behavior:

- `skip` (default): count the fire skipped;
- `buffer_one`: keep one fire waiting until the running runs end;
- `allow_all`: start overlapping runs;
- `cancel_other`: cancel the running runs through ordinary cancellation (compensations run), then start the waiting fire. Cancellation retries back off from 1 second, doubling to 30 seconds.

Only the latest missed fire can be caught up; earlier ones count as missed. `catchup_window` is zero for no limit, otherwise at least ten seconds.

## Controls

`pause_schedule`, `resume_schedule`, `update_schedule` and `trigger_schedule` are synchronous requests on the schedule instance's direct `shikibu.schedule` channel. When they return, a describe call shows the stored state. Pass `timeout:` to bound the wait; a timeout raises `Shikibu::MessageTimeoutError`, and a schedule that cannot answer raises `Shikibu::ScheduleNotFoundError`.

```ruby
app.pause_schedule('nightly-report', note: 'deploying', timeout: 5)
app.resume_schedule('nightly-report', timeout: 5)
app.trigger_schedule('nightly-report', timeout: 5)
```

Pause drops a waiting buffered fire as skipped and ignores fires during the pause. Resume and update count fires from that moment. Trigger starts a run immediately even while paused.

`delete_schedule(id)` cancels the schedule instance, retrying briefly held locks for up to 30 seconds. Runs it already started keep running, and the ID can be used again.

`describe_schedule(id)` returns the definition, up to five next fire times (none while paused), running and up to ten recent runs, skipped/missed counters, created/updated times and the schedule instance ID. `list_schedules` returns live schedules ordered by ID.

These functions also work in a process that never calls `start`, such as a web-only process. A worker that shares the database runs the schedule and answers its controls.

## Runs of other runtimes

Set `framework` to `'ruby'` (the default), `'python'` or `'go'`. For another runtime the instance has an empty source hash and the `(workflow, '')` definition row is ensured. With no input, Ruby and Python runs receive `{}` and Go runs receive `null`.

Names beginning with `shikibu.` are reserved, including the `shikibu.schedule` workflow, channel, instance IDs and actor names.
