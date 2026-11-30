# History Stats

`history_stats` returns the size of the instance's current-iteration history:

```ruby
stats = history_stats
stats.events  # number of workflow_history rows
stats.bytes   # total stored bytes of event_data and event_data_binary
```

The return value is a `Shikibu::HistoryStats` struct. Rows in the recur archive are not counted.

From workflow code this is a recorded read step named `shikibu.history_stats`. The first run reads the database and records the answer; a replay returns that recorded answer, so workflow logic may depend on it deterministically:

```ruby
def execute(count: 0)
  activity(:work) { do_work(count) }

  if history_stats.bytes > 1_000_000
    recur(count: count + 1)
  end

  { count: count }
end
```

Inside an activity body the call reads the live history and records nothing. Byte counts are bytes, not characters, using the database's byte-length function. Because runtimes record different histories, the numbers are Shikibu's own rather than a cross-runtime metric.
