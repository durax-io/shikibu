# PostgreSQL LISTEN/NOTIFY

Shikibu supports PostgreSQL's LISTEN/NOTIFY for near-instant event delivery, reducing latency compared to polling.

## Overview

By default, Shikibu workers poll the database periodically to check for:

- Workflows ready to resume
- New channel messages
- Pending outbox events

With PostgreSQL LISTEN/NOTIFY, the database actively notifies workers when these events occur, enabling near-instant response times.

## Enabling LISTEN/NOTIFY

### Automatic Detection

When using PostgreSQL, LISTEN/NOTIFY is enabled automatically:

```ruby
Shikibu.configure do |config|
  config.database_url = 'postgres://user:pass@localhost:5432/myapp'
  # use_listen_notify defaults to auto-detect (enabled for PostgreSQL)
end
```

### Explicit Configuration

```ruby
Shikibu.configure do |config|
  config.database_url = 'postgres://...'
  config.use_listen_notify = true   # Explicitly enable
end

# Or disable even with PostgreSQL
Shikibu.configure do |config|
  config.database_url = 'postgres://...'
  config.use_listen_notify = false  # Use polling instead
end
```

## Notification Channels

Shikibu uses three notification channels:

| Channel | Purpose |
|---------|---------|
| `workflow_resumable` | Workflow is ready to resume (timer expired, event received) |
| `workflow_channel_message` | New message arrived on a channel |
| `workflow_outbox_pending` | New event pending in transactional outbox |

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                      PostgreSQL                              │
│                                                              │
│  ┌─────────────┐    pg_notify()    ┌──────────────────┐    │
│  │   Storage   │ ───────────────── │  NOTIFY channels │    │
│  └─────────────┘                   └──────────────────┘    │
│                                            │                │
└────────────────────────────────────────────│────────────────┘
                                             │
                                             │ LISTEN
                                             ▼
┌─────────────────────────────────────────────────────────────┐
│                    Shikibu Worker                            │
│                                                              │
│  ┌───────────────────────┐    ┌─────────────────────────┐  │
│  │ PostgresNotifyListener│───▶│ WakeEvent (signal)      │  │
│  │ (dedicated connection)│    │ (ConditionVariable)     │  │
│  └───────────────────────┘    └─────────────────────────┘  │
│                                           │                 │
│                                           ▼                 │
│                               ┌─────────────────────────┐  │
│                               │ Worker resumes workflow │  │
│                               └─────────────────────────┘  │
└─────────────────────────────────────────────────────────────┘
```

## How It Works

1. **Listener starts**: When the app initializes, a `PostgresNotifyListener` connects to PostgreSQL
2. **Channels subscribed**: Listener issues `LISTEN` for each notification channel
3. **Event occurs**: When a workflow becomes resumable, storage calls `pg_notify()`
4. **Notification received**: Listener receives the notification
5. **Worker signaled**: `WakeEvent` signals the worker via `ConditionVariable`
6. **Worker wakes**: Worker immediately checks for work instead of waiting for poll interval

## Latency Comparison

| Mode | Latency |
|------|---------|
| Polling (1s interval) | 0-1000ms |
| Polling (5s interval) | 0-5000ms |
| LISTEN/NOTIFY | ~1-10ms |

## Connection Management

The LISTEN connection is separate from the Sequel connection pool:

```ruby
# Sequel pool - for queries
storage = SequelStorage.new(database_url)

# Dedicated connection - for LISTEN
listener = PostgresNotifyListener.new(database_url)
```

### Reconnection

The listener automatically reconnects with exponential backoff:

```
Disconnect detected
  → Wait 5 seconds
  → Reconnect attempt 1
  → If failed, wait 10 seconds
  → Reconnect attempt 2
  → If failed, wait 20 seconds
  → ...
  → Maximum wait: 60 seconds
```

## Fallback Behavior

When LISTEN/NOTIFY is unavailable or disabled:

- Workers fall back to polling
- `NoopNotifyListener` is used (no-op implementation)
- Functionality remains the same, just with higher latency

## Database Requirements

- PostgreSQL 9.0+ (LISTEN/NOTIFY has been available since early versions)
- `pg` gem must be installed

```ruby
# Gemfile
gem 'pg'
```

## SQLite and MySQL

LISTEN/NOTIFY is **PostgreSQL-specific**. For SQLite and MySQL:

- Feature is automatically disabled
- Workers use polling-based approach
- No configuration needed

```ruby
# SQLite - LISTEN/NOTIFY not available
Shikibu.configure do |config|
  config.database_url = 'sqlite://workflow.db'
  # use_listen_notify is ignored
end

# MySQL - LISTEN/NOTIFY not available
Shikibu.configure do |config|
  config.database_url = 'mysql2://user:pass@localhost/myapp'
  # use_listen_notify is ignored
end
```

## Debugging

### Check if LISTEN/NOTIFY is Active

```ruby
app = Shikibu.app
listener = app.notify_listener

if listener.is_a?(Shikibu::Notify::PostgresNotifyListener)
  puts "LISTEN/NOTIFY is active"
else
  puts "Using polling (NoopNotifyListener)"
end
```

### Manual Notification Test

From PostgreSQL:

```sql
-- Send a test notification
SELECT pg_notify('workflow_resumable', 'test');
```

## Best Practices

1. **Use PostgreSQL in production** - LISTEN/NOTIFY significantly reduces latency
2. **Monitor connection health** - Watch for reconnection events in logs
3. **Set appropriate poll interval as fallback** - Even with LISTEN/NOTIFY, polling serves as a backup
4. **Don't rely solely on LISTEN/NOTIFY** - Network issues can delay notifications

## Cross-Language Compatibility

The LISTEN/NOTIFY implementation is compatible with sibling projects:

| Project | Language | LISTEN/NOTIFY |
|---------|----------|---------------|
| Edda | Python | Yes (asyncpg) |
| Romancy | Go | Yes (pq) |
| Shikibu | Ruby | Yes (pg gem) |

All three use the same notification channel names and can coexist on the same database.
