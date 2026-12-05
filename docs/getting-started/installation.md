# Installation

This guide covers how to install Shikibu and configure your database.

## Basic Installation

Add Shikibu to your Gemfile:

```ruby
gem 'shikibu'
```

Then run:

```bash
bundle install
```

## Database Setup

Shikibu supports three databases:

| Database | Use Case | LISTEN/NOTIFY |
|----------|----------|---------------|
| SQLite | Development, single-machine | No |
| PostgreSQL | Production, distributed | Yes |
| MySQL | Production, distributed | No |

### SQLite (Development)

SQLite works out of the box with no additional setup:

```ruby
Shikibu.configure do |config|
  config.database_url = 'sqlite://shikibu.db'
  config.service_name = 'my-service'
end
```

!!! warning "SQLite Limitations"
    SQLite is suitable only for development and single-machine deployments. For distributed execution across multiple pods/containers, use PostgreSQL or MySQL.

### PostgreSQL (Recommended for Production)

Add the `pg` gem to your Gemfile:

```ruby
gem 'pg'
```

Configure with a PostgreSQL URL:

```ruby
Shikibu.configure do |config|
  config.database_url = 'postgres://user:pass@localhost:5432/myapp'
  config.service_name = 'my-service'
end
```

PostgreSQL automatically enables **LISTEN/NOTIFY** for near-instant event delivery.

### MySQL

Add the `mysql2` gem to your Gemfile:

```ruby
gem 'mysql2'
```

Configure with a MySQL URL:

```ruby
Shikibu.configure do |config|
  config.database_url = 'mysql2://user:pass@localhost:3306/myapp'
  config.service_name = 'my-service'
end
```

### Database Notes

- MySQL sessions run at `READ COMMITTED`; the UTC session time zone and the isolation level are set on every connection.
- MySQL compares identifiers with the database collation. The default `utf8mb4_0900_ai_ci` ignores case and accents, so `Orders` and `orders` are the same channel. For exact matching create the database with `utf8mb4_0900_bin`. Never change the collation of single columns.
- Migration `20261208000000_widen_actor_owner_columns` widens the MySQL instance-id columns of the actor tables to `VARCHAR(255)`.
- File-backed SQLite databases run in WAL mode: `-wal` and `-shm` files appear next to the database (add `*.db-wal` and `*.db-shm` to `.gitignore` if it lives in a repository). WAL does not work on network filesystems. An activity that hits a SQLite write conflict is restarted in a new transaction; this does not count as a retry.
- On PostgreSQL and MySQL an insert into a channel takes the channel's insert lock until its transaction ends, so a channel's messages commit in the order of their ids (MySQL keeps the locks in `channel_publish_locks`, migration `20261209000000_channel_publish_locks`). Publishes to one channel commit one at a time. An activity attempt that loses a deadlock is restarted in a new transaction; this does not count as a retry.

## Database Migrations

Shikibu can automatically create the required database tables:

```ruby
Shikibu.configure do |config|
  config.database_url = ENV['DATABASE_URL']
  config.service_name = 'my-service'
  config.auto_migrate = true  # Enable automatic migrations
end
```

For manual migration, the schema files are located in `schema/db/migrations/`.

## Configuration Options

```ruby
Shikibu.configure do |config|
  # Required
  config.database_url = 'postgres://...'
  config.service_name = 'my-service'

  # Optional
  config.auto_migrate = true            # Auto-create tables (default: false)
  config.use_listen_notify = true       # PostgreSQL LISTEN/NOTIFY (default: auto-detect)
  config.message_retention_days = 7     # Days to keep channel messages (default: 7)
  config.hooks = MyHooks.new            # Lifecycle hooks for observability

  # Transactional Outbox (optional)
  config.outbox_enabled = true          # Enable outbox event relay (default: false)
  config.broker_url = 'http://broker.example.com/events'  # HTTP endpoint for CloudEvents
  config.outbox_poll_interval = 1.0     # Polling interval in seconds (default: 1.0)
  config.outbox_max_retries = 3         # Max retry attempts (default: 3)
  config.outbox_max_age_hours = 24      # Max event age before expiration (optional)
end
```

## Worker Polling Options

When constructing an app directly, `workflow_poll_interval` is the base interval in seconds used while polling for resumable workflows, and `max_workflow_poll_interval` is the ceiling for the idle wait:

```ruby
app = Shikibu::App.new(
  database_url: ENV['DATABASE_URL'],
  service_name: 'my-service',
  workflow_poll_interval: 1.0,
  max_workflow_poll_interval: 10.0
)
```

When a poll finds no resumable workflow, the wait doubles from the base interval up to the ceiling. The default ceiling (`max_workflow_poll_interval: nil`, or a value less than or equal to zero) is `[32 * workflow_poll_interval, 60].min` seconds. A positive ceiling lower than `workflow_poll_interval` is treated as `workflow_poll_interval`.

The wait also includes random jitter of up to 30% of `workflow_poll_interval` (`rand * 0.3 * workflow_poll_interval`), so the longest idle wait is the ceiling plus that jitter. This replaces the former flat jitter of up to 3 seconds. LISTEN/NOTIFY wakes still reset the backoff on PostgreSQL.

A run that aborts (a storage error or a lost lock; it records no outcome) leaves its instance `running`. The worker that ran it locks the instance for one `workflow_poll_interval` before it lets the instance be claimed again, so a cause that persists does not rerun it back to back. Shutdown lets such an instance go at once.

## Shutdown and Worker Identity

`shutdown` first stops admitting new workflow runs. A run already admitted is not killed: an activity already executing finishes and is recorded, but the run stops before its next activity or recorded kernel step that is not already answered by history. The instance is left `running` and unlocked for another worker. Registering a `receive`, `wait_event`, task wait or timer is still allowed, so the run can suspend durably instead.

`shutdown_drain_timeout` is the number of seconds `shutdown` waits for admitted runs to reach one of those endpoints before worker threads are joined and storage is closed. The default is `0`: no drain wait beyond the worker's ordinary joins.

```ruby
app = Shikibu::App.new(
  database_url: ENV['DATABASE_URL'],
  service_name: 'my-service',
  shutdown_drain_timeout: 10
)
```

While shutdown is in progress, `start_workflow` still stores the new instance as `running` and returns its ID, but does not start its first run in the caller. Another worker can claim and run it.

An activity can poll `ctx.stop_requested?` to finish the unit of work it is currently performing:

```ruby
activity :import_rows do
  rows.each do |row|
    break if ctx.stop_requested?

    import_row(row)
  end
  { imported: true } # recording this result ends the activity cleanly
end
```

Use it only inside activity bodies. Workflow code outside activities must not branch on `stop_requested?`: a later replay is not shutting down and would take a different path, which violates deterministic replay.

`exclusive_worker_id` sets the worker ID to a value that exactly one running app may use at a time. At `start`, before the worker begins, the app releases the instance locks an earlier process with that ID left and deletes its leader lock, without waiting for their leases:

```ruby
app = Shikibu::App.new(
  database_url: ENV['DATABASE_URL'],
  service_name: 'my-service',
  exclusive_worker_id: ENV['POD_NAME'] # set from metadata.name through the Kubernetes Downward API
)
```

Suitable values are a Kubernetes pod name passed through the Downward API as `metadata.name`, or a Fly Machine ID from `FLY_MACHINE_ID`. Unsuitable values are a service name shared by replicas, the hostname of a pod using `hostNetwork` (several pods can share it), or one ID used by two apps in the same process. Kubernetes upholds the one-running-pod promise except when a pod is force-deleted while its node is unreachable.

If two running apps do use the same ID, the later one takes the earlier one's locks. The earlier run's fenced writes then fail with lock loss, so it cannot apply stale results. Use an exclusive ID only when the platform really prevents that overlap.

## PostgreSQL LISTEN/NOTIFY

When using PostgreSQL, Shikibu can use LISTEN/NOTIFY for near-instant event delivery instead of polling.

```ruby
Shikibu.configure do |config|
  config.database_url = 'postgres://...'
  config.use_listen_notify = true  # Explicitly enable (or nil for auto-detect)
end
```

Notification channels:

- `workflow_resumable` - Workflow is ready to resume
- `workflow_channel_message` - New channel message arrived
- `workflow_outbox_pending` - Outbox event pending

## Next Steps

- [Quick Start](quick-start.md) - Create your first workflow
- [Core Concepts](concepts.md) - Understand workflows, activities, and replay
