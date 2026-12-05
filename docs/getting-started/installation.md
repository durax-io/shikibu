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
