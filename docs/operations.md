# Operations

Running the engine. Written for the person on call, so each section leads with the symptom.

## The moving parts

| Component | Shape | Scales on |
|---|---|---|
| `Notifier` | in-process in producers, or the gRPC service | producer traffic |
| `Dispatcher` | any number of worker replicas; each claims across every shard with `SKIP LOCKED` leases | queue depth and oldest age |
| `BroadcastExpander` | any number of worker replicas; each leases one page of one pending broadcast at a time | pending broadcasts and the age of the oldest |
| Relay | the SSE surface; any replica serves any recipient | connected clients |
| Maintenance | runs in every worker; each job single-owner through a `notify_job_leases` lease | nothing — the lease picks one runner |

Maintenance jobs: retention, partition provisioning, idempotency expiry, digest flush and expiry,
broadcast cleanup and expansion, and the database preflight. `SELECT * FROM notify_job_leases` shows who holds
each; the rows are `retention`, `partition_provision`, `idem_expiry`, `digest_expiry`, `broadcast_cleanup` and
`preflight` (run by `app.Maintenance`, one `Run` loop per worker) and `digest_flush` (the `DigestFlusher`). A lease lasts twice its job's
interval (`digest_flush`'s at least 30 s), so a worker that dies leaves its jobs unrun for up to that long, two hours for the hourly ones, and
another worker then takes them ([D48](../specs/001-notification-core/design-decisions.md#d48)). There is no quota job: a budget's windows are in its Redis keys and
lapse by themselves.

Broadcast expansion is not a `notify_job_leases` job: its lease is on the broadcast's own row
(`notification_broadcasts.lease_token`, `lease_expires_at`) and covers **one page**, which the page's commit releases
([D53](../specs/001-notification-core/design-decisions.md#d53)). A worker that dies mid-page leaves that page waiting for
its lease, two minutes by default (`WithBroadcastLease`), and the broadcast then resumes at the cursor the last commit left,
not at the start. Pending broadcasts take turns: a lease takes the one that has waited longest
([D64](../specs/001-notification-core/design-decisions.md#d64)), so a large one does not hold back the rest. A broadcast
that makes no progress is one whose `cursor` and `fanned` do not move while it is `pending`:

```sql
SELECT realm, tenant_id, idem_key, cursor, fanned, lease_expires_at, last_leased_at, now() - created_at AS age
  FROM notification_broadcasts WHERE status = 'pending' ORDER BY created_at;
```

A lease that is expired and a cursor that does not move mean pages are being taken and failing: read the expander's
error handler (a resolver that times out, a recipient the resolver returned with an empty id, which is skipped and reported).
Completed broadcasts are deleted after the idempotency window by the `broadcast_cleanup` job.

There is no broker in the default deployment and nothing to scale for one.

### Maintenance jobs and their leases

```sql
SELECT job, owner, lease_expires_at,
       now() - last_started_at  AS since_started,
       now() - last_finished_at AS since_finished
  FROM notify_job_leases ORDER BY since_started DESC;
```

shows who holds each job, how long ago a worker last started it and how long ago one last finished it.
`last_started_at` moves at every grant of the lease, so it is the last time any worker ran the job (for an
expiry, its last batch). `last_finished_at` moves only when a run ended cleanly: it did not fail, did not lose
its lease and was not cut short by a stop ([D52](../specs/001-notification-core/design-decisions.md#d52)). Read
together they tell three cases apart: both recent, the job works; `since_started` old, no worker is taking it;
`since_started` recent and `since_finished` old or null, it is taken at every run and does not finish, which is a
job that fails at every run. The alarm threshold is the lease's life plus a margin, so that a worker that dies is
replaced before it fires:

| Job | Default interval | Lease | `notify.job.stale` and `notify.job.failing` threshold |
|---|---|---|---|
| `retention`, `partition_provision`, `broadcast_cleanup` | 1 h | 2 h | 3 h |
| `idem_expiry`, `digest_expiry` | 5 min | 10 min | 15 min |
| `preflight` | 1 min | 2 min | 3 min |
| `digest_flush` | 5 s | 30 s | 1 min |

If you change a job's interval (`WithJobInterval`, `WithFlushInterval`), scale its row: three times the interval,
or the lease's floor of 30 s plus the interval for `digest_flush`. The same threshold serves both alarms. A job
that has never finished has a null `last_finished_at`, which the failing alarm counts as old.

## The schema

`notifyd migrate` applies what the database does not have, with `NOTIFY_PG_OWNER_DSN` (or `NOTIFY_PG_DSN` when it
is not set) and nothing else, as the role that owns the schema
([two roles](security.md#the-database-role)), over a direct connection (not a pooler that works by transaction: the runner holds a session advisory lock).
It is safe to run again, and from several places at once. Run it before the new binary is rolled out; `notifyd`
refuses to start against a database that is behind its build or whose applied files are not its build's
([D61](../specs/001-notification-core/design-decisions.md#d61)). Migrations only go forward, so to roll a binary back
after one, start the old binary with `NOTIFY_ALLOW_NEWER_SCHEMA=true`; new migrations are written so that the version
before still works against them.

## Metrics

`notifyd` serves Prometheus series at `/metrics` on `NOTIFY_METRICS_ADDR` (`:9100`, or `off`), a listener of its
own that needs no credential and belongs on an internal network. A library host passes any
`ports.Metrics` as `app.Deps.Metrics`; `adapters/driven/metrics/prometheus` is the one the service uses.

| Series | Labels | Set by |
|---|---|---|
| `notify_dlq_dead_count_total` | `channel`, `reason` | dispatcher |
| `notify_lease_lost_total` | `channel` | dispatcher |
| `notify_deliveries_total` | `channel`, `outcome` (a terminal outcome, or `retry`) | dispatcher |
| `notify_dispatch_claim_duration_seconds` | | dispatcher |
| `notify_queue_depth` | `shard` | the replica that holds the `preflight` lease, once a minute |
| `notify_dependency_up` | `dependency` | each `/readyz` probe: `0` while Redis does not answer |
| `notify_partition_missing_total` | `table`, `month` | the replica that holds the `partition_provision` lease |
| `notify_partition_unscoped_total` | `partition` | the same. Alarm on any value above zero |
| `notify_build_info` | `version`, `goversion` | every process, at start; always `1`. The startup log carries the same two |
| `notify_idempotency_mismatch_total` | `realm` | whoever takes a call: a replayed key that says something else ([D68](../specs/001-notification-core/design-decisions.md#d68)). Any sustained value is a producer reusing keys |
| `notify_db_oldest_xmin_age_seconds`, `notify_db_checkpoints_requested` | | the replica that holds the `preflight` lease |
| `notify_http_requests_total`, `notify_http_request_duration_seconds` | `route`, `method`, `code` | the REST surface |
| `notify_grpc_requests_total`, `notify_grpc_request_duration_seconds` | `method`, `code` | the gRPC surface |

The gauges a single replica sets are absent from the others: aggregate them with `max` across replicas. The Go runtime's
and the process's own series are there too.

The alarms below name the engine's metrics by their dotted names, which map to the series above (`notify.dlq.dead.count`
is `notify_dlq_dead_count_total`; `notify.outbox.depth` is `notify_queue_depth`). The rest, the job alarms,
`notify.digest.overdue`, `notify.quota.exhausted`, `notify.outbox.oldest_age` and `notify.outbox.dead_tuples`, are
queries an operator's own exporter runs against PostgreSQL: the engine does not count them.

## Logs

The service logs JSON to standard output. Each REST request is one `http request` line with `request_id`, `method`,
`route` (the pattern, never the path or query), `status`, `duration_ms` and `realm`; health probes are logged at
debug. Every answer carries `X-Request-Id`, the caller's own when it sent a usable one, so a support request can be
found in the log. A handler's panic is logged with its stack and the request id, and answered as a JSON 500.

## gRPC

The listener serves `grpc.health.v1` with no credential: `SERVING`, and `NOT_SERVING` from the start of a shutdown,
so a load balancer drains the replica before its connections are refused. A health `Watch` a client leaves open holds
the graceful stop to its fifteen seconds. A connection is bounded to 512 concurrent streams, pinged after a minute of
quiet, told to reconnect after thirty minutes (so replicas behind one name share long-lived clients), and ended for
pinging more often than every thirty seconds. A handler's panic is logged with its stack and answered `INTERNAL`.
Reflection is off.

## Alarms worth having

| Alarm | Threshold | Why it matters |
|---|---|---|
| `notify.outbox.depth` | rising for > 5 min | Deliveries are not draining. A channel is failing or workers are down |
| `notify.outbox.oldest_age` | > 10 × `BackoffBase` | Something is stuck rather than slow — depth alone can look flat while one tenant or channel starves |
| `notify.dependency.up` | `0` for > 1 min | Redis is unreachable. The replica stays in service ([D62](../specs/001-notification-core/design-decisions.md#d62)): live streams are refused, quotas fail open and the pre-check misses |
| `notify.dlq.dead.count` | any increase | A genuine failure: someone was not told something. Labelled `channel` and `reason` (`max_attempts` or `rejected`). Suppressed and no-address outcomes never land here, and a dead letter that a stale worker's write failed to record is not counted |
| `notify.lease.lost` | sustained non-zero | Workers are losing claims mid-send: a channel ignores its context, or workers are stalling (a send is bounded short of `ClaimLease`, [D59](../specs/001-notification-core/design-decisions.md#d59)). Labelled `channel`. Each loss may mean a duplicate on a `DedupNone` channel |
| `notify.digest.overdue` | any window past `flush_at` + one interval | The flush job is not running; members are held, not delivered |
| `notify.quota.exhausted` | per tenant | A tenant hit its ceiling — abuse, a bug in its producer, or a limit that needs raising |
| `notify.partition.missing` | this month or next absent from `notifications`, `notification_deliveries` or `dead_letters` (`CheckPartitions.Missing`, one per table and month) | Provisioning lapsed; inserts dated in that month fail. Run `EnsurePartitions` |
| `notify.partition.unscoped` | any `notifications` partition, at any depth, where recipient scoping does not hold (`CheckPartitions.Unscoped`): row-level security not enabled and forced, the `recipient_scope` policy missing, for one command only or with a different predicate, or any other permissive policy | **Isolation incident.** A partition queried by name would show every recipient's rows. Apply `notify_apply_recipient_scope()` now |
| `notify.job.stale` | a job's `last_started_at` older than its threshold in the table under [Maintenance jobs](#maintenance-jobs-and-their-leases) | No worker is taking the job. Every lease grant moves `last_started_at`, a holder's renewal included ([D50](../specs/001-notification-core/design-decisions.md#d50)), so a healthy job is never stale |
| `notify.job.failing` | a job's `last_started_at` within its threshold, and its `last_finished_at` null or older than it: `last_started_at > now() - threshold AND (last_finished_at IS NULL OR last_finished_at < now() - threshold)` | The job is taken and does not finish: every run fails (a role that cannot create partitions, a drop that waits on a lock that never clears, a `DELETE` the database refuses) or one run takes longer than the threshold. Find the cause in the error handler's reports and the log; the column says only that no run has ended cleanly since. Evaluate it over a few minutes, not an instant: a job's first run has started and not yet finished ([D52](../specs/001-notification-core/design-decisions.md#d52)) |
| `notify.db.oldest_xmin_age` | the oldest `backend_xmin` in `pg_stat_activity` older than 60 s (tune to your rate) | A transaction is pinning vacuum, so the queue table will bloat and latency will follow. Find it and end it ([D38](../specs/001-notification-core/design-decisions.md#d38)) |
| `notify.db.checkpoints_requested` | `checkpoints_req` rising faster than `checkpoints_timed` | Checkpoints are being forced by WAL volume: `max_wal_size` is too small for this write rate |
| `notify.outbox.dead_tuples` | still rising after the last autovacuum, or `last_autovacuum` older than 5 min | Vacuum is blocked or not keeping up. Tens to hundreds of thousands between runs is normal at 1,000 / s; what matters is that it comes back down |
| `notify.channel.dedup_none` | informational, per registered channel | Which channels are at-least-once by declaration |

## Playbooks

### Queue depth climbing

1. **One tenant or all?** `SELECT tenant_id, channel, count(*) FROM notification_outbox WHERE next_attempt_at <= now() AND (lease_expires_at IS NULL OR lease_expires_at <= now()) GROUP BY 1, 2 ORDER BY 3 DESC`.
   A single tenant with an exhausted quota should already have been deferred out of the due range: the
   dispatcher moves its whole backlog on that channel to the budget's reset the first time it finds the
   budget spent ([D24](../specs/001-notification-core/design-decisions.md#d24)). If it has not, the counter
   is answering "allowed", because it cannot be reached (the dispatcher reports it) or because the tenant has
   no row in `channel_quotas` and no realm default covers it.
2. **Read `last_error`** on the oldest due rows. One provider dominating means an external outage and
   backoff doing its job — confirm retries are spreading rather than hammering.
3. **Check worker replicas and `notify.lease.lost`.** A worker handles each claimed batch concurrently,
   so `ClaimLease` need only exceed one send, not a batch of them
   ([D42](../specs/001-notification-core/design-decisions.md#d42)). A delivery claimed more than
   `MaxAttempts` times without an outcome is finished as `max_attempts` unsent, so a delivery that kills its
   worker on every attempt shows up as a dead letter whose `last_error` says so.
4. **Do not delete from the queue.** Every row is an undelivered notification. To stop something, use
   `Cancel`, which records what it stopped.

### Dead letters appearing

With the admin page on (`NOTIFY_ADMIN_UI`), **Failed deliveries** shows the steps below: the counts by reason and
channel, each failure with its error, and Replay. Without it:

1. **Group by reason:** `GET /admin/notifications/dead-letters` answers with `counts` on its first page, or
   `SELECT reason, channel, count(*) FROM dead_letters WHERE replayed_at IS NULL GROUP BY 1, 2`.
   - `max_attempts` — the failure outlived the retry budget. Read `last_error`; consider whether
     `MaxAttempts` or `BackoffCeiling` should be larger for that channel.
   - `rejected` — the provider permanently refused the message: a malformed template, an invalid
     sender, a payload over a size limit. Retrying will not help; fix the cause first.
   - `poison` — a bus message that failed validation. Look at the producer.
2. **Correct outcomes are elsewhere.** Suppressed and no-address deliveries are in
   `notification_deliveries`, not here ([D12](../specs/001-notification-core/design-decisions.md#d12)).
3. **Replay** with `POST /admin/notifications/dead-letters/{id}/replay` once the cause is fixed. Replay
   enqueues one fresh delivery and records `replayed_at`; a second replay of the same dead letter does
   nothing, and neither do several at once. The fresh delivery is the same delivery
   ([D43](../specs/001-notification-core/design-decisions.md#d43)): it keeps the address it was bound to, so a
   channel dedupes it on the key it had, and its deadline, so a message that has expired is finished as
   `expired` and not sent late. It carries no fallback chain, which ran when the delivery was parked. On a
   `DedupProvider` channel, a replay after the provider's window (24h for Resend) is a new send.

### Protecting the queue from its own database

The queue table is small but churns: every delivery is inserted, updated once or twice and deleted, so
it lives on WAL and on vacuum. Two things stalled it in `make soak` (ten minutes at 1,000
notifications/s, fsync on, on a laptop with PostgreSQL in Docker — read the shape, not the figures):

- **Checkpoints sized for a quiet database.** The queue writes 5–6 KB of WAL per notification, so about
  5 MB/s at 1,000/s. PostgreSQL forces a checkpoint at roughly a third of `max_wal_size`, so with the
  default 1 GB that is one about every 75 seconds at this rate (the server log showed
  `checkpoint starting: wal`), and each checkpoint is followed by full-page images that raise the WAL
  rate further. With the workers waiting on `WALWrite` and `WALSync`, accepts fell to about 200/s,
  the backlog reached 84,000 and end-to-end p95 reached 76 s. The same run with `max_wal_size=16GB` and
  `checkpoint_timeout=15min` had no stall in that stretch. Size `max_wal_size` to at least fifteen
  minutes of your peak WAL rate, and alert when `pg_stat_bgwriter.checkpoints_req` climbs faster than
  `checkpoints_timed`.
- **A long-running transaction.** Vacuum cannot reclaim a row version an open snapshot might still see.
  One held open for two minutes took the outbox heap from about 40–50 MB to 180–230 MB (570,000 to
  750,000 dead tuples) and cut the share of HOT updates from 67% to as low as 18%. Latency
  suffered while it was open and for up to about 90 seconds after (claim p95 up to 360 ms, end-to-end
  p95 up to 31 s) while vacuum caught up. It cleared without intervention and the heap shrank back
  about 100 seconds after the release, but the indexes stayed at their high-water mark (123–177 MB) until
  reindexed. Set `idle_in_transaction_session_timeout` and `statement_timeout` on every role that shares
  the database, and alert on the age of the oldest `backend_xmin` in `pg_stat_activity`. Why the deployment shape
matters here — a library-mode queue shares the host's transactions — is
[D38](../specs/001-notification-core/design-decisions.md#d38).

Autovacuum ran about once a minute (the default `autovacuum_naptime`), so between runs the queue held
tens of thousands to a few hundred thousand dead tuples, and its physical size in steady state was
50–90 MB for a live set of a few hundred rows. That is bounded and stable, and it is what to expect, not
a leak. Neither vacuum settings nor the effect of a slower disk have been varied yet.

### Changing the shard count

An online operation ([D11](../specs/001-notification-core/design-decisions.md#d11)):

- **Raising** `Shards`: change it and roll the workers. Existing rows keep their shard; new rows spread
  wider.
- **Lowering** `Shards`: change it, roll the workers, then run `Maintenance.RehomeShards(<new count>)`
  so rows in retired shards move into live ones — or its SQL by hand, in one transaction:
  `UPDATE notification_outbox SET shard = shard % <n> WHERE shard >= <n>` and the same on
  `digest_buffer`. Safe while workers run.

Nothing is double-delivered either way: the claim locks rows, not shards.

### Partition provisioning

`notifications`, `notification_deliveries` and `dead_letters` need next month's partition before the
month rolls. The provisioning job, `Maintenance.EnsurePartitions`, creates each missing month ahead of
the clock and applies `notify_apply_recipient_scope()` to every new `notifications` partition —
PostgreSQL does not carry a parent's row-level security to its partitions. Run it at startup as well as
on its schedule: a fresh deployment whose bootstrap months have passed cannot accept a notification
until it has run. Its role needs `CREATE` on the schema.

`make verify-schema` TEST 5 asserts every existing partition is scoped, and `TestEnsurePartitions`
asserts a provisioned one is. A partition created by hand without the policy is an isolation incident
(`notify.partition.unscoped`). There is deliberately no default partition: a missing one fails inserts
loudly rather than filling a catch-all that can never be retired. TEST 13 asserts none exists, and that
an insert dated outside every partition is refused.

`Maintenance.CheckPartitions(at)` is how the two alarms above are detected, and it changes nothing: it
reads the catalog and reports each table with no partition covering `at`'s UTC month or the next, and
each `notifications` partition whose scope has come loose. Its answer is the catalog's, not the
provisioning job's: a partition detached by hand is missing even though its table still exists.
`TestCheckPartitions` asserts each condition. The `partition_provision` job raises the two alarms from it: it
provisions this month and the two after, **then** reads the catalog, and counts `notify.partition.missing`
(labels `table` and `month`) for each gap and `notify.partition.unscoped` (label `partition`) for each
partition, once per check, hourly. The check runs even when provisioning failed, which is when a month is
missing and the alarm is wanted: a role that cannot create tables shows up here as an error from the job and a
gap from the check. Run `Maintenance.Pass` before serving traffic, as well as `Run`, if a fresh deployment must have
its months before its first notification.

### Retention

Retiring an aged partition is a metadata operation, safe with pending deliveries outstanding — nothing
references a partition by foreign key ([D6](../specs/001-notification-core/design-decisions.md#d6)).
Inbox retention drops read and unread notifications alike, and a partition goes only when its **whole month**
is older than the window, so a notification outlives `RetentionWindow` by up to a month. The history and the
dead letters follow `DeliveryLogRetention` and `DeadLetterRetention` the same way. `notify_idem`, digest
windows and completed broadcasts expire in batches, at `IdempotencyWindow`, so expiry never holds a long lock.

**A retirement that never happens.** Dropping a partition needs a lock a long transaction can hold up, and the
job waits at most 5 seconds for it, then skips the partition and reports it in the job's error
(`retire notifications_2026m06: another transaction holds a lock on it …`) so the next hourly run tries again
([D47](../specs/001-notification-core/design-decisions.md#d47)). The same line every hour means something holds
that partition for good: find it in `pg_locks` and end it. It never stalls the inbox, which is the point of the
timeout, and it never retires a partition whose range has not ended, whatever the clock says.

### The preflight

`Maintenance.Preflight` runs at startup and every minute, on one worker at a time, and **warns, and never
fails**: it reports the role's missing `idle_in_transaction_session_timeout` or `statement_timeout`, a
transaction that has pinned vacuum for over 60 seconds, `max_wal_size` under fifteen minutes of the peak WAL
rate it has seen, and a role that cannot see other roles' sessions (grant it `pg_read_all_stats`, or the age it
reports covers its own sessions only). It sets `notify.db.oldest_xmin_age` (seconds) and
`notify.db.checkpoints_requested` when the `Metrics` can hold a gauge. A preflight that cannot read the database
is a fault in the job's error and nothing more ([D49](../specs/001-notification-core/design-decisions.md#d49)).
The WAL rate is the peak this process has seen, so a worker that has just started judges `max_wal_size` on an
average, which understates a burst; give it a few minutes.

### An erasure request

`POST /admin/erasure {tenant, recipient}` — or `Catalog.Erase` in service mode — removes the recipient
from every table in one transaction and returns the rows removed per table (for `notification_broadcasts`,
the broadcasts whose inline list was rewritten). Poison the bus recorded under them goes with it; the copy on
`notify.dlq.<realm>` does not, and expires with its stream (`NOTIFY_DLQ`, seven days). `erasure_requests` records it
by the hash of the identity. Suppressions are kept by design: they hold address hashes, and removing them
would resume sending to someone who complained. The pre-check's Redis entries for the recipient's idempotency
keys are forgotten first, before the rows they mirror are erased, so a producer retrying a key is not told it
is a replay of a notification that is gone ([D51](../specs/001-notification-core/design-decisions.md#d51)). This
needs the `Admin` to be built with the same `Deps.PreCheck` as the `Notifier`. With Redis unreachable the
erasure still succeeds, the pre-check reports the fault to its error handler, and the entries lapse with their
ttl (`PreCheckTTL`, 24 h by default); they are hashes, so nothing in them names the recipient.

## Capacity notes

- **Live streams** share one Redis connection for each server in each replica, whatever their number, and one
  subscription for each recipient connected to it, so Redis' `maxclients` is not what bounds them. A replica
  holds at most `NOTIFY_MAX_STREAMS` (10,000) and `NOTIFY_MAX_STREAMS_PER_RECIPIENT` (5); each still costs a
  client connection, a goroutine and its nudge buffer, so keep the limit below the process's file descriptors and
  give a proxy in front the same room. A stream whose client reads too slowly loses nudges rather than holding
  up the others, and is made whole by the count its next connect sends. A lost Redis connection is made again
  with every subscription (in a cluster the streams end instead, and their clients reconnect).
- The pre-check in Redis is an optimization. If Redis is empty, every `Notify` takes the durable path and
  **stays correct**. If Redis is down, the live stream falls back to reconnect-time counts and quotas
  fail open. Neither loses a notification. Redis forgetting its quota counters gives every tenant its whole
  hour back, once.
- **Quotas are rows in `channel_quotas`**: `max_per_hour`, `max_per_day` and `on_exhausted` per
  `(realm, tenant, channel)`, the row with an empty tenant being the realm-wide default for every tenant
  without its own. A change reaches the dispatchers within 30 seconds (the counter remembers the ceilings that
  long). Windows are the UTC hour and the UTC day, so a tenant may spend two hours' budget across a boundary.
  A row of zero allows none. A tenant covered by no row is unlimited and is not counted
  ([D45](../specs/001-notification-core/design-decisions.md#d45)).
- The unread badge is a bounded count on a partial index. A relay redeploy reconnecting every client is
  a burst of cheap reads, not a scan of every inbox.
- The queue holds pending work only. A deep queue means a large backlog, never accumulated history.
- Sizing formulas for every growing table are in
  [plan.md § Capacity model](../specs/001-notification-core/plan.md#capacity-model).
