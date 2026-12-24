# Configuration

`notify.Config` is the **entire** configuration surface of the engine. The core reads no global app
config and no environment variables; adapters dial what they are given. That is what makes the module
extractable and its behaviour reproducible in a test. Service mode adds a small set of container-only
settings, listed separately below.

## Fields

| Field | Default | Notes |
|---|---|---|
| `Realm` | **none — required in library mode** | The product identity, `^[a-z0-9][a-z0-9-]{0,62}$`. `Validate` rejects empty, because a wrong-but-plausible default silently merges two products' idempotency key spaces ([D1](../specs/001-notification-core/design-decisions.md#d1)). Service mode ignores it — see `NOTIFY_REALM_BINDINGS` |
| `StoreDSN` | **none — required** | PostgreSQL connection string |
| `RedisURL` | **none — required** | Pre-check, live stream, quota counters |
| `Shards` | `16` | Claim contention hint. **Changeable online** — raising needs nothing; after lowering, run the rehome step (`Maintenance.RehomeShards`) ([D11](../specs/001-notification-core/design-decisions.md#d11)) |
| `ClaimLease` | `5m` | How long a claim hides a delivery. Each send is bounded to the lease less a fifth of it (at most 30s less): a send that takes longer is cancelled and retried, so set it well above what the slowest channel normally takes ([D59](../specs/001-notification-core/design-decisions.md#d59)). A claimed batch is handled concurrently, so it need not exceed a whole batch of sends ([D42](../specs/001-notification-core/design-decisions.md#d42)) |
| `ClaimBatch` | `100` | The most deliveries one claim takes |
| `DispatchConcurrency` | `ClaimBatch` | The most deliveries a worker process handles at once. A claim asks for no more than are free, so one slow send holds one place and nothing else waits. Each delivery uses a database connection for moments, not while it is sending, so `pool_max_conns` in `StoreDSN` (default: the larger of 4 and the CPU count) may be far below it; raise it when the claim or record latency grows |
| `PollInterval` | `500ms` | The idle ceiling on claim latency. A full batch re-polls at once ([D22](../specs/001-notification-core/design-decisions.md#d22)) |
| `ListenNotify` | `false` | Transactional `NOTIFY` wakeups. Lowers idle latency; serializes committing transactions behind a database-wide lock. Leave off above a few hundred notifications a second. On, the dispatcher needs a `Deps.Listener` (`postgres.NewListener`) on a direct connection to PostgreSQL, since `LISTEN` belongs to a session and a transaction-pooling proxy loses it, and the store that accepts notifications is built `postgres.WithNotify()`. It only ever lowers latency: if the listener fails the dispatcher polls on and listens again, with a wait that doubles up to 30 s |
| `MaxAttempts` | `5` | Claims per delivery before `max_attempts`. Counted at claim, so crashes count ([D19](../specs/001-notification-core/design-decisions.md#d19)) |
| `BackoffBase` | `10s` | First retry interval |
| `BackoffCeiling` | `1h` | Cap on the computed interval. Actual delay is uniform in `[0, computed]`, floored by a provider's `Retry-After` ([D10](../specs/001-notification-core/design-decisions.md#d10)) |
| `IdempotencyWindow` | `168h` (7d) | How long a key guards replays. Minimum 24h. Drives the size of `notify_idem` ([D21](../specs/001-notification-core/design-decisions.md#d21)) |
| `PreCheckTTL` | `24h` | Redis pre-check entry lifetime; must not exceed `IdempotencyWindow` ([D18](../specs/001-notification-core/design-decisions.md#d18)) |
| `RetentionWindow` | `2160h` (90d) | Inbox partitions older than this are retired — **read and unread** ([D33](../specs/001-notification-core/design-decisions.md#d33)). At least 30d |
| `DeliveryLogRetention` | `720h` (30d) | Delivery history. Bounce callbacks after this cannot be correlated |
| `DeadLetterRetention` | `720h` (30d) | Independent of the inbox window ([D8](../specs/001-notification-core/design-decisions.md#d8)) |
| `DigestMax` | `100` | Members per digest; a larger burst yields more digests, never an unbounded one ([D4](../specs/001-notification-core/design-decisions.md#d4)) |
| `UnreadCap` | `99` | The bounded unread count; the UI shows "99+" ([D15](../specs/001-notification-core/design-decisions.md#d15)) |
| `DefaultLocale` | `en` | Template fallback when neither the address nor the tenant has a locale |
| `MaxInlineRecipients` | `1000` | Largest inline broadcast list; larger audiences use a selector |

There is no delivery-mode switch. Every notification goes through the queue; the old `direct` mode
reintroduced the crash-loses-a-channel bug the queue exists to prevent
([D22](../specs/001-notification-core/design-decisions.md#d22)).

## Validation

A zero value means "use the default": set a field to override it. `Config.WithDefaults()` returns the
effective configuration as a copy and leaves the caller's value alone. `Config.Validate()` applies the
defaults to a copy and returns **every** problem at once, as a `*ConfigError` naming each field at fault,
so a misconfigured deployment fails at startup with a complete list, before any connection is dialled. It
judges the effective config, so a rule that compares two fields holds against a default too: a
`BackoffBase` of `2h` is rejected against the default `1h` ceiling although the ceiling was never set.
Because zero means "default", the count rules below only ever reject a negative value. It rejects:

- an empty or malformed `Realm` (library mode); an empty `StoreDSN` or `RedisURL`
- `Shards`, `ClaimBatch`, `DispatchConcurrency`, `MaxAttempts`, `DigestMax`, `UnreadCap` or `MaxInlineRecipients` below 1
- `Shards` over 32767: a shard is a `smallint`
- any duration that is not positive
- `BackoffCeiling < BackoffBase`, or `BackoffCeiling > IdempotencyWindow`
- `IdempotencyWindow < 24h`, or `PreCheckTTL > IdempotencyWindow`
- `RetentionWindow < 720h` (30d), and any of the three retention windows shorter than `IdempotencyWindow`
  ([D67](../specs/001-notification-core/design-decisions.md#d67)). The retention job drops whole past months, so a
  window typed in the wrong unit (`90h` for 90 days) deletes on its next pass

## Environment mapping (service mode)

The container reads these and builds a `Config`. In library mode your host does the mapping.

```bash
NOTIFY_PG_DSN=postgres://...          # required: the role the service serves as
NOTIFY_PG_OWNER_DSN=postgres://...    # optional: the schema's owner, for partitions and `migrate`
NOTIFY_REDIS_URL=redis://...          # required
NOTIFY_SHARDS=16
NOTIFY_CLAIM_LEASE=5m
NOTIFY_POLL_INTERVAL=500ms
NOTIFY_MAX_ATTEMPTS=5
NOTIFY_BACKOFF_BASE=10s
NOTIFY_BACKOFF_CEILING=1h
NOTIFY_IDEMPOTENCY_WINDOW=168h
NOTIFY_RETENTION_WINDOW=2160h
NOTIFY_DELIVERY_LOG_RETENTION=720h
NOTIFY_DEAD_LETTER_RETENTION=720h
NOTIFY_DIGEST_MAX=100
NOTIFY_DEFAULT_LOCALE=en
```

### Service-mode settings

| Variable | Purpose |
|---|---|
| `NOTIFY_REALM_BINDINGS` | **required.** `principal=realm` pairs, comma-separated. A producer principal is its mTLS certificate SAN or its token subject. A request from an unbound principal is rejected; a request never names its own realm ([D31](../specs/001-notification-core/design-decisions.md#d31), [D56](../specs/001-notification-core/design-decisions.md#d56)) |
| `NOTIFY_RECIPIENT_JWKS` | `realm=https://…/jwks.json` pairs: the keys that verify each realm's recipient tokens **and its producers' tokens**. A realm with producers needs this or `NOTIFY_GRPC_TLS_CLIENT_CA`, or `notifyd` will not start. ES256, EdDSA and RS256; a token needs a `kid`; `alg: none` and HS256 are not accepted. A token names its realm in `iss`, which must be that realm |
| `NOTIFY_ALLOW_INSECURE_HTTP` | `true` lets the JWKS URLs and `NOTIFY_PUBLIC_URL` be plain HTTP. For development and the e2e stack: keys read in the clear can be replaced by anyone on the path, who could then mint tokens for any recipient |
| `NOTIFY_JWKS_TTL`, `NOTIFY_JWKS_MIN_REFETCH` | How long a realm's keys are used (`10m`), and the shortest interval between two fetches of them (`1m`): the TTL, a token naming a key id the set lacks or that no longer verifies, and a retry after a failure all count. A set already held is served while it is fetched again, so a slow host delays no request once the first set is in, and a fetch is not cancelled by the request that started it. A host's outage does not sign anyone out: the last good set is used |
| `NOTIFY_RECIPIENT_AUDIENCE`, `NOTIFY_PRODUCER_AUDIENCE` | When set, every token must name it in `aud`. Unset: `aud` is not read |
| `NOTIFY_HTTP_ADDR`, `NOTIFY_GRPC_ADDR` | Where the REST and SSE surface (`:8080`) and the gRPC surface (`:9090`) listen. gRPC is a capability to send as a product and belongs on an internal network |
| `NOTIFY_LOG_LEVEL` | The least severe line the service logs: `debug`, `info` (the default), `warn` or `error` |
| `NOTIFY_METRICS_ADDR` | Where `/metrics` is served in the Prometheus format (`:9100`); `off` serves none. A listener of its own, never the recipient-facing one, and unauthenticated: keep it on an internal network ([operations.md](operations.md#metrics)) |
| `NOTIFY_GRPC_TLS_CERT`, `NOTIFY_GRPC_TLS_KEY`, `NOTIFY_GRPC_TLS_CLIENT_CA` | The gRPC server's certificate and key, and the CA its clients' certificates must chain to. With the CA, a client certificate is required and verified, and its SAN is the producer's principal |
| `NOTIFY_PUBLIC_URL` | The address the REST surface has from outside, where an unsubscribe link in an email points. Required with `NOTIFY_UNSUBSCRIBE_KEYS` |
| `NOTIFY_ROLE` | `all` (default), `api` (the surfaces only) or `worker` (the dispatcher and the jobs only). Any number of each is safe |
| `NOTIFY_MAX_STREAMS`, `NOTIFY_MAX_STREAMS_PER_RECIPIENT` | The live streams one replica holds at once, in all (`10000`) and for one recipient (`5`). Past the recipient's a stream is refused with `429`, past the replica's with `503`, both with `Retry-After`. Each stream holds a connection from a client, so the limit in all belongs below the file descriptors the process may have ([operations.md](operations.md#capacity-notes)) |
| `NOTIFY_PROVIDER_REFRESH` | How often `channel_providers` is read again (`1m`). A failed read keeps the configuration in force. A provider is built again only when its row or its credential changed; a credential is resolved at each read, which is how a rotated one is picked up |
| `NOTIFY_SHUTDOWN_GRACE` | How long a stop waits for work in flight (default: `NOTIFY_CLAIM_LEASE`, which every send finishes within). On SIGTERM no more deliveries are claimed, live streams end at once (clients reconnect), requests get 15s to finish, and sends in flight are completed and recorded. The orchestrator's termination grace (`terminationGracePeriodSeconds`, `stop_grace_period`) must exceed it, or lower it and accept that a send cut off by the kill is redelivered. A second signal ends the process at once |
| `NOTIFY_ALLOW_NEWER_SCHEMA` | `true` starts the service against a database a newer build has migrated, which is how a binary is rolled back. Without it, a database behind, ahead of or changed under the build is refused. `notifyd migrate` applies the schema and reads `NOTIFY_PG_OWNER_DSN`, or `NOTIFY_PG_DSN` without it, and nothing else ([operations.md](operations.md#the-schema)) |
| `NOTIFY_PG_OWNER_DSN` | The schema owner's connection, used to create and drop partitions and by `notifyd migrate`, so that `NOTIFY_PG_DSN` can name a role that reads and writes and owns nothing ([two roles](security.md#the-database-role)). A role that does not own the schema, or that bypasses row-level security, is refused at start. An `api` process ignores it. Unset, the one role does everything, and the service warns that it owns the schema |
| `NOTIFY_ALLOW_PRIVILEGED_DB_ROLE` | `true` lets the service run as a superuser or `BYPASSRLS` role. **Isolation is not held with it**: it is for a throwaway development database. Without it `notifyd` refuses to start as one |
| `NOTIFY_DIRECTORY_INSECURE` | `true` dials the hosts' `Directory` services without TLS (development) |
| `NOTIFY_INGEST_REPLICAS` | Replicas of the ingest stream and of the dead-letter stream (`1`). Use 3 in production: JetStream with an R3 stream is what makes an acknowledged publish survive a node |
| `NOTIFY_INGEST_CONCURRENCY` | How many ingest messages each realm handles at once (`8`). Each is a `Notify`, which uses database connections, so keep it below what `pool_max_conns` leaves for the API. Order is not kept: a message is idempotent on its own key |
| `NOTIFY_UNSUBSCRIBE_KEYS` | `kid=secret-ref` pairs for signing unsubscribe tokens; the first signs, all verify, so keys rotate without breaking old mail ([D34](../specs/001-notification-core/design-decisions.md#d34)) |
| `NOTIFY_OPERATOR_TOKENS` | Bearer tokens accepted on `/admin` routes, as secret references (`env:`, `file:`), each for **one realm**: `realm=ref` pairs, or a bare `ref` when exactly one realm is served. An operator of one product never holds another's. Prefer mTLS in production; a token is for local stacks and the e2e suite |
| `NOTIFY_ADMIN_UI` | `false`. `true` serves the admin page at `/admin/ui/` on the REST address: failed deliveries and replay, what one recipient was sent, broadcast and tenant defaults. It signs in with a token of `NOTIFY_OPERATOR_TOKENS`, without which the service refuses to start ([D71](../specs/001-notification-core/design-decisions.md#d71), [security](security.md#the-admin-page)) |
| `NOTIFY_RESEND_WEBHOOK_SECRETS` | The secrets Resend signs each realm's webhooks with (a Svix secret: `whsec_` and base64), as secret references (`env:`, `file:`): `realm=ref` pairs, or a bare `ref` when exactly one realm is served, and more than one for a realm while a secret is rotated. A callback names no realm, so each realm has a route of its own, `/webhooks/email/resend-<realm>` (and a service that serves one realm also answers `/webhooks/email/resend`): that is the URL to give Resend for that realm's account. A realm with no secret has no route, and the signature of every callback is checked before its body is read ([D14](../specs/001-notification-core/design-decisions.md#d14)) |
| `NOTIFY_DIRECTORY_ADDRS` | `realm=host:port` pairs: the host's `Directory` service, if audiences resolve by callback |
| `NOTIFY_INGEST_NATS_URL` | Optional: enables the JetStream ingest adapter ([bus-subjects.md](../specs/001-notification-core/contracts/bus-subjects.md)) |

Provider credentials are **not** configuration. In library mode they belong to the channel
implementations your host constructs. In service mode `channel_providers.secret_ref` points at them —
`env:NAME`, `file:/run/secrets/name`, or a secret-manager URI — and the schema rejects a bare value, so a
key pasted into the table fails to insert rather than sitting in a database dump.
