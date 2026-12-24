# Testing

How this repository is tested, and the conventions every new test follows. Written for anyone adding
code: each layer below says what it is for, how to run it, and the rules a test in it must keep.

The principle the layers serve is the constitution's second: **a guarantee without an assertion is a
comment.** Each guarantee in the specification is asserted at the lowest layer that can hold it — a
pure rule in a unit test, a database property in the schema suite, a state transition against a real
PostgreSQL, a user-visible behaviour through the running service.

## The layers

| Layer | Tool | What it proves | Run | In CI |
|---|---|---|---|---|
| **Unit** | `go test`, table-driven, parallel | Pure rules in `domain/`: the canonical encoding and every derived key (frozen vectors), shard, backoff, the terminal-outcome policy | `make test` | `unit` |
| **Schema** | `psql` against a throwaway PostgreSQL 16 (and 17: `make test-pg-next`) | What the schema alone holds: constraints, forced row-level security on every scoped table and partition, key spaces, shapes | `make verify-schema` | `schema` |
| **Integration** | `go test -tags integration` + **Testcontainers** | Every state transition in `adapters/driven/postgres`, against a real PostgreSQL, as the non-superuser table owner — including real concurrency | `make test-integration` | `integration` |
| **End to end** | **Playwright** | The running service as a host's front end sees it: the REST inbox, the SSE stream, unsubscribe links, provider callbacks | `make e2e` | `e2e-suite` (typecheck + list) now; `e2e` once the service exists |
| **Benchmark** | `go test -bench` + Testcontainers | What one PostgreSQL primary sustains: queue throughput, WAL and HOT-update share per delivery, claim latency under backlog. Not a pass/fail gate. `soak` runs the queue under sustained load and watches for bloat and drift | `make bench`, `make soak` | — |
| **Boundaries** | `golangci-lint` (depguard, paralleltest…), `go-arch-lint` | The hexagon's dependency graph, the extraction guarantee, and the test conventions below | `make lint arch-lint` | `lint` |

`make ci` runs everything that runs today.

## Conventions

These hold for every Go test. The ones a linter can check are enforced in CI (`.golangci.yml`); the
rest are enforced in review.

### Table-driven

A test that checks a rule against several inputs is a table of cases, each run as a named subtest:

```go
func TestDispositionOf(t *testing.T) {
	t.Parallel()
	cases := []struct {
		outcome TerminalOutcome
		want    Disposition
		why     string
	}{
		{OutcomeMaxAttempts, Disposition{DeadLetter: true, Fallback: true}, "a genuine failure"},
		{OutcomeExpired, Disposition{}, "never sent late, on this channel or another"},
		// …
	}
	for _, tc := range cases {
		t.Run(string(tc.outcome), func(t *testing.T) {
			t.Parallel()
			if got := DispositionOf(tc.outcome); got != tc.want {
				t.Fatalf("DispositionOf(%s) = %+v, want %+v: %s", tc.outcome, got, tc.want, tc.why)
			}
		})
	}
}
```

Give a case a `why` when the expected value is a decision rather than arithmetic, so a failure explains
itself. A test whose steps depend on one another — a lease taken, then contested, then lapsed — stays a
sequence; say so in a comment rather than forcing it into a table.

### Parallel, always

Every test and every subtest calls `t.Parallel()` first (`paralleltest`, `tparallel`). Tests run with
`-race -shuffle=on`, so a hidden dependency on order or a data race fails the build rather than hiding
behind a serial run.

- **Never capture a loop-external variable** in a parallel subtest. A counter declared outside the loop
  and incremented inside is shared by every subtest; copy it inside the loop (`shard := next`).
- **Never depend on a sibling subtest.** If a check needs another subtest's result, it belongs in that
  subtest.
- Use `t.Context()` for anything that should stop when the test ends (`usetesting`), and `t.Helper()`
  in helpers (`thelper`).

### Frozen vectors for anything stored or sent

A key, hash or encoding that is persisted or reaches a provider is tested against a literal value
**computed independently of the code** — from the definition in `data-model.md`, with a different tool.
A vector produced by running the code only proves the code agrees with itself.

### Integration tests: Testcontainers, one database per test

Integration tests carry `//go:build integration`, so `make test` needs no Docker. `internal/pgtest`
starts **one** PostgreSQL 16 container per test binary (`PGTEST_IMAGE`, or `make test-integration PG_IMAGE=…`, picks another major; `make test-pg-next` runs 17, and CI runs both) and builds a template database once: every
migration, the non-superuser owner role, and any state the package prepares (partitions for the current
month). `internal/redistest` does the same for Redis 7, with a logical database per test instead of a
clone. That isolates keys and **not pub/sub channels**, which every database on the server shares: a test of
the stream publishes as an identity of its own (a realm derived from `DB.Index`). Then:

```go
func TestSomething(t *testing.T) {
	t.Parallel()
	db := pgtest.New(t)            // a private database cloned from the template, dropped afterwards
	store := postgres.New(db.Owner) // the code under test runs as the table owner
	// db.Admin is a superuser on the same database, for fixtures that must bypass RLS
}
```

Rules:

- **The code under test gets `db.Owner`, never `db.Admin`.** The owner is neither superuser nor
  BYPASSRLS — the role the engine runs as, and the only one that proves forced row-level security holds.
- **Fixtures use fixed timestamps** inside a bootstrap partition, never `now()` for partitioned data, so
  the suite does not start failing the month the bootstrap partitions run out.
- **Prove concurrency with concurrency.** A property that only matters under contention — the claim
  skipping locked rows, digest windows under simultaneous appenders — is tested with two sessions or many
  goroutines, with a deadline so that a regression fails instead of hanging.
- **Check a guarantee against something independent of the code.** The erasure test lists the tables
  that can hold a recipient from the database catalog, not from the adapter's own list, so a table the
  code forgot — or one added later — fails the test.
- **A leg for another major must prove it ran that major.** Where PostgreSQL moved something between majors
  (the checkpoint counters, in 17) the code has a branch for each, and only a run on each holds both.
  `PGTEST_IMAGE` chooses the image and `PGTEST_EXPECT_MAJOR`, set apart from it, makes the suite refuse a server of
  another major, so a CI leg whose image never reached the suite fails and does not pass as a run it did not make.
- **A query over server state a test cannot produce is run against rows made for it.** A table named like the catalog
  view, in a schema the test role searches first (`ALTER ROLE … IN DATABASE … SET search_path = shadow, pg_catalog`),
  gives the unchanged query rows the test chooses; the first case is a control that the query reads them, so a result
  of nothing is the filter at work and not a table never read. `TestDatabaseConditionsCountsOnlyClientBackends` does
  this for `pg_stat_activity`, whose autovacuum worker no test can make appear on demand.

### The kit: `internal/notifytest`

Every suite above the store is written against one kit, so a Red test can exist before the code it
drives. It holds a fake clock that moves only when told, fault injection, a probe that counts sends
per idempotency key, a channel registry, in-memory fakes for the read-side ports, and, with the
`integration` tag, `Env`.

- **`Clock`.** `Advance` and `Set` are the only things that move it. A test never sleeps.
- **`Injector`.** The dispatcher calls `Reach` at each of its nine `domain.DispatchStep`s. `PanicAt`
  crashes the worker there (`Survive` catches it, standing in for the process dying) and `StallAt`
  holds it until `Release` or its context ends. A fault fires once, at the named step, and disarms;
  several at one step fire in the order armed.
- **`FaultStore.FailNextCommit`.** Wraps a `ports.Store` and, through the port's own transaction seam,
  rolls back the next commit after the store's writes are done: the failure that matters for D18,
  injected with nothing added to the adapter.
- **`ChannelContract`.** The table every `ports.Channel` runs (`ChannelDedupContract` is its part that
  injects no failure). The suite is data, so its own test runs it against 21 deliberately broken channels
  and requires each to fail the case meant for it. Under `-tags provider` (`make test-provider`, which needs
  `NOTIFY_PROVIDER_RESEND_API_KEY` and spends sending quota) the email channel's dedup claim is held to the
  provider's sandbox, the only way to show a provider dedupes. The `provider` workflow runs it weekly and on
  demand, and fails, rather than skips, while the secret is unset.
- **`Stream`.** An in-memory `ports.StreamPublisher` that refuses what the Redis stream refuses.
- **`Probe` and `Channel`.** The probe counts sends and calls per key and injects a failure into a
  coming send; the channel honours the `Dedup` level it declares, so a re-drive collapses only where a
  real channel at that level would.
- **The fakes** (`Topics`, `Preferences`, `QuotaCounter`, `AddressBook`, `Templates`) are real
  in-memory implementations of their ports, each with its own table test. Where a fake stands in for an
  adapter, the table is shared so the two cannot drift: `PreferenceStoreContract` is run by the
  `Preferences` fake as a unit test and by the PostgreSQL store against a database, and `QuotaContract` by the
  `QuotaCounter` fake and by the Redis counter. There is no fake `Queue` or
  `Store`, on purpose: their leases, fencing and row-level security only PostgreSQL can hold, and a fake
  that passed where the real one fails would be worse than none.
- **`Env`.** A private database (cloned for that test alone) with the real queue, digest, maintenance and
  store ports, and the rest of the kit. The store dates what it persists from the fake clock; the queue's
  due times stay the database's `now()`, which a claim compares against. A suite starts with
  `func TestMain(m *testing.M) { os.Exit(notifytest.Main(m)) }` and then `e := notifytest.NewEnv(t)`.
  `Env` imports `adapters/driven/postgres`, so a suite that lives in that package and uses it must be an
  external test package (`package postgres_test`): an internal one would be an import cycle. Its
  `Notifier` is the real `app.Notifier` over the Env's own pieces, with an in-memory pre-check; a suite that
  also wants Redis passes `notifytest.WithRedis()` to `Main` once and to `NewEnv` for the case, which builds
  the Notifier on the Redis pre-check over a Redis database of that test's own.
- **Contract tables.** `PreferenceStoreContract` and `PreCheckContract` are run by an in-memory fake and by
  the adapter it stands in for. `NotifierContract` is run by the in-process Notifier, in memory and on
  Redis, and is written so the transports reuse it: the cases that join a caller's transaction hold for
  the in-process Notifier only. The gRPC transport runs the same suite on an Env whose Notifier is the
  client of a server over the Env's own (`grpcclient`'s `TestNotifierContractOverGRPC`, in memory and on
  Redis), with `notifytest.Remote()`: it swaps the three `NotifyTx` cases for the one a remote Notifier owes
  (`ErrTxUnsupported`, nothing written), and asks of the failed-commit case an error and not the injected one,
  because a producer is never shown the engine's internals. `StreamIsolationContract` runs against the relay
  through the real in-app channel, the real Redis stream and the real row-level-security inbox, and
  `notifytest.Relay` is its SSE client. The REST handlers and the gRPC server are tested first with no
  infrastructure, over `httptest` and an in-memory gRPC connection (`notifytest.NewBufconn`), with
  `notifytest.ScriptedNotifier` standing in for the engine. `DispatcherContract` is run by the in-process Dispatcher over the Env's real
  queue, and again by the webhook package with a third channel registered, to show a channel is one
  registration.
- **`Scripted`, `Normalizing`, `Metrics`.** The probe-backed `Channel` cannot say what the dispatcher handed
  it, nor answer with a Retry-After or a chosen suppression. `Scripted` answers from a script, remembers
  every `Delivery` it was asked to send (as copies), and can hold or kill a send with `OnDeliver`;
  `Normalizing` gives any channel a definition of address equality; `Metrics` is the `ports.Metrics` the
  dispatcher's two counters go to, with the labels each carried.
- **The dispatcher's loop** is tested with `testing/synctest`, where time is virtual: a wait of 400ms
  costs nothing and is exact, so a test says when each pass happened to the millisecond (`app/dispatcher_test.go`).
  Its queue is a recording stand-in in the test file, not a fake the kit offers.

Waiting for something concurrent is done with `testing/synctest`, not a sleep: `synctest.Wait` returns
once every goroutine is blocked, so "the worker is still held" is an assertion, not a guess.

### Mutation-check what matters

A test that cannot fail proves nothing. For each guarantee worth a test, break it on purpose once and
confirm the test goes red: remove `SKIP LOCKED`, drop a lease fence, skip a table in erasure. The queue's
integration suite was checked this way against 20 such mutations, every one caught (two of them only
after the tests were strengthened — which is the point). Do this whenever you add or change a guarantee,
and record it in the [mutation ledger](mutations.md): a guarantee with no row there has not been shown to
be caught.

### End to end: Playwright

`e2e/` is a Playwright project (`@playwright/test`, TypeScript, Node 24) that drives the service the way
a host's front end does:

- **`*.api.spec.ts`** run in the `api` project over HTTP only; **`*.browser.spec.ts`** run in Chromium,
  for what needs a real browser — the SSE stream through `EventSource`.
- **Isolation by data.** Every test builds its own tenants, recipients and idempotency keys
  (`support/fixtures.ts`), so the suite runs `fullyParallel` against one stack. The `same recipient id in
  two tenants` shape appears on purpose: it is the one that exposes an isolation bug.
- **The run is the host.** Global setup generates a signing key, serves its JWKS, and mints recipient
  tokens with it, exactly as a host would; no key is committed. Producers are driven through the operator
  broadcast route, so no test needs a gRPC client. Outgoing mail lands in Mailpit (compose profile `e2e`)
  and is read back through its API.
- **Retries show, not hide.** CI retries a failed test once and records a trace of the retry, so a flaky
  test is visible in the report.

The service exists (`cmd/notifyd`, T049a) and the compose stack runs it as the application role, with the local realm's
topics, templates, an SMTP provider and a throwaway Resend webhook secret seeded (`deploy/initdb`, `deploy/docker-compose.yml`).
Against a clean stack the `api` project is 16 passed: the isolation, preferences, unsubscribe and webhooks specs, and
`producer.api.spec.ts`, NS-011 with a producer in TypeScript over gRPC. The producer and the webhooks spec are the two that are not
driven through the operator route: a producer is the point of them. Their client is `e2e/support/grpc.ts`, `@grpc/grpc-js` over the
contract's own proto, read at run time, so the producer speaks what `buf` guards and nothing generated from Go; it sees what it did
where it landed: Mailpit for the mail, the REST inbox with a token the run's host signed, and the delivery status. The webhooks spec
signs a bounce the way Svix does, with the secret the stack gives realm local, and sees the address suppressed and the next
notification to it never reach Mailpit. The `chromium` project runs the stream spec in a real browser, from the relay's own origin
(an `EventSource` from another origin would need CORS, which the service does not offer; a host behind its gateway is same-origin).
All of it runs in the `e2e` CI job, which `make e2e` also runs locally and which installs Chromium.

Run them with a stack up: `docker compose -f deploy/docker-compose.yml --profile e2e up --build -d`, then
`NOTIFY_E2E_BASE_URL=http://localhost:8080 npx playwright test` from `e2e/` (`npx playwright install chromium` once, for the
browser project). Each run mints a new key under one key id, and the compose stack looks at the host's keys again within
seconds (`NOTIFY_JWKS_MIN_REFETCH`); requests that arrive together after that are all followed by the one fetch (D56). A
stack started before the init scripts existed has a volume the schema was built into as a superuser: `down -v` first.

## Fuzzing

The parsers that read what a stranger wrote (tokens and key sets, unsubscribe tokens, templates, inbox
cursors, webhook signatures, bus payloads) each have a `Fuzz` target that asserts a property, not only that
nothing panics. `make test` runs them over their seeds; `make fuzz` searches beyond the seeds, and CI does
so for 20 s a target. A failing input lands in the package's `testdata/fuzz/`: commit it with the fix, and
it is a seed from then on.

## Benchmarks

`make bench` measures what one PostgreSQL primary sustains. It answers "where is the ceiling and what is
it made of" so a scaling change (batching, fillfactor, an index) is judged on the number that moved. It
is not a gate and is not in `make ci`.

| Benchmark | Measures |
|---|---|
| `BenchmarkQueueCycle` | Drain a backlog: claim a batch, finish each delivery. Matrix of 1, 4 and 16 workers by batch 10 and 100, with and without the address-binding step that email, SMS and push add (in-app has none). The provider call is free, so this is the database's ceiling, not a provider's |
| `BenchmarkClaimLatencyWithBacklog` | One `Claim` against a large backlog of due rows — the plan's "claim p95 < 20 ms with 1 M pending rows" (`BENCH_BACKLOG=1000000`); `BENCH_CRITICAL_EVERY=97` makes every 97th row critical ([D69](../specs/001-notification-core/design-decisions.md#d69)) |
| `BenchmarkAcceptProxy` | The write footprint of accepting a notification: inbox row, idempotency guard, two queue rows, in one statement under the recipient's scope |

Each run reports throughput, p50/p95/p99 latency, **WAL bytes per delivery** and, for the queue, the
share of **HOT updates** (`hot_upd_%`). Read the last two before the first: WAL volume is what caps a
single primary, and a HOT ratio near zero means every claim rewrites the claim indexes.

Read the numbers with these limits in mind:

- **It runs in a container, on your machine.** Absolute figures are not a capacity claim. Use them to
  compare two builds on one machine, or point the same benchmarks at the reference configuration in
  `plan.md` before quoting anything against NS-010.
- **`make bench` keeps `fsync` on** (`PGTEST_DURABLE=1`). The ordinary integration suite turns it off;
  with it off a commit costs nothing, which hides exactly what batching and group commit save. The run
  logs the setting it used.
- **`BenchmarkAcceptProxy` is a proxy.** `PersistAndEnqueue` now exists, but the benchmark still runs the
  single statement it was written against, not the real call, which is several statements in one
  transaction (the guard, the inbox row, the queue rows, and a digest append or a drop record where the
  plan has one), and the notifier around it also resolves preferences and peeks quota. Treat the result as
  an upper bound, and move the benchmark onto the real call with T055.
- **WAL is cluster-wide and starts from a fresh checkpoint**, so it includes one full-page image per
  page first touched. It is pessimistic for a short run; compare it between runs rather than quoting it.
- **No `-race`.** The detector slows the code being measured, so `make bench` does not use it.

`BENCH_N` (default 20000) is the backlog for the cycle and accept benchmarks and `BENCH_CLAIMS`
(default 1000) the number of claims; both are passed as `-benchtime=<n>x`, because a duration would
re-seed the table on every retry.

### Soak

`make soak` answers what the benchmarks cannot: whether the queue holds up under *sustained* load. A
PostgreSQL-backed queue fails by bloat, not by slowness: dead tuples and index entries pile up faster
than autovacuum clears them, and latency and table size drift while throughput still looks fine. A
20,000-row benchmark finishes in seconds and never sees it.

`TestSoak` (in `queue_soak_integration_test.go`, skipped unless `SOAK_DURATION` is set) runs producers
and dispatcher-style workers together at a fixed rate, samples the queue table every ten seconds, and,
part-way through, holds one long-running transaction open. That is the usual way a queue table bloats in
production: vacuum cannot reclaim a row version that an open snapshot might still see. It prints a time
series (throughput, backlog, end-to-end and claim p95, heap and index size, dead tuples, HOT share, WAL
rate, autovacuum runs) and a summary.

It **fails** on lost or duplicated work or a backlog that does not drain. It **flags** drift (claim or
end-to-end p95 more than doubling, the heap still growing in the last third, the load not being
sustained) but does not fail on it, because how much drift is too much is for the person reading the
table to judge. Ten minutes at the default rate is about 1.2 million deliveries; the duration and rate
are `SOAK_DURATION` and `SOAK_RATE`, and `queue_soak_integration_test.go` lists the rest.

Pass server settings with `PGTEST_SETTINGS` to compare a tuning like for like, for example
`PGTEST_SETTINGS="max_wal_size=16GB checkpoint_timeout=15min" make soak`. The first two runs used it, and
[operations.md](operations.md#protecting-the-queue-from-its-own-database) records what they showed. As with
the benchmarks, the figures come from a container on a laptop: compare runs, do not quote them.

Slow leaks are outside a ten-minute run's reach: the idempotency table's growth over its window,
monthly partition provisioning, replica lag under sustained WAL. Those are checked by extrapolating
per-row sizes, or by running `make soak SOAK_DURATION=8h` overnight.

## Editor setup

Integration tests are behind a build tag, so editors hide them by default. For gopls (VS Code, Neovim,
GoLand's gopls mode), add the tag:

```json
{ "gopls": { "buildFlags": ["-tags=integration"] } }
```

## Versions

Go 1.26 (`go.mod`, toolchain `go1.26.12`), PostgreSQL 16 (`postgres:16-alpine`), Redis 7 (`redis:7-alpine`),
Testcontainers-go v0.44, pgx v5.11, go-redis v9.23, golangci-lint v2.14, go-arch-lint v1.19, Playwright 1.63 on Node 24, TypeScript 7.
Bump them together, and run `make ci` and `make e2e-list` after.
