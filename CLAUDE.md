# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

`intel-notification` is a reusable multi-channel notification engine (Go 1.26, PostgreSQL 16, Redis),
adopted either as a library or as a gRPC/REST service. **The specification is the primary artifact and the
implementation is partway through it.** [ROADMAP.md](ROADMAP.md) says what is built, designed or absent, and
[specs/001-notification-core/tasks.md](specs/001-notification-core/tasks.md) is the build order. Do not
trust README snippets about the one-call `New`: it describes an intended API and does not exist yet. Service mode
(`cmd/notifyd`) is built; two e2e specs and a few operator reads wait on their ports (see ROADMAP).

Where code and spec disagree, one of them is a bug and the spec says which. Order of authority:
[constitution](.specify/memory/constitution.md) → `specs/*/contracts/` → `spec.md` →
`design-decisions.md` → code. Code comments cite decisions (`D17`), requirements (`NR-003`) and success
criteria (`NS-001`); look them up in `specs/001-notification-core/` rather than guessing.

## Commands

```bash
make help              # list targets
make build             # go build ./...
make test              # unit tests: -race -shuffle=on, no Docker
make test-integration  # -tags integration, PostgreSQL 16 via Testcontainers (needs Docker)
make verify-schema     # migrations + schema assertions on a throwaway PG16 (needs Docker)
make lint              # golangci-lint v2: depguard boundaries, paralleltest, gosec, goimports
make vuln              # govulncheck with go.mod's toolchain (needs the network)
make fuzz              # search the parsers' fuzz targets, FUZZTIME=30s each
make arch-lint         # go-arch-lint: the hexagon's dependency graph
make lint-sql          # migration hygiene (BEGIN/COMMIT, header comment, numbering)
make proto-lint proto-check proto-breaking   # the gRPC proto: buf lint, generated code current, no breaking change (needs buf)
make docs-links        # dangling relative markdown links
make e2e-list          # typecheck + list the Playwright suite, no stack needed (Node 24, e2e/.nvmrc)
make ci                # everything CI runs today
make bench / make soak # queue benchmarks / sustained-load soak; Docker, minutes to hours, not in ci
```

A single test (tests are shuffled and parallel, so always pass `-race -shuffle=on -count=1`):

```bash
go test -race -shuffle=on -count=1 -run 'TestDispositionOf' ./domain
go test -race -shuffle=on -count=1 -tags integration -run 'TestFencedWrites' ./adapters/driven/postgres
```

Integration tests sit behind the `integration` build tag, so editors hide them by default; gopls needs
`"buildFlags": ["-tags=integration"]`.

## Architecture

A hexagon, enforced by `.go-arch-lint.yml` and depguard in `.golangci.yml` (`.claude/rules/architecture.md`
has the rules):

- `domain/`: pure rules, imports nothing from the module. Canonical encoding and every derived key
  (`keys.go`), shard, backoff, the terminal-outcome policy, dispatch steps.
- `ports/`: `driven.go` and `driving.go`, the interfaces. Every other layer depends on these.
- `app/`: the use-cases, which own the invariants: the planner, the `Notifier`, the recipient `Inbox`
  (rendered at read time), the `Dispatcher`, the leased `DigestFlusher`, the `BroadcastExpander` (one page of a
  broadcast per lease, the cursor committed with the page), and the quota gate the planner and the dispatcher
  share. `Deps` is the one struct they are all built from.
- `adapters/driven/postgres/`: the delivery queue, digests and maintenance jobs, the store's persist and
  read paths (broadcasts included), the inbox, preferences and suppressions, and the `channel_quotas` reader, and the
  catalog: topics, versioned templates (a closed function map, checked when saved) and addresses, as data.
- `adapters/driven/redis/`: the pre-check, a fast path that only ever misses, and the live stream
  (sharded pub/sub on hash-tagged keys), and the quota counter (two fixed UTC windows, taken in one script).
- `adapters/driven/channel/`: `inapp` (a nudge naming a notification), `email` (SMTP and Resend mailers, and Resend's webhook decoder),
  `webhook` and `failover` (ordered providers, the weakest `Dedup` of its members). Each depends on `domain` and
  `ports` only, and each is held to `notifytest.ChannelContract`. `channel/providers` is the service's channel
  registry: it builds channels from `channel_providers` rows, resolves each credential from its reference
  (`adapters/driven/secrets`: `env:`, `file:`), routes a delivery by its realm and tenant, and reports a provider it
  could not build without ever carrying its credential.
- `migrations/`: the schema, embedded as `migrations.FS` so hosts, the service binary and the integration
  tests apply the same files. `config.go` is the one configuration surface.
- `internal/notifytest/` is the kit every suite is written against (fake clock, fault injection, probe,
  in-memory fakes, `Env`, `NotifierContract`); `internal/pgtest/` and `internal/redistest/` start
  Testcontainers. All are test support only.
- `adapters/driving/`: the transports. `inprocess` (the engine's ports as a library host holds them), `httpapi`
  (REST, the SSE relay, one-click unsubscribe, provider webhooks, operator routes, health), `grpcserver` and
  `grpcclient` (both stand on `wire`, which maps messages and errors; the client side also holds the host's
  `Directory` callback), `auth` (who is calling: realm interceptors from a producer principal, token verification
  against each realm's JWKS, operator tokens, `Route` to the engine of the caller's realm), `route` (the
  `Notifier` that sends each call to that engine) and `natsingest` (the
  optional JetStream ingest). `api/proto` is the contract's proto and `api/notifyv1` its committed generated Go:
  edit the proto, then `make proto`.
- `cmd/notifyd`: the service. It assembles every package above from the environment (`config.go`), builds an engine
  per bound realm, and refuses a database role that bypasses row-level security. `cmd` is the only place that
  wires concrete implementations, and a transport is handed a port and never an `app` type (the deep scan in
  `go-arch-lint` reads the difference).

How a notification moves, which spans several files: accepting one is a single transaction (the `notify_idem`
guard, the inbox row, one queue row per enabled channel, digest windows). Dispatcher replicas then claim queue
rows with `SKIP LOCKED` leases fenced by a token, so a stale worker's write is discarded. A finished delivery
leaves the queue for the delivery history; only genuine failures become dead letters. The queue holds
pending work only.

The two properties the design exists for are held by the schema, not by call-site discipline: **tenant
isolation** (forced row-level security on every scoped table and every partition, scope set per
transaction) and **exactly-once** (primary keys and the idempotency guard, with the realm, tenant and
recipient in every key). Queue state transitions are SQL in the Go adapter, proven against a real
PostgreSQL ([D37](specs/001-notification-core/design-decisions.md#d37)), not PL/pgSQL.

## Workflow

Test-driven, as defined in [tasks.md](specs/001-notification-core/tasks.md#how-a-task-is-worked):

- Write the failing test first, **run it, and read the failure**: it must fail on its assertion, not on a
  compile error, a skip or a missing container. Commit order is `test:` (red), then `feat:` / `fix:`
  (green), then `refactor:`. `feat:` subjects name the task (`feat: T014 — Config, WithDefaults and Validate`).
- A box in `tasks.md` is ticked only when the red was witnessed, `make ci` is green, each new guarantee
  was mutation-checked with a row in [docs/mutations.md](docs/mutations.md), and the refactor is done.
- Assert each guarantee at the lowest layer that can hold it ([docs/testing.md](docs/testing.md)).
- Task IDs are stable; never renumber, new tasks take an `a` suffix.
- Work on a branch (`feat/`, `fix/`, `test/`, `docs/`, `perf/`) and open a PR into `main`.
- Open findings from the engineering review are a backlog in
  [docs/reviews/2026-11-21-engineering-review.md](docs/reviews/2026-11-21-engineering-review.md). Read a
  finding's whole entry (and whether it needs a decision first) before fixing it, and tick its row in the PR.

## Things that are easy to get wrong

- **Integration tests run the code under test as `db.Owner`, never `db.Admin`.** Only the non-superuser
  owner proves forced RLS holds. Running the schema suite as a superuser proves nothing.
- **Migrations are rewritten in place until the first `v*` tag, then immutable.** The existing
  `extraction-baseline-intel-agent` tag is not a release. A migration that adds a table holding
  `recipient_id` must be scoped or declared worker-only in `verify-schema.sql` TEST 5.
- **The module must never import `github.com/aisat/...`**, and `testcontainers` stays in tests and
  `internal/pgtest`. Both are depguard rules, so CI fails on them.
- **No fake `Queue` or `Store`** in the kit, on purpose: leases, fencing and RLS only PostgreSQL can hold.
- **The realm of a call is never read from a request.** In service mode it is the caller's binding (`auth`), an
  operator token's, or a bus subject's; no message, header, query or body names one, and a test per surface tries.
- **Provider credentials never go in config or env.** `channel_providers` rows reference them
  (`env:NAME`, `file:/run/secrets/x`). `.env.example` lists the service's inputs only. A credential appears in no report, error, log or delivery result.

## Claude Code setup in this repo

`.claude/settings.json` is shared; put personal overrides in `.claude/settings.local.json` (gitignored).

- After editing a `.go` file, a hook runs goimports with the repo's local-import prefix. After editing
  `migrations/*.sql` it runs `make lint-sql` and reminds you of `make verify-schema`.
- Before `git commit`, a hook runs `lint-sql docs-links build lint arch-lint`, plus `verify-schema` when SQL
  changed and Docker is up. It deliberately skips `make test`, so a red `test:` commit is allowed.
- Edits to the constitution and to `specs/*/contracts/**` ask for confirmation. Edits to a merged migration
  are denied once a `v*` tag exists. `.env` files, `go.sum` and `e2e/package-lock.json` cannot be edited.
- Path-scoped guidance lives in `.claude/rules/` and loads when you touch matching files.
