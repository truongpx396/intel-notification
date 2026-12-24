# Contract: REST surface

The recipient-facing HTTP surface, served by `adapters/driving/httpapi` over the `Inbox` and `Admin`
ports. Producers do **not** use this — they use the `Notifier` port (in-process) or the gRPC facade
(service mode). This surface exists for inboxes, preference screens, the live stream, unsubscribe
links, provider callbacks and operators.

## Authentication and scope

Every recipient-scoped route resolves the caller's `Identity` — realm, tenant, recipient — from its
authentication and sets that scope, transaction-locally, for every query it runs. **No route accepts a
recipient, tenant or realm as a parameter** — that is what makes NR-008 enforceable rather than
aspirational.

| Mode | How the identity is established |
|---|---|
| Library | The host mounts the handler with an `IdentityFunc(*http.Request) (notify.Identity, error)` over its own session |
| Service | A **recipient token**: a JWT the host signs (ES256, EdDSA or RS256; `HS256` is not accepted: a secret both sides hold lets either mint a token for any recipient, [D56](../design-decisions.md#d56)) and verifies against the realm's JWKS. Claims: `iss` (bound to one realm), `tenant` `{kind,id}`, `recipient` `{kind,id}`, `exp` ≤ 1 hour. The host mints it for the signed-in user; the service never sees the host's session |

Administrative routes require an operator credential — mTLS or an operator token — never a recipient
token.

## Inbox

| Method | Path | Purpose | Notes |
|---|---|---|---|
| GET | `/notifications` | The caller's notifications, newest first | `?limit=&cursor=`; `?state=unread\|read\|archived`; `?topic=`; `?locale=` (default from `Accept-Language`). Only inbox-visible, uncanceled rows whose send time has passed. Each item is rendered at read time from its topic's in-app template in the caller's locale, falling back to stored copy ([D27](../design-decisions.md#d27)) |
| GET | `/notifications/unread-count` | The badge value | `{count, capped}` — a **bounded** count recomputed from the store; `capped: true` means display "99+" ([D15](../design-decisions.md#d15)) |
| POST | `/notifications/seen` | Clear the bell | Body `{before}`: marks everything up to that instant seen. Seen is not read ([D26](../design-decisions.md#d26)) |
| POST | `/notifications/{id}/read` | Mark one read | Idempotent. **404**, not 403, for a notification the caller does not own — a 403 confirms the id exists |
| POST | `/notifications/read-all` | Mark all read | Idempotent |
| POST | `/notifications/{id}/archive` | Archive one | Body `{archived: bool}`; idempotent; archived items leave the default list and the badge |
| GET | `/notifications/stream` | Live push | Server-sent events. On every (re)connect the server sends the authoritative bounded count **first**, as `event: count` with `{count, capped}`. Then, per nudge, it loads the item **under the caller's scope** and sends `event: notification` with `{item, unread}`; a nudge that loads nothing sends nothing, and one notification is sent once per connection however often it is nudged ([D16](../design-decisions.md#d16)). `EventSource` cannot set a header, so on this route **only** the token may travel as `?token=`; a header, when there is one, wins. An idle stream sends a comment every 25 seconds. A replica holds a bounded number of streams, and of one recipient's (10,000 and 5 by default), so one session cannot take every connection: past those the answer is `429` or `503` with `Retry-After`. A browser's `EventSource` does not retry after a status that is not `200`, so a client that opens one stream for each tab handles it |

## Preferences and schedule

| Method | Path | Purpose | Notes |
|---|---|---|---|
| GET | `/notifications/preferences` | Per-`(topic, channel)` state | Each value carries `source: recipient \| tenant \| topic_default` and `locked` ([D30](../design-decisions.md#d30)) |
| PUT | `/notifications/preferences` | Upsert preferences | Body `[{topic, channel, enabled}]`. A pair that is essential or tenant-locked is rejected with a stated reason, never silently ignored |
| GET | `/notifications/schedule` | Quiet hours and digest cadence | `{quiet_start, quiet_end, timezone, digest}`; `digest` is a duration such as `"30m"`, `"0s"` for immediate |
| PUT | `/notifications/schedule` | Update them | The response (`200`, the stored schedule) restates `critical_ignores_quiet_hours: true`, so a client cannot present a false promise ([D9](../design-decisions.md#d9)). A schedule the planner would not apply is `422` |

## Unsubscribe (RFC 8058)

| Method | Path | Purpose | Notes |
|---|---|---|---|
| GET | `/notifications/unsubscribe?token=` | Confirmation page | **Changes nothing.** Mail scanners and link previewers fetch every URL in a message ([D34](../design-decisions.md#d34)) |
| POST | `/notifications/unsubscribe?token=` | One-click unsubscribe | The `List-Unsubscribe-Post: List-Unsubscribe=One-Click` target, and the confirmation page's button. Disables exactly one `(realm, tenant, recipient, topic, channel)` pair. No session required |

The token is signed with a key id (so keys rotate without breaking old mail), scoped to one pair (so a
leaked link disables one preference, not everything), and valid for at least 60 days.

## Tenant administration

| Method | Path | Purpose | Notes |
|---|---|---|---|
| GET | `/admin/tenants/{tenant_kind}/{tenant_id}/preferences` | A tenant's defaults and locks | Operator, or a host-authorized tenant administrator. `{preferences: [{topic, channel, enabled, locked}]}`: what was set, which is empty until something is |
| PUT | `/admin/tenants/{tenant_kind}/{tenant_id}/preferences` | Set them | Body `[{topic, channel, enabled, locked}]`. Essential topics cannot be disabled. The rows are stored together or not at all: a refusal (`422`, with the first refused `row`) stores none of them, so a tenant is never left with half a policy. A later row for the same topic and channel replaces an earlier one |

## Operator

| Method | Path | Purpose | Notes |
|---|---|---|---|
| POST | `/admin/notifications/broadcast` | Announce to an audience | Body `{tenant, audience \| recipients, topic, data, title?, body?, priority?, idem_key}`. Records a durable broadcast and returns `202` with `{broadcast_id, applied, content_mismatch}`; a reused `idem_key` with another audience or message is `applied: false, content_mismatch: true`, and nothing is sent (D68); audited (NR-020) |
| GET | `/admin/notifications/dead-letters` | Inspect dead letters | `?tenant_kind=&tenant_id=&channel=&reason=&include_replayed=&limit=&cursor=`; `reason` is `max_attempts \| rejected \| poison`. Newest first. Each says what failed and why, and `replayable`; no payload and no address. The first page adds `counts`, by reason and channel, of what nobody replayed. Correct outcomes (suppressed, no address) are not here — see `/admin/notifications/deliveries` |
| POST | `/admin/notifications/dead-letters/{id}/replay` | Re-drive one | Enqueues a fresh delivery and records `replayed_at`, once per dead letter |
| GET | `/admin/notifications/deliveries` | Delivery history | `?tenant_kind=&tenant_id=&recipient_kind=&recipient_id=&channel=&outcome=&since=&until=&limit=&cursor=`; a recipient needs its tenant; `since` is in and `until` is out, RFC 3339. Latest first |
| GET | `/admin/recipients/notifications` | Did they get it? | `?tenant_kind=&tenant_id=&recipient_kind=&recipient_id=` (all required) `&topic=&idem_key=&limit=&cursor=`. The recipient's notifications, newest first, with their states (seen, read, archived, canceled) and every delivery: `pending`, `waiting_digest` or the outcome, and the `dead_letter_id` of one that can be replayed. A title, never a body or data ([D70](../design-decisions.md#d70)) |
| GET | `/admin/catalog` | What this realm can send | `{realm, channels, topics: [{topic, default_channels, fallback, default_priority, essential}]}` |
| PUT | `/admin/recipients/addresses` | Replace one recipient's addresses on one channel | Body `{tenant, recipient, channel, addresses: [{value, locale?, timezone?}]}`. The REST twin of `Catalog.PutAddresses`, for operators and the e2e suite |
| POST | `/admin/erasure` | Erase a recipient | Body `{tenant, recipient}`. Returns rows removed per table; the erasure is recorded by hash ([D35](../design-decisions.md#d35)) |

A list answers `{items, next_cursor?}`, at most 200 items and 50 unless `limit` says otherwise. A read takes the
parameters named above and no other, each once: an unknown one is a `400`, so a misspelled filter cannot pass for a
filter. A route whose dependency is absent is not registered, so it is a `404`. `PUT /admin/recipients/addresses` is
served when the surface is given both an operator credential and a `Catalog` (T048); the realm of an administrative
call is its operator token's, and a body or a query that names one is refused.

`GET /admin/ui/` is the admin page ([D71](../design-decisions.md#d71)): static files with no data and no credential,
served only when the service is asked to (`NOTIFY_ADMIN_UI`, or `WithAdminUI` in a host that mounts the surface). It
has no route of its own: it calls the routes above with the operator token its user types, so it can do what that
token can and no more. It is served with a content security policy that runs only its own files.

## Health

| Method | Path | Purpose | Notes |
|---|---|---|---|
| GET | `/healthz` | Liveness | `200` while the process serves requests. No dependencies checked, so an orchestrator never restarts a healthy process because the database blinked |
| GET | `/readyz` | Readiness | `200` when PostgreSQL answers and the current month's partitions exist; `503` otherwise, with the failing check named. Redis down does not fail it: the answer is `200` with `"degraded":["redis"]`, because nothing is lost or sent twice without it and leaving the load balancer would lose everything ([D62](../design-decisions.md#d62)). The e2e suite and deploy tooling wait on this |

## Provider callbacks

| Method | Path | Purpose | Notes |
|---|---|---|---|
| POST | `/webhooks/{channel}/{provider}` | Bounce, complaint and delivery-status callbacks | **Signature-verified before parsing**; an unverified body is never read as data. The provider message id finds the delivery in `notification_deliveries` and records its `provider_status`. A hard bounce or complaint upserts a suppression keyed by address hash; a soft bounce sets `expires_at` ([D14](../design-decisions.md#d14)) |

## Error semantics

| Condition | Status | Body |
|---|---|---|
| Missing, expired or unverifiable recipient token | `401` | Empty |
| Not the recipient of `{id}` | `404` | Generic not-found. Never distinguishes "exists but not yours" |
| Unknown topic or channel in a preference write | `422` | Names the unregistered value |
| Preference write against an essential or locked pair | `422` | Names the pair and why it cannot be changed |
| Missing `idem_key` on a broadcast | `422` | States that the key is required for exactly-once |
| Inline broadcast list over `MaxInlineRecipients` | `422` | States the limit and points to audience selectors |
| Invalid or expired unsubscribe token | `410` | A page explaining the link expired, with a route to preferences |
| A query parameter or body that is not what the route takes: a `limit` that is not a number, an unknown `state`, a locale that is not a language tag, a malformed cursor, an unknown body field such as a `recipient`, a missing `enabled` | `400` | Says what is wrong. A body that names a recipient, a tenant or a realm is refused, never read as the session's |
| Unverified webhook signature | `401` | Empty body; the payload is not parsed |
| A live stream past the recipient's limit, or past the replica's | `429`, `503` | With `Retry-After`. Nothing is subscribed |
| A fault of the engine's, or a panic in a handler | `500` | `{"error":"internal error"}`: never what failed |
| The request's deadline passed, or its caller left | `503` | Empty. Not reported as a fault |

Every response carries `X-Request-Id`: the caller's, when it is 1 to 128 of `A-Z a-z 0-9 . _ : -`, otherwise a new
one. The access log names each request by that id, its method, route pattern, status, duration and realm, and never
by its path or query: a path holds ids and the stream's query holds a token.

## Observable assertions

- A recipient's inbox and stream never contain another recipient's, tenant's or realm's notifications
  (NS-001, hard) — including when two tenants each have a recipient with the same id.
- A forged nudge naming another recipient's notification produces no event on the victim's stream.
- Marking another recipient's notification read returns 404 and changes nothing.
- With a `(topic, channel)` pair disabled, an event in that topic yields an inbox row and no delivery on
  that channel; with every inbox-backed channel disabled, no inbox row is listed and the badge is unchanged.
- Reconnecting the stream yields the correct bounded unread count even after a missed push.
- `GET` on an unsubscribe link changes no preference.
- A broadcast returns before per-recipient delivery completes and appears in the audit trail.
- A signature-invalid webhook mutates no suppression or delivery state.
