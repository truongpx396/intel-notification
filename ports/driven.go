// Package ports holds the interfaces at the hexagon's edges. The use-cases in
// app/ depend on these and on domain/, never on an adapter.
//
// driving.go holds what callers use: Notifier, Inbox, Admin, Dispatcher and
// Jobs. This file holds what the engine uses: the delivery queue, digest windows
// and maintenance operations, the persist and read paths, the inbox, preferences
// and suppressions, which adapters/driven/postgres implements as plain SQL, the
// channels and counters, and the catalog, whose implementation lands with its own
// task. The Go declarations are normative;
// specs/001-notification-core/contracts/notification-ports.md explains them.
//
// An interface has no behaviour to test. It is the seam the contract suites are
// written against, and each implementation asserts it at compile time:
//
//	var _ ports.Queue = (*Store)(nil)
package ports

import (
	"context"
	"time"

	"github.com/truongpx396/intel-notification/domain"
)

// Queue is the delivery queue's state machine (D19, D20, D25). Every method that
// takes a Claim is FENCED: it changes state only while the claim's lease token is
// current, and reports ok=false — having written nothing — when the lease was
// lost to another claimer. A caller that gets ok=false must drop the delivery:
// the row's current holder owns it.
type Queue interface {
	// Claim leases up to max due deliveries in one shard, skipping rows another
	// claimer holds. Each claim counts as an attempt, so a delivery that crashes
	// its worker every time still reaches the ceiling.
	Claim(ctx context.Context, shard domain.Shard, max int, lease time.Duration) ([]domain.Claim, error)

	// Retry records a transient failure: the delivery is due again at next, and
	// the lease is released.
	Retry(ctx context.Context, c domain.Claim, next time.Time, lastError string) (ok bool, err error)

	// Defer records a quota or quiet-hours deferral: due again at until, and the
	// claim's attempt is given back, so deferral never walks a delivery into the
	// dead-letter table.
	Defer(ctx context.Context, c domain.Claim, until time.Time, reason string) (ok bool, err error)

	// Finish is the terminal transition: in one transaction it removes the queue
	// row, appends it to the delivery history, and — as f.Disposition says —
	// writes a dead letter and enqueues the next fallback channel. The store
	// decides none of that itself (D37).
	Finish(ctx context.Context, c domain.Claim, f domain.Finish) (ok bool, err error)

	// BindAddresses pins an unbound claim to its resolved addresses. One address
	// binds in place and the claim stays held; several replace the row with one
	// unleased row per address, recorded as fanned_out. keys[i] is addrs[i]'s
	// domain.AddressKey. An empty addrs is an error: finish as no_address instead.
	BindAddresses(ctx context.Context, c domain.Claim, addrs []domain.Address, keys []string) (b domain.Binding, ok bool, err error)

	// DeferTenantChannel moves a tenant's whole due backlog on one channel to
	// until, so a tenant that exhausted its quota stops occupying the head of
	// every shard (D24). Rows under a live lease are left to their claimer.
	DeferTenantChannel(ctx context.Context, realm domain.Realm, t domain.Tenant, ch domain.ChannelKind, until time.Time) (int, error)

	// Cancel withdraws one notification: its inbox row is marked canceled and
	// every pending delivery no claimer holds becomes canceled. Deliveries under
	// a live lease are reported as in flight, never recorded as canceled (D29).
	Cancel(ctx context.Context, id domain.Identity, idemKey string) (domain.CancelReceipt, error)
}

// Digests holds coalescing windows (D4).
type Digests interface {
	// AppendDigest folds a notification into its recipient's open window for
	// (topic, channel), opening one if none is open and sealing it at max
	// members. Returns the window id.
	AppendDigest(ctx context.Context, m domain.DigestMember, window time.Duration, max int) (string, error)

	// DueDigests lists windows in one shard whose flush time has passed.
	DueDigests(ctx context.Context, shard domain.Shard, max int) ([]string, error)

	// FlushDigest seals a window and enqueues its one delivery. A second call is
	// a no-op that returns false, so a duplicate tick never sends two digests.
	FlushDigest(ctx context.Context, windowID string) (queued bool, err error)
}

// Maintenance holds the single-owner jobs' operations (D11, D21, D22, D35).
type Maintenance interface {
	// TryLeaseJob takes or renews the lease for a scheduled job. True when owner
	// now holds it; false while another owner's lease is live. Every grant, the
	// holder's renewal included, records the instant as the job's last start, and a
	// refusal records nothing, so a stale-job alarm can read how long ago any worker
	// last ran it (D50).
	TryLeaseJob(ctx context.Context, job, owner string, ttl time.Duration) (bool, error)

	// FinishJob records the instant as the job's last finish, but only when owner is the
	// job's current owner: a worker whose lease went to another does not claim the run of the
	// one that has it, and the ask is then a no-op and not an error. A worker calls it when
	// its run ended without a fault and without losing the lease, so a job that takes its
	// lease and fails every run keeps a last finish that ages, which is what tells it from a
	// healthy one (D52). It does not release the lease.
	FinishJob(ctx context.Context, job, owner string) error

	// RehomeShards folds rows in shards >= shards into live ones, after the
	// shard count is lowered. Safe while claimers run.
	RehomeShards(ctx context.Context, shards int) (int, error)

	// ExpireIdem deletes up to batch idempotency keys created before olderThan.
	ExpireIdem(ctx context.Context, olderThan time.Time, batch int) (int, error)

	// ExpireDigests deletes up to batch flushed windows older than olderThan
	// whose delivery has finished.
	ExpireDigests(ctx context.Context, olderThan time.Time, batch int) (int, error)

	// Erase removes one recipient's personal data from every table that holds
	// it, in one transaction, and records the erasure by hash. Suppressions are
	// kept: they hold address hashes, and dropping them would resume mailing
	// someone who complained. Returns rows removed per table.
	Erase(ctx context.Context, id domain.Identity) (map[string]int, error)

	// IdemKeys lists up to limit of the identity's idempotency keys that sort after
	// `after` (all of them when after is empty), in ascending bytewise order, so a
	// caller pages through them by passing the last key it was given. It is what lets
	// an erasure name the pre-check entries to forget before the guard rows they
	// mirror are gone (D51). limit must be positive.
	IdemKeys(ctx context.Context, id domain.Identity, after string, limit int) ([]string, error)

	// EnsurePartitions creates each missing monthly partition of the
	// range-partitioned tables, for months months from the one containing from,
	// and scopes every new notifications partition (D17). Returns the partitions
	// created; a second run creates none.
	EnsurePartitions(ctx context.Context, from time.Time, months int) ([]string, error)

	// ReplayDeadLetter re-drives one dead letter, once: in one statement it records
	// replayed_at on the dead letter and enqueues a fresh delivery from the queue row it
	// kept, so a second call, and a concurrent one, enqueue nothing and return false. The
	// fresh delivery has its attempts reset, no lease, and no fallback chain (the chain ran
	// when the delivery was dead-lettered); it keeps its bound address, so the channel
	// dedupes it on the same key, and its deadline, so a message that has expired is not
	// sent late. A dead letter of another realm, or none at all, is
	// domain.ErrUnknownDeadLetter; one that came from the bus has no queue row to
	// re-drive here and is domain.ErrNotReplayable.
	ReplayDeadLetter(ctx context.Context, realm domain.Realm, deadLetterID string) (replayed bool, err error)

	// CheckPartitions reports, from the catalog alone, each range-partitioned
	// table with no partition covering the month containing at or the next one,
	// and notifications or any of its partitions that recipient scoping does not
	// hold on. It changes nothing; the report is what the notify.partition.missing
	// and notify.partition.unscoped alarms fire on.
	CheckPartitions(ctx context.Context, at time.Time) (domain.PartitionHealth, error)

	// RetirePartitions drops each partition of table whose whole range lies before
	// before, oldest first, and returns their names; it retires a partition and never a
	// row, so it is a catalog operation and not a purge (NR-022, D33). table is one of
	// domain.TableNotifications, TableDeliveries and TableDeadLetters, and any other is
	// an error. A partition that is still in range, a default partition and one with no
	// upper bound are never retired. It waits only briefly for the lock a drop needs and
	// skips a partition it cannot lock, which the next call finds again (D47), so a long
	// transaction delays retention and never stalls the inbox. Nothing references an
	// aged partition (D6), so a pending delivery or a dead letter that names a retired
	// notification is not an obstacle: the dispatcher finishes the delivery as canceled.
	RetirePartitions(ctx context.Context, table string, before time.Time) ([]string, error)

	// ExpireBroadcasts deletes up to batch completed broadcasts that finished before
	// olderThan. A broadcast still pending is never deleted, whatever its age.
	ExpireBroadcasts(ctx context.Context, olderThan time.Time, batch int) (int, error)

	// DatabaseConditions reads, in one round trip and changing nothing, the settings and
	// the activity of the database the queue lives in that NR-037 asks to be reported:
	// max_wal_size, the connected role's timeouts, the oldest transaction that pins
	// vacuum, the WAL written and the checkpoints taken. It judges none of it
	// (domain.AssessDatabase does), and a condition it cannot read is a fault to return.
	DatabaseConditions(ctx context.Context) (domain.DatabaseConditions, error)

	// QueueDepth is the deliveries waiting in the queue, per shard, for the gauge a
	// backlog is watched by (domain.MetricQueueDepth). A shard with none is absent. It is
	// a read of its own, so that a role that cannot read the queue still gets its
	// database's conditions.
	QueueDepth(ctx context.Context) (map[domain.Shard]int64, error)
}

// Store is the persist and read path: what Notify writes and what a claim
// delivers from.
type Store interface {
	// PersistAndEnqueue writes, in one transaction and under the identity's
	// transaction-local scope (D17): the notify_idem guard first (a conflict is a
	// replay, and nothing else is written), the inbox row, one queue row per
	// immediate or deferred delivery, one digest append per digested channel, and
	// one dropped_quota record per dropped channel. tx is nil for Notify, which
	// opens and commits its own transaction; for NotifyTx it is the caller's,
	// used as-is and never committed or rolled back here (D28).
	PersistAndEnqueue(ctx context.Context, tx Tx, id domain.Identity, n domain.Notification, plan domain.DeliveryPlan) (domain.Receipt, error)

	// Load reads what a claim delivers — the notification, or a digest's
	// members — scoped to the claim's identity. Canceled members are omitted.
	// canceled is true when the notification is canceled, or when every member
	// of a digest is, so the dispatcher finishes it as canceled instead of
	// sending it.
	Load(ctx context.Context, c domain.Claim) (n *domain.Notification, digest []domain.Notification, canceled bool, err error)

	// Status reads one notification's deliveries by channel and address: those
	// still pending, those finished, and, for a digested channel, the window's.
	// Found is false when the key is unknown to this identity or has passed out of
	// the idempotency window.
	Status(ctx context.Context, id domain.Identity, idemKey string) (domain.NotificationStatus, error)

	// CreateBroadcast records a broadcast, idempotently on (realm, tenant, key): a replay is
	// Applied=false with the first call's id, and changes nothing (NR-020).
	CreateBroadcast(ctx context.Context, realm domain.Realm, b domain.BroadcastRequest) (domain.BroadcastReceipt, error)

	// LeaseBroadcast takes the oldest pending broadcast no live lease holds, at its cursor, or
	// nil when there is none. The lease covers ONE page: the page's commit releases it, and one
	// that is never committed lapses (D53).
	LeaseBroadcast(ctx context.Context, lease time.Duration) (*domain.BroadcastJob, error)

	// CommitBroadcastPage persists a page's notifications together with the cursor advance, in
	// one transaction, so a crash resumes at the next page and notifies nobody twice (D7). The
	// fence comes first: it returns domain.ErrBroadcastLeaseLost, having written nothing, when
	// the job's lease token is not the broadcast's or the broadcast is not pending. It refuses
	// the whole page when an item is not keyed by domain.BroadcastMemberKey(job.Request.IdemKey,
	// its recipient), when an item is not for the broadcast's tenant, and when the page is not
	// the last and nextCursor is empty, because an empty cursor is where a broadcast starts.
	CommitBroadcastPage(ctx context.Context, job domain.BroadcastJob, page []domain.PageItem, nextCursor string, done bool) error

	// RecordProviderStatus records a provider's delivery callback against the
	// delivery it concerns, found by channel and provider message id (NR-032). A
	// message id is the provider's, so two channels may use the same one: it never
	// matches across channels. It returns domain.ErrUnknownDelivery, having written
	// nothing, when no delivery matches.
	RecordProviderStatus(ctx context.Context, ch domain.ChannelKind, providerMessageID, status string) error
}

// InboxStore is the recipient read and write path. Every call runs under the
// identity's scope, and sees only what the inbox shows: a notification that is
// inbox-visible, not canceled, and whose send time has passed (D26, D29). One
// that is none of those is, to every method here, as if it did not exist.
type InboxStore interface {
	// List returns a page of the identity's notifications, newest first. A zero or
	// negative q.Limit takes a default, and a large one is capped. q.Cursor is a
	// NextCursor from an earlier page; one the store did not issue is
	// domain.ErrInvalidCursor. Title and Body are the stored fallback copy: the
	// Inbox use-case renders from the template (D27).
	List(ctx context.Context, id domain.Identity, q domain.ListQuery) (domain.Page, error)
	// Unread counts unread, visible, unarchived, uncanceled notifications, and
	// stops at limit (D15): Count never exceeds it, and Capped says there were more.
	Unread(ctx context.Context, id domain.Identity, limit int) (domain.UnreadCount, error)
	// Get returns one of the identity's notifications, or nil when it is not
	// theirs: a caller cannot tell "absent" from "someone else's".
	Get(ctx context.Context, id domain.Identity, notificationID string) (*domain.Notification, error)
	// MarkSeen marks every notification created at or before the instant seen. It
	// leaves read and archived alone (D26).
	MarkSeen(ctx context.Context, id domain.Identity, before time.Time) error
	// MarkRead, MarkAllRead and Archive each change one state and leave the other
	// two alone, and are idempotent: a state already set keeps the time it was set.
	// MarkRead and Archive return domain.ErrNotFound, having changed nothing, when
	// any id is not the identity's.
	MarkRead(ctx context.Context, id domain.Identity, ids []string) error
	MarkAllRead(ctx context.Context, id domain.Identity) error
	Archive(ctx context.Context, id domain.Identity, ids []string, archived bool) error
}

// PreferenceStore resolves recipient, then tenant, then topic default (D30).
type PreferenceStore interface {
	Resolve(ctx context.Context, id domain.Identity, topic domain.Topic, def domain.TopicDef) ([]domain.ResolvedPreference, error)
	Schedule(ctx context.Context, id domain.Identity) (domain.DeliverySchedule, error)
	// ResolveMany is Resolve for each of ids, in the order given, read together: a
	// page of a broadcast does not cost a round trip for every recipient.
	ResolveMany(ctx context.Context, ids []domain.Identity, topic domain.Topic, def domain.TopicDef) ([][]domain.ResolvedPreference, error)
	// ScheduleMany is Schedule for each of ids, in the order given, read together.
	ScheduleMany(ctx context.Context, ids []domain.Identity) ([]domain.DeliverySchedule, error)
	Set(ctx context.Context, id domain.Identity, p []domain.Preference) error
	SetSchedule(ctx context.Context, id domain.Identity, s domain.DeliverySchedule) error
	SetTenant(ctx context.Context, realm domain.Realm, p domain.TenantPreference) error
	// SetTenants is SetTenant for many rows, all of them or none. A later row for the same tenant, topic and
	// channel replaces an earlier one.
	SetTenants(ctx context.Context, realm domain.Realm, ps []domain.TenantPreference) error
}

// OperatorStore is what an operator reads (T044b, D70). Every method is bounded to one realm, by its
// argument or by the identity's: the queue, the history and the dead letters are tables only workers
// read, with no row-level security, so the realm is in every statement's predicate. A recipient's inbox
// rows are read under that recipient's own scope (D17). A cursor this store did not issue is
// domain.ErrInvalidCursor. Nothing here writes.
type OperatorStore interface {
	// DeadLetters lists realm's dead letters, newest first. It returns no payload and no address.
	DeadLetters(ctx context.Context, realm domain.Realm, f domain.DeadLetterFilter) (domain.DeadLetterPage, error)
	// DeadLetterCounts counts the dead letters nobody replayed, by reason and channel, of one tenant or,
	// for the zero Tenant, of them all.
	DeadLetterCounts(ctx context.Context, realm domain.Realm, t domain.Tenant) ([]domain.DeadLetterCount, error)
	// Deliveries lists realm's finished deliveries, the latest first.
	Deliveries(ctx context.Context, realm domain.Realm, f domain.DeliveryFilter) (domain.DeliveryPage, error)
	// RecipientHistory lists what one recipient was sent, newest first, with where each delivery of each
	// notification stands, all from one snapshot.
	RecipientHistory(ctx context.Context, id domain.Identity, q domain.HistoryQuery) (domain.RecipientHistory, error)
	// TenantPreferences returns what was set for a tenant, sorted by topic then channel.
	TenantPreferences(ctx context.Context, realm domain.Realm, t domain.Tenant) ([]domain.TenantPreference, error)
}

// TopicRegistry holds topic defaults: in code in library mode, in
// notification_topics in service mode. It is realm-aware because one service
// serves several realms (NR-017).
type TopicRegistry interface {
	Lookup(ctx context.Context, realm domain.Realm, topic domain.Topic) (domain.TopicDef, bool, error)
	// List names every topic registered in the realm, sorted. A preferences screen is drawn from it:
	// a recipient can choose only among the topics there are.
	List(ctx context.Context, realm domain.Realm) ([]domain.Topic, error)
}

// TopicWriter registers the topics a TopicRegistry reads: in service mode, a row in
// notification_topics managed through the Catalog API, so adding a topic is a call and not a
// deployment (NR-017, D31).
type TopicWriter interface {
	// UpsertTopic registers topic in realm, replacing an earlier registration whole. A registration
	// that does not validate (domain.ValidateTopicRegistration) is refused with a
	// *domain.ValidationError and nothing is stored.
	UpsertTopic(ctx context.Context, realm domain.Realm, topic domain.Topic, def domain.TopicDef) error
}

// TemplateWriter stores the templates a TemplateRenderer renders (D27, D55).
type TemplateWriter interface {
	// PutTemplate stores t as a new, inactive version of its (realm, tenant, ref, channel, locale) and
	// returns it with the version number the store assigned: one more than the highest stored. An
	// inactive version renders for nobody, so an edit reaches no delivery until it is activated.
	// A template that does not validate (domain.Template.Validate) wraps domain.ErrInvalidTemplate
	// and nothing is stored, and the version number is not used.
	PutTemplate(ctx context.Context, realm domain.Realm, t domain.Template) (domain.Template, error)

	// ActivateTemplate makes v the one version of its template that renders, and the one before it stops, in
	// one transaction: a render sees the old version or the new one and never neither. It returns the
	// version now active. It returns domain.ErrUnknownTemplate, having changed nothing, when no such
	// version is stored in the realm.
	ActivateTemplate(ctx context.Context, realm domain.Realm, v domain.TemplateVersion) (domain.Template, error)
}

// AddressWriter stores the addresses an AddressBook resolves (NR-028, D31). Addresses are a
// recipient's personal data, so a write runs under the identity's scope like the inbox does.
type AddressWriter interface {
	// PutAddresses replaces id's addresses on ch with addrs, in one transaction: an address not in addrs is
	// removed, one already stored keeps its row and takes the new locale, timezone and meta. keys[i]
	// is addrs[i]'s domain.AddressKey, which the caller computes with the channel's normalization,
	// as Queue.BindAddresses is given its keys; two with one key are an error, and nothing is
	// stored. An empty addrs removes them all.
	PutAddresses(ctx context.Context, id domain.Identity, ch domain.ChannelKind, addrs []domain.Address, keys []string) error
}

// TemplateRenderer is the one home of copy, locale and branding (NR-019, D27).
type TemplateRenderer interface {
	// Render returns domain.ErrNoTemplate when nothing matches after locale
	// fallback (language tag, then language, then the default locale); the
	// dispatcher then uses the notification's fallback title and body, or records
	// "rejected" when there are none.
	Render(ctx context.Context, r domain.RenderRequest) (domain.RenderedContent, error)
}

// AddressBook resolves an identity to its addresses on one channel: zero, one or
// many (D25).
type AddressBook interface {
	Resolve(ctx context.Context, id domain.Identity, ch domain.ChannelKind) ([]domain.Address, error)
}

// AudienceResolver expands a host audience selector, in pages (D7).
type AudienceResolver interface {
	Resolve(ctx context.Context, realm domain.Realm, t domain.Tenant, audience, cursor string) (
		recipients []domain.Recipient, nextCursor string, err error)
}

// SuppressionStore is consulted by the dispatcher before every delivery, for
// every channel (D13). Its keys are address hashes, never addresses (D35).
type SuppressionStore interface {
	Suppressed(ctx context.Context, realm domain.Realm, ch domain.ChannelKind, addressHash []byte) (bool, error)
	// Suppress records an address as dead until `until`; the zero time is
	// permanent (D14).
	Suppress(ctx context.Context, realm domain.Realm, ch domain.ChannelKind, addressHash []byte,
		reason domain.SuppressionReason, until time.Time) error
}

// QuotaCounter is the hot per-(realm, tenant, channel) budget (D5, D24). Losing
// its state resets budgets: it fails open on quota, never on correctness.
type QuotaCounter interface {
	// Peek reports whether the budget is exhausted without consuming any of it.
	Peek(ctx context.Context, k domain.QuotaKey) (exhausted bool, resetAt time.Time, err error)
	// Take consumes one unit of the budget if any is left.
	Take(ctx context.Context, k domain.QuotaKey) (allowed bool, resetAt time.Time, err error)
	// Refund gives back one unit an allowed Take counted, for an attempt that sent
	// nothing (D63). resetAt is what that Take returned: it names the window the unit
	// came from, so a window that has since ended is not credited. A zero resetAt is a
	// Take that counted nothing, and Refund does nothing.
	Refund(ctx context.Context, k domain.QuotaKey, resetAt time.Time) error
}

// QuotaPolicies reads what a (realm, tenant, channel) budget says to do when it
// is spent: the on_exhausted column of channel_quotas, with the realm-wide row as
// the default for a tenant with none of its own (D5). It is configuration, not
// counter state, so losing Redis does not reset it. An implementation answers
// domain.QuotaDefer for a key nothing configures, and the planner treats a nil
// QuotaPolicies the same way: deferring discards nothing, and dropping can.
type QuotaPolicies interface {
	Policy(ctx context.Context, k domain.QuotaKey) (domain.QuotaPolicy, error)
}

// QuotaLimits reads a budget's ceilings: channel_quotas.max_per_hour and max_per_day,
// with the realm-wide row as the default for a tenant with none of its own, and a
// tenant's own row overriding it (D5). ok is false when nothing configures the key, which
// is an unlimited budget. Like QuotaPolicies it is configuration, held in a table and not
// in the counter, so losing Redis does not reset it, and a counter that cannot read it
// does not turn quotas off for a tenant it has already read.
type QuotaLimits interface {
	Limits(ctx context.Context, k domain.QuotaKey) (limits domain.QuotaLimits, ok bool, err error)
}

// PreCheck is the optional fast duplicate check (D18). A nil PreCheck means
// every Notify takes the durable path and stays correct. Its keys are the
// durable guard's key space, hashed, and it can only ever miss.
type PreCheck interface {
	// Seen returns the entry Remember stored under key, if it still holds one.
	Seen(ctx context.Context, key string) (entry string, ok bool, err error)
	// Remember is called after commit only, and never for NotifyTx. The entry is the
	// engine's own (domain.PreCheckEntry): what stores it keeps it as it is.
	Remember(ctx context.Context, key, entry string, ttl time.Duration) error
	// Forget removes the entries under keys, so a key whose guard row has been erased
	// no longer answers "replay" for a notification that is gone (D51). A key it does
	// not hold is not an error, and neither is an empty list. Like Seen and Remember it
	// treats a fault in its store as nothing to do, and says so to whoever watches it:
	// an entry it could not remove lapses with its ttl.
	Forget(ctx context.Context, keys []string) error
}

// StreamPublisher carries the live nudge (D16): a notification id on the stream
// keyed by the hash of the identity, and nothing else. It is at-most-once, so a
// nudge nobody hears is not an error. An error that wraps domain.ErrPermanent is one
// no retry fixes, and the in-app channel reports Rejected for it; any other error is
// transient.
type StreamPublisher interface {
	Publish(ctx context.Context, id domain.Identity, notificationID string) error
}

// StreamSubscriber is the relay's end of the live stream (D16): the nudges published to one
// identity. The relay is a driving adapter and cannot reach the Redis adapter, so it stands on
// this port. The identity it subscribes as is the authenticated session's, never one a client
// supplied.
type StreamSubscriber interface {
	// Subscribe returns once the subscription is established, so a nudge published after it
	// returns is heard. A nudge published before it is not replayed: the stream keeps no
	// history (D15). An identity with an empty component wraps domain.ErrPermanent.
	Subscribe(ctx context.Context, id domain.Identity) (Subscription, error)
}

// Subscription is one relay's live view of one identity's nudges.
type Subscription interface {
	// IDs delivers the notification id of each nudge, in the order published, and is closed
	// when the subscription ends: its context ended, it was closed, or the connection could
	// not be kept.
	IDs() <-chan string
	// Close ends the subscription and returns once it has stopped, with IDs closed. It is
	// safe to call more than once.
	Close() error
}

// ProviderStore reads which provider backs each channel: the rows of channel_providers a deployment has
// enabled, across every realm it serves (D29, D31). It is configuration an operator writes, and what the
// channel registry of service mode is built from.
type ProviderStore interface {
	// Providers lists every enabled provider, ordered by realm, tenant, channel and priority. A row's
	// credential is its reference and never the credential.
	Providers(ctx context.Context) ([]domain.ChannelProvider, error)
}

// SecretResolver turns a secret reference (env:NAME, file:/run/secrets/key, a secret-manager URI) into
// the credential it names. An error never carries the credential, nor anything read from where it lives
// beyond what the reference itself says.
type SecretResolver interface {
	Resolve(ctx context.Context, ref string) (string, error)
}

// PoisonSink records a message the bus ingest gave up on, as a dead letter with source "bus" and reason
// "poison" (NR-035). It is idempotent on the message's key: a message redelivered while it was being parked
// is recorded once. A message that names a tenant and recipient is recorded under them, with its body, so
// that an erasure finds it; one that does not name both keeps only its body's hash and size (D35).
type PoisonSink interface {
	RecordPoison(ctx context.Context, m domain.PoisonMessage) error
}

// Channel is one delivery target. Adding one is implementing this and
// registering it, never an edit to fan-out, persistence, preferences,
// deduplication or the schema (NR-016).
type Channel interface {
	Kind() domain.ChannelKind

	// Deliver sends one delivery to one address. It must be idempotent on
	// d.IdemKey at the level Capabilities().Dedup declares. It reports a dead
	// address as Suppressed and a permanent refusal as Rejected, never as an
	// error; a returned error means an infrastructure fault and is treated as
	// Retry.
	//
	// Rejected is a verdict on the message: any provider would refuse it. A
	// provider's own trouble, a revoked key, an unverified domain, a refused
	// sender, is Retry, so a failover channel can route around it and an operator
	// sees the last error when the ceiling is reached (D41). A channel with no
	// address (Capabilities().NeedsAddress false) never reports Suppressed: there is
	// no address to be dead, and the engine would suppress the empty address hash
	// for the realm (D13). A Rejected carries a Detail, which is the dead letter's
	// last error.
	//
	// It does not check suppressions (the dispatcher does, for every channel: D13)
	// and does not retry internally (the dispatcher owns backoff: retrying inside
	// a channel defeats the jitter that prevents a thundering herd: D10).
	Deliver(ctx context.Context, d domain.Delivery) (domain.DeliveryResult, error)

	Capabilities() domain.ChannelCapabilities
}

// AddressNormalizer is optional: a channel that implements it defines address
// equality (lowercase an email domain, E.164 a number), and its output is what
// domain.AddressKey and domain.SuppressionHash hash.
type AddressNormalizer interface {
	NormalizeAddress(value string) string
}

// ChannelRegistry maps a ChannelKind to its Channel. Register is a wiring-time
// call.
type ChannelRegistry interface {
	Register(c Channel)
	Get(kind domain.ChannelKind) (Channel, bool)
	Kinds() []domain.ChannelKind
}

// Clock is the engine's source of time. Tests inject a fake one, so nothing
// sleeps.
type Clock interface {
	Now() time.Time
}

// SystemClock is the wall clock: the Clock of everything that was given none.
type SystemClock struct{}

// Now implements Clock.
func (SystemClock) Now() time.Time { return time.Now() }

// IDSource issues identifiers: UUIDv7 by default, so they sort by creation time.
type IDSource interface {
	New() string
}

// Metrics counts the events an operator alarms on (docs/operations.md). The names
// are domain constants (domain.MetricLeaseLost, domain.MetricDeadLetter), so a
// dashboard and a test read the same words. A nil Metrics counts nothing.
type Metrics interface {
	// Inc adds one to the counter called name, for the given labels. Labels are a
	// small closed set (a channel kind, a reason), never a tenant or a recipient:
	// they become a time series each.
	Inc(name string, labels map[string]string)
}

// GaugeMetrics is the optional second half of Metrics: a Metrics that implements it is
// also given the levels that are not counts, such as the age of the oldest open
// transaction (domain.MetricDBOldestXminAge). A Metrics that does not is simply not
// given them, and the engine does not say so: a counter cannot hold a level.
type GaugeMetrics interface {
	Metrics
	// Gauge sets the gauge called name, for the given labels, to value.
	Gauge(name string, value float64, labels map[string]string)
}

// TimedMetrics is the optional part of Metrics that holds durations, for a histogram
// (domain.MetricClaimDuration, the surfaces' latencies). A Metrics that does not
// implement it observes nothing.
type TimedMetrics interface {
	Metrics
	// Observe records that what name measures took d, for the given labels.
	Observe(name string, d time.Duration, labels map[string]string)
}

// StepHook is called as the dispatcher reaches each of its nine steps, before the
// step does its work (domain.DispatchStep). It exists so a test can stand in for a
// worker that is held at a step, or that dies there: an implementation may block,
// or panic. Production wiring leaves it nil.
type StepHook interface {
	Reach(ctx context.Context, step domain.DispatchStep)
}

// Waker is told that work is due, so an idle dispatcher claims at once instead of
// at its next poll. The Notifier calls it after a Notify commits in a process that
// also runs a dispatcher (D22). It never blocks and carries no data: a missed wake
// costs one poll interval, never a delivery.
type Waker interface {
	Wake()
}

// WakeSource is the optional LISTEN end of D22: it signals when another session
// committed work. It is a latency optimisation over polling and never the
// guarantee, so it may fail, and a dispatcher that loses it polls alone until it
// can listen again.
type WakeSource interface {
	// Listen returns a channel that receives a value after work was committed
	// somewhere. Signals coalesce: one value may stand for many commits. The channel
	// is closed when ctx ends or the connection behind it is lost.
	Listen(ctx context.Context) (<-chan struct{}, error)
}
