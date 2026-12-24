package postgres

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/ports"
)

// Operator implements ports.OperatorStore over one pool: what an operator reads (T044b, D70).
//
// notification_outbox, notification_deliveries and dead_letters are tables only workers read: no
// row-level security holds them to a tenant or a realm, so every statement here states the realm as its
// first condition, and each list's test reads another realm's rows to see them absent. A recipient's
// notifications are under row-level security, and are read under that recipient's own scope.
type Operator struct {
	pool *pgxpool.Pool
	settings
}

var _ ports.OperatorStore = (*Operator)(nil)

// NewOperator returns an Operator over pool.
func NewOperator(pool *pgxpool.Pool, opts ...Option) *Operator {
	return &Operator{pool: pool, settings: newSettings(opts)}
}

// conditions collects a WHERE clause with its arguments, so every value travels as a parameter and the
// text holds only what is written in this file.
type conditions struct {
	where []string
	args  []any
}

// and adds cond, in which each "?" stands for the next of args.
func (c *conditions) and(cond string, args ...any) {
	for _, a := range args {
		cond = strings.Replace(cond, "?", c.param(a), 1)
	}
	c.where = append(c.where, cond)
}

// param adds one argument and returns its placeholder.
func (c *conditions) param(a any) string {
	c.args = append(c.args, a)
	return "$" + strconv.Itoa(len(c.args))
}

func (c *conditions) String() string { return strings.Join(c.where, " AND ") }

// page is the condition that continues a list newest first, after the row cursor names.
func (c *conditions) page(column, cursor string) error {
	if cursor == "" {
		return nil
	}
	at, id, err := decodeCursor(cursor)
	if err != nil {
		return err
	}
	c.and("("+column+", id) < (?::timestamptz, ?::uuid)", at, id)
	return nil
}

// utcOrZero is a nullable column's instant, in UTC; the zero time for none.
func utcOrZero(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.UTC()
}

// ---------------------------------------------------------------------------- dead letters

// deadLetterColumns reads nothing of a payload but the three fields of the queue row a dead delivery kept:
// not its address, and nothing of a bus message, which is whatever a producer published.
const deadLetterColumns = `
SELECT id::text, coalesce(tenant_kind, ''), coalesce(tenant_id, ''), coalesce(recipient_kind, ''), coalesce(recipient_id, ''),
       source, reason, coalesce(channel, ''),
       CASE WHEN source = 'outbox' THEN coalesce(payload ->> 'topic', '') ELSE '' END,
       CASE WHEN source = 'outbox' THEN coalesce(payload ->> 'priority', '') ELSE '' END,
       coalesce(notification_id::text, ''), attempts, last_error, created_at, replayed_at,
       CASE WHEN source = 'outbox' THEN (payload ->> 'deliver_before')::timestamptz END
  FROM dead_letters`

// DeadLetters implements ports.OperatorStore.
func (o *Operator) DeadLetters(ctx context.Context, realm domain.Realm, f domain.DeadLetterFilter) (domain.DeadLetterPage, error) {
	var c conditions
	c.and("realm = ?", string(realm))
	if f.Tenant != (domain.Tenant{}) {
		c.and("tenant_kind = ? AND tenant_id = ?", f.Tenant.Kind, f.Tenant.ID)
	}
	if f.Channel != "" {
		c.and("channel = ?", string(f.Channel))
	}
	if f.Reason != "" {
		c.and("reason = ?", f.Reason)
	}
	if !f.IncludeReplayed {
		c.and("replayed_at IS NULL")
	}
	if err := c.page("created_at", f.Cursor); err != nil {
		return domain.DeadLetterPage{}, err
	}
	limit := domain.PageSize(f.Limit)
	sql := deadLetterColumns + " WHERE " + c.String() + " ORDER BY created_at DESC, id DESC LIMIT " + c.param(limit+1)

	rows, err := o.pool.Query(ctx, sql, c.args...)
	if err != nil {
		return domain.DeadLetterPage{}, fmt.Errorf("list dead letters: %w", err)
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.DeadLetter, error) {
		var d domain.DeadLetter
		var channel, topic, priority string
		var created time.Time
		var replayed, before *time.Time
		err := row.Scan(&d.ID, &d.Tenant.Kind, &d.Tenant.ID, &d.Recipient.Kind, &d.Recipient.ID, &d.Source, &d.Reason,
			&channel, &topic, &priority, &d.NotificationID, &d.Attempts, &d.LastError, &created, &replayed, &before)
		d.Channel, d.Topic, d.Priority = domain.ChannelKind(channel), domain.Topic(topic), domain.Priority(priority)
		d.CreatedAt, d.ReplayedAt, d.DeliverBefore = created.UTC(), utcOrZero(replayed), utcOrZero(before)
		return d, err
	})
	if err != nil {
		return domain.DeadLetterPage{}, fmt.Errorf("list dead letters: %w", err)
	}
	var page domain.DeadLetterPage
	if page.Items = items; len(items) > limit { // one row past the page says there is a next one
		page.Items = items[:limit]
		last := page.Items[limit-1]
		page.NextCursor = encodeCursor(last.CreatedAt, last.ID)
	}
	return page, nil
}

// DeadLetterCounts implements ports.OperatorStore: the runbook's first step (docs/operations.md).
func (o *Operator) DeadLetterCounts(ctx context.Context, realm domain.Realm, t domain.Tenant) ([]domain.DeadLetterCount, error) {
	var c conditions
	c.and("realm = ?", string(realm))
	c.and("replayed_at IS NULL")
	if t != (domain.Tenant{}) {
		c.and("tenant_kind = ? AND tenant_id = ?", t.Kind, t.ID)
	}
	rows, err := o.pool.Query(ctx, `SELECT reason, coalesce(channel, ''), count(*) FROM dead_letters WHERE `+c.String()+
		` GROUP BY reason, channel ORDER BY reason COLLATE "C", coalesce(channel, '') COLLATE "C"`, c.args...)
	if err != nil {
		return nil, fmt.Errorf("count dead letters: %w", err)
	}
	counts, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.DeadLetterCount, error) {
		var n domain.DeadLetterCount
		var channel string
		err := row.Scan(&n.Reason, &channel, &n.Count)
		n.Channel = domain.ChannelKind(channel)
		return n, err
	})
	if err != nil {
		return nil, fmt.Errorf("count dead letters: %w", err)
	}
	return counts, nil
}

// ---------------------------------------------------------------------------- delivery history

const deliveryColumns = `
SELECT id::text, coalesce(notification_id::text, ''), coalesce(digest_id::text, ''), tenant_kind, tenant_id,
       recipient_kind, recipient_id, topic, channel, outcome, attempts, deferrals,
       coalesce(provider_message_id, ''), coalesce(provider_status, ''), coalesce(detail, ''),
       quiet_hours_override, completed_at
  FROM notification_deliveries`

// Deliveries implements ports.OperatorStore. A period prunes to the partitions it names.
func (o *Operator) Deliveries(ctx context.Context, realm domain.Realm, f domain.DeliveryFilter) (domain.DeliveryPage, error) {
	var c conditions
	c.and("realm = ?", string(realm))
	if f.Tenant != (domain.Tenant{}) {
		c.and("tenant_kind = ? AND tenant_id = ?", f.Tenant.Kind, f.Tenant.ID)
	}
	if f.Recipient != (domain.Recipient{}) {
		c.and("recipient_kind = ? AND recipient_id = ?", f.Recipient.Kind, f.Recipient.ID)
	}
	if f.Channel != "" {
		c.and("channel = ?", string(f.Channel))
	}
	if f.Outcome != "" {
		c.and("outcome = ?", string(f.Outcome))
	}
	if !f.Since.IsZero() {
		c.and("completed_at >= ?", f.Since)
	}
	if !f.Until.IsZero() {
		c.and("completed_at < ?", f.Until)
	}
	if err := c.page("completed_at", f.Cursor); err != nil {
		return domain.DeliveryPage{}, err
	}
	limit := domain.PageSize(f.Limit)
	sql := deliveryColumns + " WHERE " + c.String() + " ORDER BY completed_at DESC, id DESC LIMIT " + c.param(limit+1)

	rows, err := o.pool.Query(ctx, sql, c.args...)
	if err != nil {
		return domain.DeliveryPage{}, fmt.Errorf("list deliveries: %w", err)
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.DeliveryRecord, error) {
		var d domain.DeliveryRecord
		var topic, channel, outcome string
		var completed time.Time
		err := row.Scan(&d.ID, &d.NotificationID, &d.DigestID, &d.Tenant.Kind, &d.Tenant.ID, &d.Recipient.Kind,
			&d.Recipient.ID, &topic, &channel, &outcome, &d.Attempts, &d.Deferrals, &d.ProviderMessageID,
			&d.ProviderStatus, &d.Detail, &d.QuietHoursOverride, &completed)
		d.Topic, d.Channel, d.Outcome = domain.Topic(topic), domain.ChannelKind(channel), domain.TerminalOutcome(outcome)
		d.CompletedAt = completed.UTC()
		return d, err
	})
	if err != nil {
		return domain.DeliveryPage{}, fmt.Errorf("list deliveries: %w", err)
	}
	var page domain.DeliveryPage
	if page.Items = items; len(items) > limit {
		page.Items = items[:limit]
		last := page.Items[limit-1]
		page.NextCursor = encodeCursor(last.CompletedAt, last.ID)
	}
	return page, nil
}

// ---------------------------------------------------------------------------- one recipient

// The statements of a recipient's history. Each states the identity as well as running under its scope:
// the outbox, the history, the digest windows and the dead letters have no policy, so for them the
// predicate is the whole of it.
const (
	sentColumns = `
SELECT id::text, topic, priority, title, idem_key, inbox_visible, created_at, visible_from, seen_at, read_at,
       archived_at, canceled_at
  FROM notifications`

	// sentWindowsSQL finds the digest windows any of the notifications was folded into.
	sentWindowsSQL = `
SELECT id::text, channel, flushed_at IS NOT NULL, flush_at, member_ids::text[] FROM digest_buffer
 WHERE ` + identityPredicate + ` AND member_ids && $6::uuid[]`

	// $6 is the notification ids and $7 the digest window ids of the deliveries wanted.
	sentPendingSQL = `
SELECT coalesce(notification_id::text, ''), coalesce(digest_id::text, ''), channel, attempts,
       coalesce(last_error, ''), next_attempt_at
  FROM notification_outbox
 WHERE ` + identityPredicate + ` AND (notification_id = ANY($6::uuid[]) OR digest_id = ANY($7::uuid[]))`

	// A fanned_out row is the split of one delivery into one per address, which say how it went.
	sentFinishedSQL = `
SELECT id::text, coalesce(notification_id::text, ''), coalesce(digest_id::text, ''), channel, outcome, attempts,
       coalesce(detail, ''), coalesce(provider_status, ''), completed_at
  FROM notification_deliveries
 WHERE ` + identityPredicate + ` AND (notification_id = ANY($6::uuid[]) OR digest_id = ANY($7::uuid[]))
   AND outcome <> 'fanned_out'`

	// sentDeadSQL finds, among the finished deliveries, those that can still be replayed. A dead letter
	// keeps the id of the queue row it was, which is the history's.
	sentDeadSQL = `
SELECT outbox_id::text, id::text FROM dead_letters
 WHERE ` + identityPredicate + ` AND replayed_at IS NULL AND source = 'outbox' AND outbox_id = ANY($6::uuid[])`
)

// RecipientHistory implements ports.OperatorStore. It reads one snapshot, so a delivery that finishes
// meanwhile is listed as pending or as finished, never as both.
func (o *Operator) RecipientHistory(ctx context.Context, id domain.Identity, q domain.HistoryQuery) (domain.RecipientHistory, error) {
	var c conditions
	// identityPredicate's $1-$5, in the order identityArgs gives them.
	c.where, c.args = []string{identityPredicate}, identityArgs(id)
	if q.Topic != "" {
		c.and("topic = ?", string(q.Topic))
	}
	if q.IdemKey != "" {
		c.and("idem_key = ?", q.IdemKey)
	}
	if err := c.page("created_at", q.Cursor); err != nil {
		return domain.RecipientHistory{}, err
	}
	limit := domain.PageSize(q.Limit)
	sql := sentColumns + " WHERE " + c.String() + " ORDER BY created_at DESC, id DESC LIMIT " + c.param(limit+1)

	var h domain.RecipientHistory
	err := readScoped(ctx, o.pool, id, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, sql, c.args...)
		if err != nil {
			return err
		}
		items, err := pgx.CollectRows(rows, scanSent)
		if err != nil {
			return err
		}
		if h.Items = items; len(items) > limit {
			h.Items = items[:limit]
			last := h.Items[limit-1]
			h.NextCursor = encodeCursor(last.CreatedAt, last.ID)
		}
		return o.deliveriesOf(ctx, tx, id, h.Items)
	})
	if err != nil {
		return domain.RecipientHistory{}, fmt.Errorf("recipient history: %w", err)
	}
	return h, nil
}

func scanSent(row pgx.CollectableRow) (domain.RecipientNotification, error) {
	var n domain.RecipientNotification
	var topic, priority string
	var created, visible time.Time
	var seen, read, archived, canceled *time.Time
	err := row.Scan(&n.ID, &topic, &priority, &n.Title, &n.IdemKey, &n.InboxVisible, &created, &visible, &seen, &read,
		&archived, &canceled)
	n.Topic, n.Priority = domain.Topic(topic), domain.Priority(priority)
	n.CreatedAt, n.VisibleFrom = created.UTC(), visible.UTC()
	n.SeenAt, n.ReadAt, n.ArchivedAt, n.CanceledAt = utcOrZero(seen), utcOrZero(read), utcOrZero(archived), utcOrZero(canceled)
	return n, err
}

// deliveriesOf fills in each notification's deliveries: queued, waiting in a digest window, or finished.
func (o *Operator) deliveriesOf(ctx context.Context, tx pgx.Tx, id domain.Identity, items []domain.RecipientNotification) error {
	if len(items) == 0 {
		return nil
	}
	at := make(map[string]int, len(items)) // a notification's place in items
	ids := make([]string, len(items))
	for i, n := range items {
		at[n.ID], ids[i] = i, n.ID
	}
	members := map[string][]int{} // a digest window's notifications on this page
	windows := []string{}
	add := func(notification, digest string, d domain.RecipientDelivery) {
		if i, ok := at[notification]; ok {
			items[i].Deliveries = append(items[i].Deliveries, d)
		}
		for _, i := range members[digest] {
			items[i].Deliveries = append(items[i].Deliveries, d)
		}
	}
	args := func(extra ...any) []any { return append(identityArgs(id), extra...) }

	rows, err := tx.Query(ctx, sentWindowsSQL, args(ids)...)
	if err != nil {
		return err
	}
	var window, channel string
	var flushed bool
	var flushAt time.Time
	var folded []string
	if _, err := pgx.ForEachRow(rows, []any{&window, &channel, &flushed, &flushAt, &folded}, func() error {
		windows = append(windows, window)
		for _, member := range folded {
			if i, ok := at[member]; ok {
				members[window] = append(members[window], i)
			}
		}
		if !flushed { // still waiting in an open or sealed window: it has no queue row yet
			add("", window, domain.RecipientDelivery{Channel: domain.ChannelKind(channel), State: domain.StateWaitingDigest, At: flushAt.UTC()})
		}
		return nil
	}); err != nil {
		return err
	}

	rows, err = tx.Query(ctx, sentPendingSQL, args(ids, windows)...)
	if err != nil {
		return err
	}
	var notification, digest, detail string
	var attempts int
	var due time.Time
	if _, err := pgx.ForEachRow(rows, []any{&notification, &digest, &channel, &attempts, &detail, &due}, func() error {
		add(notification, digest, domain.RecipientDelivery{Channel: domain.ChannelKind(channel), State: domain.StatePending,
			Attempts: attempts, Detail: detail, At: due.UTC()})
		return nil
	}); err != nil {
		return err
	}

	type finished struct {
		row, notification, digest string
		d                         domain.RecipientDelivery
	}
	rows, err = tx.Query(ctx, sentFinishedSQL, args(ids, windows)...)
	if err != nil {
		return err
	}
	done, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (finished, error) {
		var f finished
		var channel string
		var completed time.Time
		err := row.Scan(&f.row, &f.notification, &f.digest, &channel, &f.d.State, &f.d.Attempts, &f.d.Detail,
			&f.d.ProviderStatus, &completed)
		f.d.Channel, f.d.At = domain.ChannelKind(channel), completed.UTC()
		return f, err
	})
	if err != nil {
		return err
	}
	finishedIDs := make([]string, len(done))
	for i, f := range done {
		finishedIDs[i] = f.row
	}
	rows, err = tx.Query(ctx, sentDeadSQL, args(finishedIDs)...)
	if err != nil {
		return err
	}
	dead := map[string]string{} // a finished delivery's dead letter
	var row, letter string
	if _, err := pgx.ForEachRow(rows, []any{&row, &letter}, func() error {
		dead[row] = letter
		return nil
	}); err != nil {
		return err
	}
	for _, f := range done {
		f.d.DeadLetterID = dead[f.row]
		add(f.notification, f.digest, f.d)
	}

	// By channel, and a channel's own in the order they happened.
	for i := range items {
		slices.SortStableFunc(items[i].Deliveries, func(a, b domain.RecipientDelivery) int {
			if c := strings.Compare(string(a.Channel), string(b.Channel)); c != 0 {
				return c
			}
			return a.At.Compare(b.At)
		})
	}
	return nil
}

// ---------------------------------------------------------------------------- tenant defaults

// TenantPreferences implements ports.OperatorStore. The table holds no recipient, so the realm and the
// tenant are its whole predicate.
func (o *Operator) TenantPreferences(ctx context.Context, realm domain.Realm, t domain.Tenant) ([]domain.TenantPreference, error) {
	rows, err := o.pool.Query(ctx, `
SELECT topic, channel, enabled, locked FROM notification_tenant_preferences
 WHERE realm = $1 AND tenant_kind = $2 AND tenant_id = $3
 ORDER BY topic COLLATE "C", channel COLLATE "C"`, string(realm), t.Kind, t.ID)
	if err != nil {
		return nil, fmt.Errorf("tenant preferences: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.TenantPreference, error) {
		p := domain.TenantPreference{Tenant: t}
		var topic, channel string
		err := row.Scan(&topic, &channel, &p.Enabled, &p.Locked)
		p.Topic, p.Channel = domain.Topic(topic), domain.ChannelKind(channel)
		return p, err
	})
	if err != nil {
		return nil, fmt.Errorf("tenant preferences: %w", err)
	}
	return out, nil
}
