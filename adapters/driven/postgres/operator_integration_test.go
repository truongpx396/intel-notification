//go:build integration

package postgres

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/truongpx396/intel-notification/domain"
)

// T044b. The operator's reads. The dead letters and the delivery history are worker-only tables with no
// row-level security, so the realm predicate of every statement is the only thing between one product's
// operator and another's users. A recipient's notifications are read under that recipient's scope.

func (e *env) operator() *Operator { return NewOperator(e.db.Owner, WithClock(e.clock)) }

// deadRow is a dead letter fixture, written as the superuser with the values a test will look for.
type deadRow struct {
	name            string
	who             domain.Identity
	channel, reason string
	at              time.Duration // after fixtureDay
	replayed        bool
}

// dead writes r and returns its id.
func (e *env) dead(r deadRow) string {
	e.t.Helper()
	var replayedAt *time.Time
	if r.replayed {
		t := fixtureDay.Add(r.at + time.Minute)
		replayedAt = &t
	}
	var id string
	err := e.db.Admin.QueryRow(e.t.Context(), `
INSERT INTO dead_letters (id, realm, tenant_kind, tenant_id, recipient_kind, recipient_id, source, outbox_id,
                          channel, reason, payload, attempts, last_error, replayed_at, created_at)
VALUES (gen_random_uuid(), $1, $2, $3, $4, $5, 'outbox', gen_random_uuid(), $6, $7,
        jsonb_build_object('topic', 'invite_received', 'priority', 'info', 'address', jsonb_build_object('value', 'secret@example.test')),
        3, $8, $9, $10)
RETURNING id::text`, append(identityArgs(r.who), r.channel, r.reason, "the provider said "+r.name, replayedAt, fixtureDay.Add(r.at))...).Scan(&id)
	if err != nil {
		e.t.Fatalf("fixture dead letter %s: %v", r.name, err)
	}
	return id
}

// poisoned writes a bus message nobody could be named for.
func (e *env) poisoned(realm domain.Realm, at time.Duration) string {
	e.t.Helper()
	var id string
	err := e.db.Admin.QueryRow(e.t.Context(), `
INSERT INTO dead_letters (id, realm, source, reason, payload, attempts, last_error, created_at)
VALUES (gen_random_uuid(), $1, 'bus', 'poison', '{"deliver_before":"not a time","topic":7}', 10, 'not a notification', $2)
RETURNING id::text`, string(realm), fixtureDay.Add(at)).Scan(&id)
	if err != nil {
		e.t.Fatalf("fixture poison: %v", err)
	}
	return id
}

func deadIDs(p domain.DeadLetterPage) []string {
	ids := []string{}
	for _, d := range p.Items {
		ids = append(ids, d.ID)
	}
	return ids
}

func (e *env) listDead(realm domain.Realm, f domain.DeadLetterFilter) domain.DeadLetterPage {
	e.t.Helper()
	if f.Limit == 0 {
		f.Limit = domain.DefaultOperatorPage
	}
	p, err := e.operator().DeadLetters(e.t.Context(), realm, f)
	if err != nil {
		e.t.Fatalf("DeadLetters(%+v): %v", f, err)
	}
	return p
}

func otherRealm(id domain.Identity) domain.Identity {
	id.Realm = "globex"
	return id
}

func TestDeadLettersAreTheRealmsNewestFirstAndFiltered(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	u1, u2, w2 := ident("w1", "u1"), ident("w1", "u2"), ident("w2", "u1")
	d1 := e.dead(deadRow{name: "d1", who: u1, channel: "email", reason: "max_attempts", at: time.Hour})
	d2 := e.dead(deadRow{name: "d2", who: u2, channel: "sms", reason: "rejected", at: 2 * time.Hour})
	d3 := e.dead(deadRow{name: "d3", who: w2, channel: "email", reason: "rejected", at: 3 * time.Hour})
	d4 := e.dead(deadRow{name: "d4", who: u1, channel: "email", reason: "rejected", at: 4 * time.Hour, replayed: true})
	d5 := e.dead(deadRow{name: "d5", who: otherRealm(u1), channel: "email", reason: "rejected", at: 5 * time.Hour})
	d6 := e.poisoned("aisat", 6*time.Hour)

	for _, tc := range []struct {
		name  string
		realm domain.Realm
		f     domain.DeadLetterFilter
		want  []string
	}{
		{"unfiltered: every one nobody replayed, of this realm only", "aisat", domain.DeadLetterFilter{}, []string{d6, d3, d2, d1}},
		{"with the replayed", "aisat", domain.DeadLetterFilter{IncludeReplayed: true}, []string{d6, d4, d3, d2, d1}},
		{"one tenant", "aisat", domain.DeadLetterFilter{Tenant: u1.Tenant}, []string{d2, d1}},
		{"one channel", "aisat", domain.DeadLetterFilter{Channel: "email"}, []string{d3, d1}},
		{"one reason", "aisat", domain.DeadLetterFilter{Reason: "rejected"}, []string{d3, d2}},
		{"all three", "aisat", domain.DeadLetterFilter{Tenant: u1.Tenant, Channel: "sms", Reason: "rejected"}, []string{d2}},
		{"the other realm sees its own", "globex", domain.DeadLetterFilter{}, []string{d5}},
		{"a realm with none", "initech", domain.DeadLetterFilter{}, []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := deadIDs(e.with(t).listDead(tc.realm, tc.f)); !slices.Equal(got, tc.want) {
				t.Errorf("listed %v, want %v", got, tc.want)
			}
		})
	}
}

func TestADeadLetterSaysWhatFailedAndCarriesNoAddress(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	who := ident("w1", "u1")
	id := e.dead(deadRow{name: "d1", who: who, channel: "email", reason: "rejected", at: time.Hour})
	bus := e.poisoned("aisat", 2*time.Hour)

	page := e.listDead("aisat", domain.DeadLetterFilter{})
	if !slices.Equal(deadIDs(page), []string{bus, id}) {
		t.Fatalf("listed %v, want the bus message and the delivery", deadIDs(page))
	}
	got := page.Items[1]
	want := domain.DeadLetter{ID: id, Tenant: who.Tenant, Recipient: who.Recipient, Source: "outbox", Reason: "rejected",
		Channel: "email", Topic: "invite_received", Priority: "info", Attempts: 3, LastError: "the provider said d1",
		CreatedAt: fixtureDay.Add(time.Hour)}
	if got != want {
		t.Errorf("the delivery reads\n %+v\nwant\n %+v", got, want)
	}
	// A bus message is arbitrary JSON: nothing in it is trusted to be a time or a topic.
	poison := page.Items[0]
	if poison.Source != "bus" || poison.Tenant != (domain.Tenant{}) || poison.Recipient != (domain.Recipient{}) ||
		!poison.DeliverBefore.IsZero() || poison.Replayable() {
		t.Errorf("the bus message reads %+v", poison)
	}
}

// One the engine parked: the topic, the priority and the deadline are read from the queue row it kept.
func TestAParkedDeliveryIsListedUntilItIsReplayed(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	who := ident("w1", "u1")
	p := e.park(who, "k1", row{shard: 1, channel: "email", priority: domain.PriorityCritical}, domain.OutcomeRejected, "550 no such user")
	deadline := fixtureDay.Add(48 * time.Hour)
	if _, err := e.db.Admin.Exec(t.Context(), `UPDATE dead_letters SET payload = jsonb_set(payload, '{deliver_before}', to_jsonb($2::timestamptz)) WHERE id = $1::uuid`,
		p.deadLetter, deadline); err != nil {
		t.Fatal(err)
	}

	page := e.listDead("aisat", domain.DeadLetterFilter{})
	if len(page.Items) != 1 {
		t.Fatalf("listed %d, want the parked delivery", len(page.Items))
	}
	got := page.Items[0]
	if got.ID != p.deadLetter || got.Topic != "ingestion_complete" || got.Priority != domain.PriorityCritical ||
		got.NotificationID != p.nid || got.LastError != "550 no such user" || !got.DeliverBefore.Equal(deadline) || !got.Replayable() {
		t.Errorf("listed %+v", got)
	}

	if _, err := e.s.ReplayDeadLetter(t.Context(), "aisat", p.deadLetter); err != nil {
		t.Fatal(err)
	}
	if got := deadIDs(e.listDead("aisat", domain.DeadLetterFilter{})); len(got) != 0 {
		t.Errorf("still listed after its replay: %v", got)
	}
	all := e.listDead("aisat", domain.DeadLetterFilter{IncludeReplayed: true}).Items
	if len(all) != 1 || all[0].ReplayedAt.IsZero() || all[0].Replayable() {
		t.Errorf("with the replayed: %+v, want it, marked and not replayable", all)
	}
}

func TestDeadLettersArePagedWithoutLossWhenNewOnesArrive(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	who := ident("w1", "u1")
	var want []string
	for i, at := range []time.Duration{5 * time.Hour, 4 * time.Hour, 3 * time.Hour, 3 * time.Hour, time.Hour} {
		want = append(want, e.dead(deadRow{name: string(rune('a' + i)), who: who, channel: "email", reason: "rejected", at: at}))
	}
	// The two of one instant are told apart by their ids, the larger first.
	if want[2] < want[3] {
		want[2], want[3] = want[3], want[2]
	}

	// Pages of three, so the two of one instant fall on either side of a page's end.
	var got []string
	cursor := ""
	for range 10 {
		page := e.listDead("aisat", domain.DeadLetterFilter{Limit: 3, Cursor: cursor})
		if len(page.Items) > 3 {
			t.Fatalf("a page of %d, want at most 3", len(page.Items))
		}
		got = append(got, deadIDs(page)...)
		if cursor = page.NextCursor; cursor == "" {
			break
		}
		// Newer than every row already read: it shifts nothing.
		e.dead(deadRow{name: "late", who: who, channel: "email", reason: "rejected", at: 24 * time.Hour})
	}
	if !slices.Equal(got, want) {
		t.Errorf("paged %v, want %v", got, want)
	}
	_, err := e.operator().DeadLetters(t.Context(), "aisat", domain.DeadLetterFilter{Limit: 2, Cursor: "bm90IG91cnM"})
	if !errors.Is(err, domain.ErrInvalidCursor) {
		t.Errorf("a cursor this list did not issue: %v, want ErrInvalidCursor", err)
	}
}

func TestDeadLetterCountsAreOfWhatNobodyReplayed(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	u1, w2 := ident("w1", "u1"), ident("w2", "u1")
	for _, r := range []deadRow{
		{name: "a", who: u1, channel: "email", reason: "rejected"},
		{name: "b", who: u1, channel: "email", reason: "rejected"},
		{name: "c", who: u1, channel: "email", reason: "rejected", replayed: true},
		{name: "d", who: w2, channel: "sms", reason: "max_attempts"},
		{name: "e", who: otherRealm(u1), channel: "email", reason: "rejected"},
	} {
		e.dead(r)
	}
	e.poisoned("aisat", time.Hour)
	for _, tc := range []struct {
		name   string
		tenant domain.Tenant
		want   []domain.DeadLetterCount
	}{
		{"every tenant", domain.Tenant{}, []domain.DeadLetterCount{
			{Reason: "max_attempts", Channel: "sms", Count: 1},
			{Reason: "poison", Count: 1},
			{Reason: "rejected", Channel: "email", Count: 2},
		}},
		{"one tenant", u1.Tenant, []domain.DeadLetterCount{{Reason: "rejected", Channel: "email", Count: 2}}},
	} {
		got, err := e.operator().DeadLetterCounts(t.Context(), "aisat", tc.tenant)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: %+v, want %+v", tc.name, got, tc.want)
		}
	}
}

// done writes one finished delivery, and returns its id.
func (e *env) done(who domain.Identity, nid, channel string, outcome domain.TerminalOutcome, at time.Duration) string {
	e.t.Helper()
	var id string
	err := e.db.Admin.QueryRow(e.t.Context(), `
INSERT INTO notification_deliveries (id, notification_id, notification_created_at, realm, tenant_kind, tenant_id,
                                     recipient_kind, recipient_id, topic, channel, address_key, outcome, attempts, detail, completed_at)
VALUES (gen_random_uuid(), nullif($6, '')::uuid, $7, $1, $2, $3, $4, $5, 'ingestion_complete', $8, '', $9, 2, $10, $11)
RETURNING id::text`, append(identityArgs(who), nid, fixtureDay, channel, string(outcome), "detail of "+string(outcome), fixtureDay.Add(at))...).Scan(&id)
	if err != nil {
		e.t.Fatalf("fixture delivery: %v", err)
	}
	return id
}

func deliveryIDs(p domain.DeliveryPage) []string {
	ids := []string{}
	for _, d := range p.Items {
		ids = append(ids, d.ID)
	}
	return ids
}

func TestDeliveriesAreTheRealmsLatestFirstAndFiltered(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	u1, u2, w2 := ident("w1", "u1"), ident("w1", "u2"), ident("w2", "u1")
	d1 := e.done(u1, "", "email", domain.OutcomeDelivered, time.Hour)
	d2 := e.done(u1, "", "sms", domain.OutcomeSuppressed, 2*time.Hour)
	d3 := e.done(u2, "", "email", domain.OutcomeRejected, 3*time.Hour)
	d4 := e.done(w2, "", "email", domain.OutcomeDelivered, 4*time.Hour)
	d5 := e.done(otherRealm(u1), "", "email", domain.OutcomeDelivered, 5*time.Hour)

	list := func(t *testing.T, realm domain.Realm, f domain.DeliveryFilter) domain.DeliveryPage {
		t.Helper()
		if f.Limit == 0 {
			f.Limit = domain.DefaultOperatorPage
		}
		p, err := e.operator().Deliveries(t.Context(), realm, f)
		if err != nil {
			t.Fatalf("Deliveries(%+v): %v", f, err)
		}
		return p
	}
	for _, tc := range []struct {
		name  string
		realm domain.Realm
		f     domain.DeliveryFilter
		want  []string
	}{
		{"unfiltered: this realm only", "aisat", domain.DeliveryFilter{}, []string{d4, d3, d2, d1}},
		{"one tenant", "aisat", domain.DeliveryFilter{Tenant: u1.Tenant}, []string{d3, d2, d1}},
		{"one recipient", "aisat", domain.DeliveryFilter{Tenant: u1.Tenant, Recipient: u1.Recipient}, []string{d2, d1}},
		{"one channel", "aisat", domain.DeliveryFilter{Channel: "email"}, []string{d4, d3, d1}},
		{"one outcome", "aisat", domain.DeliveryFilter{Outcome: domain.OutcomeDelivered}, []string{d4, d1}},
		{"a period, its start in and its end out", "aisat",
			domain.DeliveryFilter{Since: fixtureDay.Add(2 * time.Hour), Until: fixtureDay.Add(4 * time.Hour)}, []string{d3, d2}},
		{"the other realm sees its own", "globex", domain.DeliveryFilter{}, []string{d5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := deliveryIDs(list(t, tc.realm, tc.f)); !slices.Equal(got, tc.want) {
				t.Errorf("listed %v, want %v", got, tc.want)
			}
		})
	}
	t.Run("a record says what happened", func(t *testing.T) {
		t.Parallel()
		page := list(t, "aisat", domain.DeliveryFilter{Outcome: domain.OutcomeRejected})
		if len(page.Items) != 1 {
			t.Fatalf("listed %d, want the rejected one", len(page.Items))
		}
		got := page.Items[0]
		want := domain.DeliveryRecord{ID: d3, Tenant: u2.Tenant, Recipient: u2.Recipient, Topic: "ingestion_complete",
			Channel: "email", Outcome: domain.OutcomeRejected, Attempts: 2, Detail: "detail of rejected",
			CompletedAt: fixtureDay.Add(3 * time.Hour)}
		if got != want {
			t.Errorf("record\n %+v\nwant\n %+v", got, want)
		}
	})
	t.Run("paged", func(t *testing.T) {
		t.Parallel()
		first := list(t, "aisat", domain.DeliveryFilter{Limit: 3})
		rest := list(t, "aisat", domain.DeliveryFilter{Limit: 3, Cursor: first.NextCursor})
		if got := append(deliveryIDs(first), deliveryIDs(rest)...); !slices.Equal(got, []string{d4, d3, d2, d1}) || rest.NextCursor != "" {
			t.Errorf("paged %v then %q, want all four and no further page", got, rest.NextCursor)
		}
	})
}

// sentAt persists an inbox row accepted at at, as the superuser.
func (e *env) sentAt(who domain.Identity, idemKey, title string, at time.Duration) string {
	e.t.Helper()
	var nid string
	err := e.db.Admin.QueryRow(e.t.Context(), `
INSERT INTO notifications (id, realm, tenant_kind, tenant_id, recipient_kind, recipient_id, topic, title, body,
                           idem_key, created_at, visible_from)
VALUES (gen_random_uuid(), $1, $2, $3, $4, $5, 'ingestion_complete', $6, 'a private body', $7, $8, $8)
RETURNING id::text`, append(identityArgs(who), title, idemKey, fixtureDay.Add(at))...).Scan(&nid)
	if err != nil {
		e.t.Fatalf("fixture notification: %v", err)
	}
	return nid
}

func (e *env) history(who domain.Identity, q domain.HistoryQuery) domain.RecipientHistory {
	e.t.Helper()
	if q.Limit == 0 {
		q.Limit = domain.DefaultOperatorPage
	}
	h, err := e.operator().RecipientHistory(e.t.Context(), who, q)
	if err != nil {
		e.t.Fatalf("RecipientHistory(%+v): %v", q, err)
	}
	return h
}

func historyIDs(h domain.RecipientHistory) []string {
	ids := []string{}
	for _, n := range h.Items {
		ids = append(ids, n.ID)
	}
	return ids
}

// "Did they get it?": every notification the recipient was sent, with where each delivery stands, whether
// it finished, is still queued, is waiting in a digest window or failed and can be replayed.
func TestARecipientsHistorySaysWhatBecameOfEachNotification(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	who, neighbour := ident("w1", "u1"), ident("w1", "u2")

	got := e.sentAt(who, "k-got", "Delivered one", time.Hour)
	e.done(who, got, "in_app", domain.OutcomeDelivered, time.Hour+time.Minute)
	e.done(who, got, "email", domain.OutcomeFannedOut, time.Hour+time.Minute) // the split, whose children say how it went
	e.done(who, got, "email", domain.OutcomeDelivered, time.Hour+2*time.Minute)

	queued := e.sentAt(who, "k-queued", "Queued one", 2*time.Hour)
	outbox := e.enqueue(row{id: who, notification: queued, shard: 1, channel: "sms", dueIn: time.Hour})
	if _, err := e.db.Admin.Exec(t.Context(), `UPDATE notification_outbox SET attempts = 2, last_error = 'timeout' WHERE id = $1::uuid`, outbox); err != nil {
		t.Fatal(err)
	}

	digested := e.sentAt(who, "k-digest", "Digested one", 3*time.Hour)
	flushAt := fixtureDay.Add(4 * time.Hour)
	if _, err := e.db.Admin.Exec(t.Context(), `
INSERT INTO digest_buffer (realm, tenant_kind, tenant_id, recipient_kind, recipient_id, topic, channel, shard,
                           member_ids, member_created_at, member_count, flush_at)
VALUES ($1, $2, $3, $4, $5, 'ingestion_complete', 'email', 1, ARRAY[$6::uuid], ARRAY[$7::timestamptz], 1, $8)`,
		append(identityArgs(who), digested, fixtureDay.Add(3*time.Hour), flushAt)...); err != nil {
		t.Fatal(err)
	}

	failed := e.park(who, "k-failed", row{shard: 2, channel: "email"}, domain.OutcomeRejected, "550 no such user")
	if _, err := e.db.Admin.Exec(t.Context(), `UPDATE notifications SET created_at = $2, read_at = $3 WHERE id = $1::uuid`,
		failed.nid, fixtureDay.Add(4*time.Hour), fixtureDay.Add(5*time.Hour)); err != nil {
		t.Fatal(err)
	}

	quiet := e.sentAt(who, "k-quiet", "Nothing to send", 30*time.Minute) // every channel off: the inbox row alone
	e.sentAt(neighbour, "k-got", "A neighbour's", 6*time.Hour)
	e.sentAt(otherRealm(who), "k-got", "Another product's", 6*time.Hour)

	h := e.history(who, domain.HistoryQuery{})
	if !slices.Equal(historyIDs(h), []string{failed.nid, digested, queued, got, quiet}) {
		t.Fatalf("history %v, want this recipient's five, newest first", historyIDs(h))
	}

	states := func(n domain.RecipientNotification) []string {
		var s []string
		for _, d := range n.Deliveries {
			s = append(s, string(d.Channel)+" "+d.State)
		}
		return s
	}
	for i, want := range [][]string{
		{"email rejected"}, {"email waiting_digest"}, {"sms pending"}, {"email delivered", "in_app delivered"}, nil,
	} {
		if got := states(h.Items[i]); !slices.Equal(got, want) {
			t.Errorf("%s: deliveries %v, want %v", h.Items[i].Title, got, want)
		}
	}
	if t.Failed() {
		return
	}
	if d := h.Items[0].Deliveries[0]; d.DeadLetterID != failed.deadLetter || d.Detail != "550 no such user" {
		t.Errorf("the failure reads %+v, want its error and the dead letter to replay", d)
	}
	if d := h.Items[1].Deliveries[0]; !d.At.Equal(flushAt) || d.DeadLetterID != "" {
		t.Errorf("the digest reads %+v, want when its window is flushed", d)
	}
	if d := h.Items[2].Deliveries[0]; d.Attempts != 2 || d.Detail != "timeout" || d.At.IsZero() {
		t.Errorf("the queued one reads %+v, want its attempts, last error and next attempt", d)
	}
	n := h.Items[0]
	if n.Topic != "ingestion_complete" || n.IdemKey != "k-failed" || n.Title != "fixture" || !n.InboxVisible || n.Priority != "info" ||
		!n.ReadAt.Equal(fixtureDay.Add(5*time.Hour)) || !n.CreatedAt.Equal(fixtureDay.Add(4*time.Hour)) {
		t.Errorf("the notification reads %+v", n)
	}

	// Then it is replayed: a step of this sequence, and nothing is left to replay.
	if _, err := e.s.ReplayDeadLetter(t.Context(), "aisat", failed.deadLetter); err != nil {
		t.Fatal(err)
	}
	again := e.history(who, domain.HistoryQuery{IdemKey: "k-failed"})
	if len(again.Items) != 1 {
		t.Fatalf("by key: %v", historyIDs(again))
	}
	var pending, replayable int
	for _, d := range again.Items[0].Deliveries {
		if d.State == domain.StatePending {
			pending++
		}
		if d.DeadLetterID != "" {
			replayable++
		}
	}
	if pending != 1 || replayable != 0 {
		t.Errorf("after its replay: %+v, want it pending again and nothing to replay", again.Items[0].Deliveries)
	}
}

func TestARecipientsHistoryIsTheirsAloneAndPaged(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	who, neighbour := ident("w1", "u1"), ident("w1", "u2")
	n1 := e.sentAt(who, "k1", "one", time.Hour)
	n2 := e.sentAt(who, "k2", "two", 2*time.Hour)
	n3 := e.sentAt(who, "k3", "three", 3*time.Hour)
	theirs := e.sentAt(neighbour, "k1", "theirs", 4*time.Hour)

	first := e.history(who, domain.HistoryQuery{Limit: 2})
	rest := e.history(who, domain.HistoryQuery{Limit: 2, Cursor: first.NextCursor})
	if got := append(historyIDs(first), historyIDs(rest)...); !slices.Equal(got, []string{n3, n2, n1}) || rest.NextCursor != "" {
		t.Errorf("paged %v then %q", got, rest.NextCursor)
	}
	if got := historyIDs(e.history(neighbour, domain.HistoryQuery{})); !slices.Equal(got, []string{theirs}) {
		t.Errorf("the neighbour's history %v, want only theirs", got)
	}
	if got := historyIDs(e.history(who, domain.HistoryQuery{IdemKey: "k1"})); !slices.Equal(got, []string{n1}) {
		t.Errorf("by key %v, want the one accepted under it", got)
	}
	if got := historyIDs(e.history(who, domain.HistoryQuery{Topic: "no_such_topic"})); len(got) != 0 {
		t.Errorf("by another topic %v, want none", got)
	}
	_, err := e.operator().RecipientHistory(t.Context(), who, domain.HistoryQuery{Limit: 2, Cursor: "bm90IG91cnM"})
	if !errors.Is(err, domain.ErrInvalidCursor) {
		t.Errorf("a cursor this list did not issue: %v", err)
	}
}

func TestATenantsDefaultsAreItsOwnAndSorted(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	prefs := NewPreferences(e.db.Owner)
	w1, w2 := domain.Tenant{Kind: "workspace", ID: "w1"}, domain.Tenant{Kind: "workspace", ID: "w2"}
	set := func(ctx context.Context, realm domain.Realm, p ...domain.TenantPreference) {
		t.Helper()
		if err := prefs.SetTenants(ctx, realm, p); err != nil {
			t.Fatal(err)
		}
	}
	set(t.Context(), "aisat",
		domain.TenantPreference{Tenant: w1, Topic: "b", Channel: "sms", Enabled: true},
		domain.TenantPreference{Tenant: w1, Topic: "a", Channel: "sms", Locked: true},
		domain.TenantPreference{Tenant: w1, Topic: "a", Channel: "email", Enabled: true},
		domain.TenantPreference{Tenant: w2, Topic: "a", Channel: "email"},
	)
	set(t.Context(), "globex", domain.TenantPreference{Tenant: w1, Topic: "z", Channel: "email"})

	got, err := e.operator().TenantPreferences(t.Context(), "aisat", w1)
	if err != nil {
		t.Fatal(err)
	}
	want := []domain.TenantPreference{
		{Tenant: w1, Topic: "a", Channel: "email", Enabled: true},
		{Tenant: w1, Topic: "a", Channel: "sms", Locked: true},
		{Tenant: w1, Topic: "b", Channel: "sms", Enabled: true},
	}
	if !slices.Equal(got, want) {
		t.Errorf("defaults %+v, want %+v", got, want)
	}
}
