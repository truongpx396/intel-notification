package httpapi_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/truongpx396/intel-notification/adapters/driving/httpapi"
	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/ports"
)

// readsFake is ports.OperatorReads: it records what it was asked and answers what a test put in it.
type readsFake struct {
	mu    sync.Mutex
	calls []call
	err   error

	dead     domain.DeadLetterPage
	counts   []domain.DeadLetterCount
	done     domain.DeliveryPage
	history  domain.RecipientHistory
	defaults []domain.TenantPreference
	listing  domain.CatalogListing

	deadFilter domain.DeadLetterFilter
	doneFilter domain.DeliveryFilter
	query      domain.HistoryQuery
	tenant     domain.Tenant
}

var _ ports.OperatorReads = (*readsFake)(nil)

func (f *readsFake) rec(method string, id domain.Identity) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call{Method: method, ID: id})
}

func (f *readsFake) Calls() []call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]call(nil), f.calls...)
}

func (f *readsFake) DeadLetters(_ context.Context, r domain.Realm, q domain.DeadLetterFilter) (domain.DeadLetterPage, error) {
	f.rec("DeadLetters", domain.Identity{Realm: r})
	f.deadFilter = q
	return f.dead, f.err
}

func (f *readsFake) DeadLetterCounts(_ context.Context, r domain.Realm, t domain.Tenant) ([]domain.DeadLetterCount, error) {
	f.rec("DeadLetterCounts", domain.Identity{Realm: r, Tenant: t})
	return f.counts, f.err
}

func (f *readsFake) Deliveries(_ context.Context, r domain.Realm, q domain.DeliveryFilter) (domain.DeliveryPage, error) {
	f.rec("Deliveries", domain.Identity{Realm: r})
	f.doneFilter = q
	return f.done, f.err
}

func (f *readsFake) RecipientHistory(_ context.Context, id domain.Identity, q domain.HistoryQuery) (domain.RecipientHistory, error) {
	f.rec("RecipientHistory", id)
	f.query = q
	return f.history, f.err
}

func (f *readsFake) TenantPreferences(_ context.Context, r domain.Realm, t domain.Tenant) ([]domain.TenantPreference, error) {
	f.rec("TenantPreferences", domain.Identity{Realm: r, Tenant: t})
	f.tenant = t
	return f.defaults, f.err
}

func (f *readsFake) Listing(_ context.Context, r domain.Realm) (domain.CatalogListing, error) {
	f.rec("Listing", domain.Identity{Realm: r})
	return f.listing, f.err
}

var (
	w1    = domain.Tenant{Kind: "workspace", ID: "w1"}
	u1    = domain.Recipient{Kind: "user", ID: "u1"}
	fixed = time.Date(2026, 9, 15, 12, 30, 0, 0, time.UTC)
)

// read asks a GET as the operator and returns the decoded body of a 200.
func (f *fixture) read(t *testing.T, path string) map[string]any {
	t.Helper()
	rec := f.do("GET", path, "operator-secret", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET %s = %d %s, want 200", path, rec.Code, rec.Body.String())
	}
	var got map[string]any
	decode(t, rec, &got)
	return got
}

func wantJSON(t *testing.T, got any, want string) {
	t.Helper()
	var w any
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, w) {
		b, _ := json.Marshal(got)
		t.Errorf("body\n %s\nwant\n %s", b, want)
	}
}

func TestTheDeadLetterListShowsWhatFailedAndHowManyOfEach(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.reads.dead = domain.DeadLetterPage{NextCursor: "next", Items: []domain.DeadLetter{
		{ID: "d1", Tenant: w1, Recipient: u1, Source: "outbox", Reason: "rejected", Channel: "email", Topic: "invite",
			Priority: "info", NotificationID: "n1", Attempts: 3, LastError: "550", CreatedAt: fixed, DeliverBefore: fixed.Add(time.Hour)},
		{ID: "d2", Source: "bus", Reason: "poison", Attempts: 10, LastError: "bad", CreatedAt: fixed, ReplayedAt: fixed},
	}}
	f.reads.counts = []domain.DeadLetterCount{{Reason: "rejected", Channel: "email", Count: 4}}

	got := f.read(t, "/admin/notifications/dead-letters")
	wantJSON(t, got, `{"items":[
		{"id":"d1","tenant":{"kind":"workspace","id":"w1"},"recipient":{"kind":"user","id":"u1"},"source":"outbox",
		 "reason":"rejected","channel":"email","topic":"invite","priority":"info","notification_id":"n1","attempts":3,
		 "last_error":"550","created_at":"2026-09-15T12:30:00Z","deliver_before":"2026-09-15T13:30:00Z","replayable":true},
		{"id":"d2","source":"bus","reason":"poison","attempts":10,"last_error":"bad","created_at":"2026-09-15T12:30:00Z",
		 "replayed_at":"2026-09-15T12:30:00Z","replayable":false}],
		"next_cursor":"next","counts":[{"reason":"rejected","channel":"email","count":4}]}`)
	if c := f.reads.Calls(); len(c) != 2 || c[0].ID.Realm != realm || c[1].ID.Realm != realm {
		t.Errorf("calls %+v, want the list and the counts, in the operator's realm", c)
	}
}

func TestTheDeadLetterListPassesItsFiltersAndCountsOnTheFirstPageOnly(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	got := f.read(t, "/admin/notifications/dead-letters?tenant_kind=workspace&tenant_id=w1&channel=email&reason=rejected&include_replayed=true&limit=10&cursor=abc")
	want := domain.DeadLetterFilter{Tenant: w1, Channel: "email", Reason: "rejected", IncludeReplayed: true, Limit: 10, Cursor: "abc"}
	if f.reads.deadFilter != want {
		t.Errorf("filter %+v, want %+v", f.reads.deadFilter, want)
	}
	if _, ok := got["counts"]; ok {
		t.Error("a later page counted again")
	}
	if c := f.reads.Calls(); len(c) != 1 {
		t.Errorf("calls %+v, want the list alone", c)
	}
	wantJSON(t, got, `{"items":[]}`)
}

func TestTheDeliveryHistoryPassesItsFiltersAndShowsEachRecord(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.reads.done = domain.DeliveryPage{Items: []domain.DeliveryRecord{{ID: "x1", NotificationID: "n1", Tenant: w1, Recipient: u1, Topic: "invite",
		Channel: "email", Outcome: domain.OutcomeDelivered, Attempts: 1, Deferrals: 2, ProviderMessageID: "m1", ProviderStatus: "bounced",
		QuietHoursOverride: true, CompletedAt: fixed}}}
	got := f.read(t, "/admin/notifications/deliveries?tenant_kind=workspace&tenant_id=w1&recipient_kind=user&recipient_id=u1&channel=email&outcome=delivered&since=2026-09-01T00:00:00Z&until=2026-10-01T00:00:00%2B07:00&limit=5&cursor=c")
	wantJSON(t, got, `{"items":[{"id":"x1","notification_id":"n1","tenant":{"kind":"workspace","id":"w1"},"recipient":{"kind":"user","id":"u1"},
		"topic":"invite","channel":"email","outcome":"delivered","attempts":1,"deferrals":2,"provider_message_id":"m1",
		"provider_status":"bounced","quiet_hours_override":true,"completed_at":"2026-09-15T12:30:00Z"}]}`)
	q := f.reads.doneFilter
	if q.Tenant != w1 || q.Recipient != u1 || q.Channel != "email" || q.Outcome != domain.OutcomeDelivered || q.Limit != 5 || q.Cursor != "c" ||
		!q.Since.Equal(time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)) || !q.Until.Equal(time.Date(2026, 9, 30, 17, 0, 0, 0, time.UTC)) {
		t.Errorf("filter %+v", q)
	}
}

func TestARecipientsHistoryIsAskedForOneRecipientAndShown(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.reads.history = domain.RecipientHistory{NextCursor: "more", Items: []domain.RecipientNotification{{
		ID: "n1", Topic: "invite", Priority: "critical", Title: "You are invited", IdemKey: "k1", InboxVisible: true,
		CreatedAt: fixed, VisibleFrom: fixed, ReadAt: fixed.Add(time.Minute),
		Deliveries: []domain.RecipientDelivery{{Channel: "email", State: "rejected", Attempts: 1, Detail: "550", At: fixed, DeadLetterID: "d1"},
			{Channel: "sms", State: "pending", At: fixed}},
	}, {ID: "n2", Topic: "invite", Priority: "info", CreatedAt: fixed, VisibleFrom: fixed, CanceledAt: fixed}}}
	got := f.read(t, "/admin/recipients/notifications?tenant_kind=workspace&tenant_id=w1&recipient_kind=user&recipient_id=u1&topic=invite&idem_key=k1&limit=3")
	wantJSON(t, got, `{"items":[
		{"id":"n1","topic":"invite","priority":"critical","title":"You are invited","idem_key":"k1","inbox_visible":true,
		 "created_at":"2026-09-15T12:30:00Z","visible_from":"2026-09-15T12:30:00Z","read_at":"2026-09-15T12:31:00Z",
		 "deliveries":[{"channel":"email","state":"rejected","attempts":1,"detail":"550","at":"2026-09-15T12:30:00Z","dead_letter_id":"d1"},
		               {"channel":"sms","state":"pending","attempts":0,"at":"2026-09-15T12:30:00Z"}]},
		{"id":"n2","topic":"invite","priority":"info","title":"","idem_key":"","inbox_visible":false,
		 "created_at":"2026-09-15T12:30:00Z","visible_from":"2026-09-15T12:30:00Z","canceled_at":"2026-09-15T12:30:00Z","deliveries":[]}],
		"next_cursor":"more"}`)
	if f.reads.query != (domain.HistoryQuery{Topic: "invite", IdemKey: "k1", Limit: 3}) {
		t.Errorf("query %+v", f.reads.query)
	}
	c := f.reads.Calls()
	if len(c) != 1 || c[0].ID != (domain.Identity{Realm: realm, Tenant: w1, Recipient: u1}) {
		t.Errorf("calls %+v, want the recipient named, in the operator's realm", c)
	}
}

// Without the whole recipient there is nobody to ask about: it is refused and never widened.
func TestAHistoryOfNoOneInParticularIsRefused(t *testing.T) {
	t.Parallel()
	for name, query := range map[string]string{
		"nothing":       "",
		"no recipient":  "?tenant_kind=workspace&tenant_id=w1",
		"no tenant":     "?recipient_kind=user&recipient_id=u1",
		"half a tenant": "?tenant_kind=workspace&recipient_kind=user&recipient_id=u1",
		"an empty id":   "?tenant_kind=workspace&tenant_id=w1&recipient_kind=user&recipient_id=",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			rec := f.do("GET", "/admin/recipients/notifications"+query, "operator-secret", "")
			if rec.Code != http.StatusUnprocessableEntity {
				t.Errorf("= %d %s, want 422", rec.Code, rec.Body.String())
			}
			if len(f.reads.Calls()) != 0 {
				t.Error("the engine was asked")
			}
		})
	}
}

func TestATenantsDefaultsAndTheCatalogAreShown(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.reads.defaults = []domain.TenantPreference{{Tenant: w1, Topic: "invite", Channel: "email", Locked: true}}
	wantJSON(t, f.read(t, "/admin/tenants/workspace/w1/preferences"),
		`{"preferences":[{"topic":"invite","channel":"email","enabled":false,"locked":true}]}`)
	if f.reads.tenant != w1 {
		t.Errorf("asked about %+v, want the tenant of the path", f.reads.tenant)
	}
	f.reads.listing = domain.CatalogListing{Channels: []domain.ChannelKind{"email", "in_app"}, Topics: []domain.TopicListing{
		{Topic: "invite", Def: domain.TopicDef{DefaultChannels: []domain.ChannelKind{"in_app"}, Fallback: []domain.ChannelKind{"email"}, DefaultPriority: "critical", Essential: true}},
		{Topic: "news", Def: domain.TopicDef{DefaultChannels: []domain.ChannelKind{"email"}, DefaultPriority: "info"}},
	}}
	wantJSON(t, f.read(t, "/admin/catalog"), `{"realm":"`+string(realm)+`","channels":["email","in_app"],"topics":[
		{"topic":"invite","default_channels":["in_app"],"fallback":["email"],"default_priority":"critical","essential":true},
		{"topic":"news","default_channels":["email"],"fallback":[],"default_priority":"info","essential":false}]}`)

	empty := newFixture(t)
	wantJSON(t, empty.read(t, "/admin/tenants/workspace/w1/preferences"), `{"preferences":[]}`)
	wantJSON(t, empty.read(t, "/admin/catalog"), `{"realm":"`+string(realm)+`","channels":[],"topics":[]}`)
}

// A misspelled filter ignored is a list that looks filtered and is not: "tenant=w1" would show every
// tenant's rows as that one's. And no request names a realm (NR-009).
func TestAParameterAReadDoesNotTakeIsRefused(t *testing.T) {
	t.Parallel()
	for name, path := range map[string]string{
		"a misspelled filter":   "/admin/notifications/dead-letters?tenant=w1",
		"a realm":               "/admin/notifications/dead-letters?realm=rival",
		"a realm on deliveries": "/admin/notifications/deliveries?realm=rival",
		"a realm on history":    "/admin/recipients/notifications?tenant_kind=workspace&tenant_id=w1&recipient_kind=user&recipient_id=u1&realm=rival",
		"a realm on defaults":   "/admin/tenants/workspace/w1/preferences?realm=rival",
		"a realm on catalog":    "/admin/catalog?realm=rival",
		"a filter given twice":  "/admin/notifications/deliveries?channel=email&channel=sms",
		"a limit not a number":  "/admin/notifications/deliveries?limit=many",
		"a time that is none":   "/admin/notifications/deliveries?since=yesterday",
		"a boolean that is not": "/admin/notifications/dead-letters?include_replayed=yes%20please",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			rec := f.do("GET", path, "operator-secret", "")
			if rec.Code != http.StatusBadRequest {
				t.Errorf("GET %s = %d %s, want 400", path, rec.Code, rec.Body.String())
			}
			if len(f.reads.Calls()) != 0 {
				t.Error("the engine was asked")
			}
		})
	}
}

func TestAReadTheEngineRefusesOrFailsIsAnsweredAsOtherRoutesAre(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		err   error
		code  int
		words string
	}{
		"a filter it refuses": {&domain.ValidationError{Problems: []domain.Problem{{Field: "Reason", Message: "no such reason"}}}, 422, "no such reason"},
		"a foreign cursor":    {domain.ErrInvalidCursor, 400, "cursor"},
		"a fault":             {errors.New("pq: relation dead_letters does not exist"), 500, "internal error"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			f.reads.err = tc.err
			rec := f.do("GET", "/admin/notifications/dead-letters", "operator-secret", "")
			if rec.Code != tc.code || !strings.Contains(rec.Body.String(), tc.words) || strings.Contains(rec.Body.String(), "relation") {
				t.Errorf("= %d %s, want %d with %q", rec.Code, rec.Body.String(), tc.code, tc.words)
			}
			if tc.code == 500 && len(f.reported()) == 0 {
				t.Error("the fault was not reported")
			}
		})
	}
}

// A route whose dependency is absent is not served (rest-api.md).
func TestWithoutItsReadsTheSurfaceServesNoneOfThem(t *testing.T) {
	t.Parallel()
	h, err := httpapi.New(httpapi.Deps{
		Inbox: &inboxFake{}, Admin: &adminFake{}, Notifier: newFixture(t).notifier,
		Identify: func(*http.Request) (domain.Identity, error) { return alice, nil },
		Operator: func(*http.Request) (domain.Realm, error) { return realm, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{h: h}
	for _, path := range []string{"/admin/notifications/dead-letters", "/admin/notifications/deliveries", "/admin/catalog",
		"/admin/recipients/notifications", "/admin/tenants/workspace/w1/preferences"} {
		// The tenant path is served for PUT whatever the reads are, so a GET of it is a 405 there.
		if rec := f.do("GET", path, "operator-secret", ""); rec.Code != http.StatusNotFound && rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("GET %s = %d, want it not served", path, rec.Code)
		}
	}
}
