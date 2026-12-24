package app_test

import (
	"context"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/truongpx396/intel-notification/app"
	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/internal/notifytest"
	"github.com/truongpx396/intel-notification/ports"
)

// R-15: a page of a broadcast is planned as one thing. Its recipients share a realm, a tenant and a
// topic, so the topic is looked up once, the preferences and schedules are read together and each
// channel's budget is asked about once, and every recipient is planned exactly as their own Notify
// would have planned them.

type pageReads struct{ lookups, resolves, schedules, resolveManys, scheduleManys, peeks, policies atomic.Int64 }

type countedTopics struct {
	ports.TopicRegistry
	n *pageReads
}

func (c countedTopics) Lookup(ctx context.Context, r domain.Realm, t domain.Topic) (domain.TopicDef, bool, error) {
	c.n.lookups.Add(1)
	return c.TopicRegistry.Lookup(ctx, r, t)
}

type countedPrefs struct {
	ports.PreferenceStore
	n *pageReads
}

func (c countedPrefs) Resolve(ctx context.Context, id domain.Identity, t domain.Topic, d domain.TopicDef) ([]domain.ResolvedPreference, error) {
	c.n.resolves.Add(1)
	return c.PreferenceStore.Resolve(ctx, id, t, d)
}

func (c countedPrefs) Schedule(ctx context.Context, id domain.Identity) (domain.DeliverySchedule, error) {
	c.n.schedules.Add(1)
	return c.PreferenceStore.Schedule(ctx, id)
}

func (c countedPrefs) ResolveMany(ctx context.Context, ids []domain.Identity, t domain.Topic, d domain.TopicDef) ([][]domain.ResolvedPreference, error) {
	c.n.resolveManys.Add(1)
	return c.PreferenceStore.ResolveMany(ctx, ids, t, d)
}

func (c countedPrefs) ScheduleMany(ctx context.Context, ids []domain.Identity) ([]domain.DeliverySchedule, error) {
	c.n.scheduleManys.Add(1)
	return c.PreferenceStore.ScheduleMany(ctx, ids)
}

type countedQuota struct {
	*notifytest.QuotaCounter
	n *pageReads
}

func (c countedQuota) Peek(ctx context.Context, k domain.QuotaKey) (bool, time.Time, error) {
	c.n.peeks.Add(1)
	return c.QuotaCounter.Peek(ctx, k)
}

func (c countedQuota) Policy(ctx context.Context, k domain.QuotaKey) (domain.QuotaPolicy, error) {
	c.n.policies.Add(1)
	return c.QuotaCounter.Policy(ctx, k)
}

func TestAPageReadsEachPortOnceAndNotOncePerRecipient(t *testing.T) {
	t.Parallel()
	f := newBcastFx(t)
	reads := &pageReads{}
	d := f.deps()
	quota := notifytest.NewQuotaCounter()
	spent := domain.QuotaKey{Realm: planRealm, Tenant: planTenant, Channel: "email"}
	quota.SetBudget(spent, 0, noon.Add(time.Hour))
	quota.SetPolicy(spent, domain.QuotaDropNonEssential)
	d.Topics = countedTopics{d.Topics, reads}
	d.Prefs = countedPrefs{d.Prefs, reads}
	d.Quotas = countedQuota{quota, reads}
	d.QuotaPolicies = countedQuota{quota, reads}
	f.pend("b-1", request(users(40)...), "")
	e, err := app.NewBroadcastExpander(f.cfg, d, app.WithBroadcastPage(40))
	if err != nil {
		t.Fatal(err)
	}

	if pages, err := e.Expand(t.Context()); err != nil || pages != 1 {
		t.Fatalf("Expand = %d, %v, want 1 page", pages, err)
	}
	for name, got := range map[string][2]int64{
		"topic lookups":  {reads.lookups.Load(), 1},
		"ResolveMany":    {reads.resolveManys.Load(), 1},
		"ScheduleMany":   {reads.scheduleManys.Load(), 1},
		"Resolve":        {reads.resolves.Load(), 0},
		"Schedule":       {reads.schedules.Load(), 0},
		"quota peeks":    {reads.peeks.Load(), 2}, // one a channel
		"quota policies": {reads.policies.Load(), 1},
	} {
		if got[0] != got[1] {
			t.Errorf("%s = %d for a page of 40, want %d", name, got[0], got[1])
		}
	}
}

func TestAPagePlansEachRecipientAsTheirOwnNotifyWould(t *testing.T) {
	t.Parallel()
	f := newBcastFx(t)
	prefs := notifytest.NewPreferences()
	d := f.deps()
	d.Prefs = prefs
	id := func(who string) domain.Identity {
		return domain.Identity{Realm: planRealm, Tenant: planTenant, Recipient: domain.Recipient{Kind: "user", ID: who}}
	}
	if err := prefs.Set(t.Context(), id("u2"), []domain.Preference{{Topic: bcastTopic, Channel: "email", Enabled: false}}); err != nil {
		t.Fatal(err)
	}
	for who, s := range map[string]domain.DeliverySchedule{
		"u3": {QuietStart: "11:00", QuietEnd: "13:00", Timezone: "UTC"},
		"u4": {Digest: time.Hour},
		"u5": {QuietStart: "nonsense", QuietEnd: "13:00", Timezone: "UTC"},
	} {
		if err := prefs.SetSchedule(t.Context(), id(who), s); err != nil {
			t.Fatal(err)
		}
	}
	f.pend("b-1", request(users(6)...), "")
	e, err := app.NewBroadcastExpander(f.cfg, d)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Expand(t.Context()); err != nil {
		t.Fatal(err)
	}
	planner, err := app.NewPlanner(f.cfg, d)
	if err != nil {
		t.Fatal(err)
	}

	if len(f.store.commits) != 1 || len(f.store.commits[0].page) != 6 {
		t.Fatalf("committed %+v, want one page of six", f.store.commits)
	}
	for _, item := range f.store.commits[0].page {
		n := item.Notification
		want, err := planner.Plan(t.Context(), id(n.Recipient.ID), n)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(item.Plan, want.Plan) {
			t.Errorf("%s: planned %+v in the page, %+v on their own", n.Recipient.ID, item.Plan, want.Plan)
		}
	}
}

// shortAnswers answers for fewer recipients than it was asked about.
type shortAnswers struct{ ports.PreferenceStore }

func (s shortAnswers) ResolveMany(ctx context.Context, ids []domain.Identity, t domain.Topic, d domain.TopicDef) ([][]domain.ResolvedPreference, error) {
	got, err := s.PreferenceStore.ResolveMany(ctx, ids, t, d)
	return got[:len(got)-1], err
}

// A read that fails, or answers for fewer recipients than asked, ends the page with nothing written:
// a page planned from half its answers would plan some recipients from another's.
func TestAPageThatCannotReadItsPreferencesCommitsNothing(t *testing.T) {
	t.Parallel()
	for name, wrap := range map[string]func(ports.PreferenceStore) ports.PreferenceStore{
		"the preferences fail": func(p ports.PreferenceStore) ports.PreferenceStore {
			return failingPrefs{PreferenceStore: p, resolve: true}
		},
		"the schedules fail": func(p ports.PreferenceStore) ports.PreferenceStore {
			return failingPrefs{PreferenceStore: p, schedule: true}
		},
		"too few answers": func(p ports.PreferenceStore) ports.PreferenceStore { return shortAnswers{p} },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newBcastFx(t)
			d := f.deps()
			d.Prefs = wrap(d.Prefs)
			f.pend("b-1", request(users(3)...), "")
			e, err := app.NewBroadcastExpander(f.cfg, d)
			if err != nil {
				t.Fatal(err)
			}
			if pages, err := e.Expand(t.Context()); err == nil || pages != 0 || len(f.store.commits) != 0 {
				t.Fatalf("Expand = %d, %v with %d commits, want a fault and nothing committed", pages, err, len(f.store.commits))
			}
		})
	}
}
