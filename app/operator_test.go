package app_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	notify "github.com/truongpx396/intel-notification"
	"github.com/truongpx396/intel-notification/app"
	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/internal/notifytest"
)

// operatorStore records what it was asked, and answers with nothing.
type operatorStore struct {
	mu    sync.Mutex
	asked []string
	dead  domain.DeadLetterFilter
	done  domain.DeliveryFilter
	hist  domain.HistoryQuery
}

func (s *operatorStore) note(call string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.asked = append(s.asked, call)
}

func (s *operatorStore) calls() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.asked)
}

func (s *operatorStore) DeadLetters(_ context.Context, r domain.Realm, f domain.DeadLetterFilter) (domain.DeadLetterPage, error) {
	s.note("DeadLetters " + string(r))
	s.dead = f
	return domain.DeadLetterPage{}, nil
}

func (s *operatorStore) DeadLetterCounts(_ context.Context, r domain.Realm, _ domain.Tenant) ([]domain.DeadLetterCount, error) {
	s.note("DeadLetterCounts " + string(r))
	return nil, nil
}

func (s *operatorStore) Deliveries(_ context.Context, r domain.Realm, f domain.DeliveryFilter) (domain.DeliveryPage, error) {
	s.note("Deliveries " + string(r))
	s.done = f
	return domain.DeliveryPage{}, nil
}

func (s *operatorStore) RecipientHistory(_ context.Context, id domain.Identity, q domain.HistoryQuery) (domain.RecipientHistory, error) {
	s.note("RecipientHistory " + id.Recipient.ID)
	s.hist = q
	return domain.RecipientHistory{}, nil
}

func (s *operatorStore) TenantPreferences(_ context.Context, r domain.Realm, t domain.Tenant) ([]domain.TenantPreference, error) {
	s.note("TenantPreferences " + string(r) + " " + t.ID)
	return nil, nil
}

func newOperator(t *testing.T) (*app.Operator, *operatorStore, *notifytest.Topics) {
	t.Helper()
	store := &operatorStore{}
	topics := notifytest.NewTopics()
	probe := notifytest.NewProbe()
	channels := notifytest.NewRegistry(
		notifytest.NewChannel("sms", domain.ChannelCapabilities{}, probe),
		notifytest.NewChannel("email", domain.ChannelCapabilities{}, probe),
	)
	op, err := app.NewOperator(notify.Config{Realm: "acme", StoreDSN: "x", RedisURL: "x"},
		app.Deps{OperatorStore: store, Topics: topics, Channels: channels})
	if err != nil {
		t.Fatalf("NewOperator: %v", err)
	}
	return op, store, topics
}

// T044b. A question that cannot mean what it says never reaches the store, which would answer a wider one.
func TestTheOperatorRefusesAQuestionBeforeTheStoreIsAsked(t *testing.T) {
	t.Parallel()
	half := domain.Tenant{Kind: "workspace"}
	who := domain.Identity{Realm: "acme", Tenant: domain.Tenant{Kind: "workspace", ID: "w1"}, Recipient: domain.Recipient{Kind: "user", ID: "u1"}}
	nobody := who
	nobody.Recipient.ID = ""
	for _, tc := range []struct {
		name string
		ask  func(context.Context, *app.Operator) error
	}{
		{"dead letters of half a tenant", func(ctx context.Context, o *app.Operator) error {
			_, err := o.DeadLetters(ctx, "acme", domain.DeadLetterFilter{Tenant: half})
			return err
		}},
		{"dead letters of no realm", func(ctx context.Context, o *app.Operator) error {
			_, err := o.DeadLetters(ctx, "", domain.DeadLetterFilter{})
			return err
		}},
		{"counts of half a tenant", func(ctx context.Context, o *app.Operator) error {
			_, err := o.DeadLetterCounts(ctx, "acme", half)
			return err
		}},
		{"counts of no realm", func(ctx context.Context, o *app.Operator) error {
			_, err := o.DeadLetterCounts(ctx, "", domain.Tenant{})
			return err
		}},
		{"deliveries with an unknown outcome", func(ctx context.Context, o *app.Operator) error {
			_, err := o.Deliveries(ctx, "acme", domain.DeliveryFilter{Outcome: "lost"})
			return err
		}},
		{"deliveries of no realm", func(ctx context.Context, o *app.Operator) error {
			_, err := o.Deliveries(ctx, "", domain.DeliveryFilter{})
			return err
		}},
		{"the history of nobody", func(ctx context.Context, o *app.Operator) error {
			_, err := o.RecipientHistory(ctx, nobody, domain.HistoryQuery{})
			return err
		}},
		{"history with a negative limit", func(ctx context.Context, o *app.Operator) error {
			_, err := o.RecipientHistory(ctx, who, domain.HistoryQuery{Limit: -1})
			return err
		}},
		{"the defaults of half a tenant", func(ctx context.Context, o *app.Operator) error {
			_, err := o.TenantPreferences(ctx, "acme", half)
			return err
		}},
		{"the defaults of no tenant", func(ctx context.Context, o *app.Operator) error {
			_, err := o.TenantPreferences(ctx, "acme", domain.Tenant{})
			return err
		}},
		{"the listing of no realm", func(ctx context.Context, o *app.Operator) error {
			_, err := o.Listing(ctx, "")
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			op, store, _ := newOperator(t)
			err := tc.ask(t.Context(), op)
			var invalid *domain.ValidationError
			if !errors.As(err, &invalid) {
				t.Errorf("err = %v, want a *ValidationError", err)
			}
			if calls := store.calls(); len(calls) != 0 {
				t.Errorf("the store was asked %v", calls)
			}
		})
	}
}

func TestTheOperatorAsksTheStoreInTheCredentialsRealmAPageAtATime(t *testing.T) {
	t.Parallel()
	op, store, _ := newOperator(t)
	ctx := t.Context()
	who := domain.Identity{Realm: "acme", Tenant: domain.Tenant{Kind: "workspace", ID: "w1"}, Recipient: domain.Recipient{Kind: "user", ID: "u1"}}
	for _, ask := range []func() error{
		func() error {
			_, err := op.DeadLetters(ctx, "acme", domain.DeadLetterFilter{Reason: domain.ReasonRejected})
			return err
		},
		func() error { _, err := op.DeadLetterCounts(ctx, "acme", domain.Tenant{}); return err },
		func() error { _, err := op.Deliveries(ctx, "acme", domain.DeliveryFilter{Limit: 10_000}); return err },
		func() error { _, err := op.RecipientHistory(ctx, who, domain.HistoryQuery{Limit: 7}); return err },
		func() error { _, err := op.TenantPreferences(ctx, "acme", who.Tenant); return err },
	} {
		if err := ask(); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"DeadLetters acme", "DeadLetterCounts acme", "Deliveries acme", "RecipientHistory u1", "TenantPreferences acme w1"}
	if calls := store.calls(); !slices.Equal(calls, want) {
		t.Errorf("the store was asked %v, want %v", calls, want)
	}
	if store.dead.Limit != domain.DefaultOperatorPage || store.dead.Reason != domain.ReasonRejected {
		t.Errorf("dead letter filter %+v, want the default page and the reason asked for", store.dead)
	}
	if store.done.Limit != domain.MaxOperatorPage || store.hist.Limit != 7 {
		t.Errorf("limits %d and %d, want the largest page and the 7 asked for", store.done.Limit, store.hist.Limit)
	}
}

// The listing is what a form is drawn from: the realm's topics with their defaults, and no other realm's.
func TestTheListingIsTheRealmsTopicsAndTheChannelsThereAre(t *testing.T) {
	t.Parallel()
	op, _, topics := newOperator(t)
	def := domain.TopicDef{DefaultChannels: []domain.ChannelKind{"email"}, DefaultPriority: domain.PriorityInfo}
	topics.Register("acme", "zebra", def)
	essential := def
	essential.Essential = true
	topics.Register("acme", "apple", essential)
	topics.Register("globex", "secret", def)

	got, err := op.Listing(t.Context(), "acme")
	if err != nil {
		t.Fatal(err)
	}
	var names []domain.Topic
	for _, l := range got.Topics {
		names = append(names, l.Topic)
	}
	if !slices.Equal(names, []domain.Topic{"apple", "zebra"}) {
		t.Fatalf("topics %v, want the realm's two, by name", names)
	}
	if !got.Topics[0].Def.Essential || got.Topics[1].Def.Essential {
		t.Errorf("definitions %+v, want each topic's own", got.Topics)
	}
	if !slices.Equal(got.Channels, []domain.ChannelKind{"email", "sms"}) {
		t.Errorf("channels %v, want email and sms", got.Channels)
	}
}
