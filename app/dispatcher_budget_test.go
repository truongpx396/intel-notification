package app_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/internal/notifytest"
	"github.com/truongpx396/intel-notification/ports"
)

// R-04: a send is bounded by the lease it was claimed under. These run in a synctest bubble, where a
// send that would outlive the lease costs nothing and is timed exactly.

// loadStore loads the same notification for every claim.
type loadStore struct{ ports.Store }

func (loadStore) Load(context.Context, domain.Claim) (*domain.Notification, []domain.Notification, bool, error) {
	return &domain.Notification{Topic: "t", IdemKey: "k1", Title: "Title", Body: "Body"}, nil, false, nil
}

// hangingChannel sends for as long as its context allows, or ten minutes.
type hangingChannel struct {
	mu   sync.Mutex
	took []time.Duration
}

func (*hangingChannel) Kind() domain.ChannelKind                 { return "email" }
func (*hangingChannel) Capabilities() domain.ChannelCapabilities { return domain.ChannelCapabilities{} }

func (h *hangingChannel) Deliver(ctx context.Context, _ domain.Delivery) (domain.DeliveryResult, error) {
	start := time.Now()
	defer func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.took = append(h.took, time.Since(start))
	}()
	select {
	case <-ctx.Done():
		return domain.DeliveryResult{}, ctx.Err()
	case <-time.After(10 * time.Minute):
		return domain.DeliveryResult{Outcome: domain.Delivered}, nil
	}
}

func liveClaim(id string) domain.Claim {
	return domain.Claim{LeaseToken: "token-" + id, Entry: domain.OutboxEntry{
		ID: id, NotificationID: "n-" + id, Topic: "t", Channel: "email", Attempts: 1,
		Identity: domain.Identity{Realm: planRealm, Tenant: domain.Tenant{Kind: "workspace", ID: "w1"},
			Recipient: domain.Recipient{Kind: "user", ID: "u1"}},
	}}
}

// A send still running when the lease nears its end is cancelled and recorded as a retry while the
// lease is held, so no second worker claims the delivery while the first is still sending it. A fifth of
// the lease, and at most thirty seconds, is kept back for the record.
func TestASendThatOutlivesItsBudgetIsRetriedUnderTheHeldLease(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ lease, budget time.Duration }{
		"a short lease keeps back a fifth":       {time.Minute, 48 * time.Second},
		"a long lease keeps back thirty seconds": {5 * time.Minute, 4*time.Minute + 30*time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := newLoopFx(t)
				f.cfg.ClaimLease = tc.lease
				hang := &hangingChannel{}
				f.deps.Channels = notifytest.NewRegistry(hang)
				f.deps.Store = loadStore{}
				f.q.script = func(int, domain.Shard) ([]domain.Claim, error) { return []domain.Claim{liveClaim("a")}, nil }
				d := f.build()

				if n, err := d.Drain(t.Context(), 0, 1); err != nil || n != 1 {
					t.Fatalf("Drain = %d, %v", n, err)
				}
				if len(hang.took) != 1 || hang.took[0] != tc.budget {
					t.Fatalf("the send ran %v, want it cancelled after %v", hang.took, tc.budget)
				}
				f.q.mu.Lock()
				defer f.q.mu.Unlock()
				if len(f.q.retried) != 1 || len(f.q.finished) != 0 {
					t.Fatalf("retried %v, finished %v, want the delivery set back to wait", f.q.retried, f.q.finished)
				}
			})
		})
	}
}

// releasedChannel sends until it is told to finish, or its context ends.
type releasedChannel struct {
	entered chan struct{}
	release chan struct{}
}

func (releasedChannel) Kind() domain.ChannelKind                 { return "email" }
func (releasedChannel) Capabilities() domain.ChannelCapabilities { return domain.ChannelCapabilities{} }

func (r releasedChannel) Deliver(ctx context.Context, _ domain.Delivery) (domain.DeliveryResult, error) {
	close(r.entered)
	select {
	case <-r.release:
		return domain.DeliveryResult{Outcome: domain.Delivered}, nil
	case <-ctx.Done():
		return domain.DeliveryResult{}, ctx.Err()
	}
}

// R-03: a shutdown does not abort a send in flight. The request may already have reached the provider,
// so cutting it off and recording a retry would send it again on a channel that cannot tell. Run returns
// once the send has ended and its outcome is recorded.
func TestShutdownLetsASendInFlightFinish(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newLoopFx(t)
		ch := releasedChannel{entered: make(chan struct{}), release: make(chan struct{})}
		f.deps.Channels = notifytest.NewRegistry(ch)
		f.deps.Store = loadStore{}
		var once sync.Once
		f.q.script = func(int, domain.Shard) (claims []domain.Claim, err error) {
			once.Do(func() { claims = []domain.Claim{liveClaim("a")} })
			return claims, nil
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		d := f.build()
		go func() { done <- d.Run(ctx) }()

		<-ch.entered
		cancel()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("Run returned while a send was still in flight")
		default:
		}
		close(ch.release)
		if err := <-done; err != nil {
			t.Fatalf("Run = %v", err)
		}
		f.q.mu.Lock()
		defer f.q.mu.Unlock()
		if len(f.q.finished) != 1 || f.q.finished[0].Outcome != domain.OutcomeDelivered || len(f.q.retried) != 0 {
			t.Fatalf("finished %v, retried %v, want the send recorded as delivered", f.q.finished, f.q.retried)
		}
	})
}

// htmlChannel records what it is sent and declares an HTML body.
type htmlChannel struct {
	mu  sync.Mutex
	got []domain.Delivery
}

func (*htmlChannel) Kind() domain.ChannelKind { return "email" }
func (*htmlChannel) Capabilities() domain.ChannelCapabilities {
	return domain.ChannelCapabilities{BodyFormat: domain.FormatHTML}
}

func (h *htmlChannel) Deliver(_ context.Context, d domain.Delivery) (domain.DeliveryResult, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.got = append(h.got, d)
	return domain.DeliveryResult{Outcome: domain.Delivered}, nil
}

// noCopy loads a notification whose fallback copy carries markup, and there is no template.
type noCopy struct{ ports.Store }

func (noCopy) Load(context.Context, domain.Claim) (*domain.Notification, []domain.Notification, bool, error) {
	return &domain.Notification{Topic: "t", IdemKey: "k1", Title: "Mentioned by <b>Eve</b>", Body: "<a href=x>click</a>"}, nil, false, nil
}

// R-01: with no template the notification's own copy is sent, and on an HTML channel it is escaped.
// The body is escaped and the title, which is a subject, is not.
func TestTheFallbackCopyIsEscapedForAnHTMLChannel(t *testing.T) {
	t.Parallel()
	f := newLoopFx(t)
	ch := &htmlChannel{}
	f.deps.Channels = notifytest.NewRegistry(ch)
	f.deps.Store = noCopy{}
	f.q.script = func(int, domain.Shard) ([]domain.Claim, error) { return []domain.Claim{liveClaim("a")}, nil }
	d := f.build()

	if _, err := d.Drain(t.Context(), 0, 1); err != nil {
		t.Fatal(err)
	}
	if len(ch.got) != 1 || ch.got[0].Content.Body != "&lt;a href=x&gt;click&lt;/a&gt;" || ch.got[0].Content.Subject != "Mentioned by <b>Eve</b>" {
		t.Fatalf("sent %+v, want the body escaped and the subject as it is", ch.got)
	}
}
