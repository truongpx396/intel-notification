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
