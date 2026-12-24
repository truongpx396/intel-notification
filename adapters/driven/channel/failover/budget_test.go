package failover_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/truongpx396/intel-notification/adapters/driven/channel/failover"
	"github.com/truongpx396/intel-notification/domain"
)

// deadlineMember remembers the deadline it was given, and hangs until it when told to.
type deadlineMember struct {
	hang     bool
	deadline time.Time
}

func (*deadlineMember) Kind() domain.ChannelKind                 { return "email" }
func (*deadlineMember) Capabilities() domain.ChannelCapabilities { return domain.ChannelCapabilities{} }

func (m *deadlineMember) Deliver(ctx context.Context, _ domain.Delivery) (domain.DeliveryResult, error) {
	m.deadline, _ = ctx.Deadline()
	if m.hang {
		<-ctx.Done()
		return domain.DeliveryResult{}, ctx.Err()
	}
	return domain.DeliveryResult{Outcome: domain.Delivered}, nil
}

// R-04: the chain is one send and has one deadline, the dispatcher's. Each provider gets an equal share of
// the time still left among those not yet tried, so a first provider that hangs cannot spend the whole of
// it, and the last one gets all that remains.
func TestEachProviderGetsAShareOfTheTimeLeft(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		first, second := &deadlineMember{hang: true}, &deadlineMember{}
		c := failover.New(first, second)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		start := time.Now()
		r, err := c.Deliver(ctx, domain.Delivery{})
		if err != nil || r.Outcome != domain.Delivered {
			t.Fatalf("Deliver = %+v, %v, want the second provider's delivery", r, err)
		}
		if got := first.deadline.Sub(start); got != 5*time.Second {
			t.Errorf("the first provider was given %v, want half of the 10s left", got)
		}
		if got := second.deadline.Sub(start); got != 10*time.Second {
			t.Errorf("the second provider's deadline is %v from the start, want all that remained: 10s", got)
		}
	})
}
