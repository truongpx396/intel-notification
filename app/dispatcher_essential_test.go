package app_test

import (
	"testing"

	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/internal/notifytest"
)

// R-19: the dispatcher has read the topic of what it sends, so the delivery says whether it is essential and no
// channel has to read it again.
func TestADeliveryCarriesWhetherItsTopicIsEssential(t *testing.T) {
	t.Parallel()
	for name, essential := range map[string]bool{"an essential topic": true, "one that is not": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newLoopFx(t)
			topics := notifytest.NewTopics()
			topics.Register(planRealm, "t", domain.TopicDef{DefaultChannels: []domain.ChannelKind{"email"}, Essential: essential, DefaultPriority: domain.PriorityInfo})
			f.deps.Topics = topics
			ch := notifytest.NewScripted("email", domain.ChannelCapabilities{}).Then(domain.DeliveryResult{Outcome: domain.Delivered}, nil)
			f.deps.Channels = notifytest.NewRegistry(ch)
			f.deps.Store = loadStore{}
			f.q.script = func(int, domain.Shard) ([]domain.Claim, error) { return []domain.Claim{liveClaim("a")}, nil }
			if _, err := f.build().Drain(t.Context(), 0, 1); err != nil {
				t.Fatal(err)
			}
			sent := ch.Deliveries()
			if len(sent) != 1 || sent[0].Essential != essential {
				t.Fatalf("delivered %+v, want one with Essential %v", sent, essential)
			}
		})
	}
}
