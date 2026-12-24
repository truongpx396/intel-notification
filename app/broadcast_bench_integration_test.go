//go:build integration

package app_test

import (
	"fmt"
	"testing"

	"github.com/truongpx396/intel-notification/app"
	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/internal/notifytest"
)

// BenchmarkBroadcastPage expands one broadcast of 500 recipients, a page's worth, against a real
// PostgreSQL: the planning reads and the page's one transaction. Each iteration is a new broadcast
// with new recipients, so nothing is a replay. See docs/testing.md and D64 for what it measured.
func BenchmarkBroadcastPage(b *testing.B) {
	const recipients = 500
	e := notifytest.NewEnv(b)
	e.Topics.Register(notifytest.Realm, launch, domain.TopicDef{DefaultChannels: []domain.ChannelKind{"email"}, DefaultPriority: domain.PriorityInfo})
	x, err := app.NewBroadcastExpander(e.Config, e.BroadcastDeps())
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; b.Loop(); i++ {
		b.StopTimer()
		req := domain.BroadcastRequest{Tenant: itTenant, Topic: launch, IdemKey: fmt.Sprintf("bench:%d", i), Title: "Atlas is live"}
		for r := range recipients {
			req.Recipients = append(req.Recipients, domain.Recipient{Kind: "user", ID: fmt.Sprintf("b%d-%d", i, r)})
		}
		if _, err := e.Notifier.Broadcast(b.Context(), req); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		if pages, err := x.Expand(b.Context()); err != nil || pages != 1 {
			b.Fatalf("Expand = %d, %v, want 1 page", pages, err)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(b.N*recipients), "us/recipient")
}
