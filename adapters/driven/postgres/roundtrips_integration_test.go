//go:build integration

package postgres

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/truongpx396/intel-notification/domain"
)

// trips counts what a pool sends that waits for an answer: each statement run alone and each batch.
// Preparing a statement the first time is not counted, since it happens once and not per row.
type trips struct{ n atomic.Int64 }

func (t *trips) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	t.n.Add(1)
	return ctx
}
func (*trips) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (t *trips) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	t.n.Add(1)
	return ctx
}
func (*trips) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (*trips) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData)     {}

// traced is a pool like e's owner's that counts its round trips.
func (e *env) traced() (*pgxpool.Pool, *trips) {
	e.t.Helper()
	cfg := e.db.Owner.Config()
	count := &trips{}
	cfg.ConnConfig.Tracer = count
	pool, err := pgxpool.NewWithConfig(e.t.Context(), cfg)
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(pool.Close)
	return pool, count
}

// R-15: a page costs a few round trips whatever it holds, and not several for every recipient.
func TestABroadcastPageCostsAFewRoundTripsWhateverItHolds(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.createBroadcast(selector("launch", "everyone"))
	job := e.leaseBroadcast()
	pool, count := e.traced()
	s := New(pool, WithClock(e.clock), WithNotify())

	page := pageOf("launch", "u0", "u1", "u2", "u3", "u4", "u5", "u6", "u7", "u8", "u9",
		"u10", "u11", "u12", "u13", "u14", "u15", "u16", "u17", "u18", "u19")
	if err := s.CommitBroadcastPage(t.Context(), *job, page, "c20", false); err != nil {
		t.Fatalf("CommitBroadcastPage: %v", err)
	}
	if n, g, q := e.written(); n != 20 || g != 20 || q != 20 {
		t.Fatalf("wrote %d notifications, %d guards and %d queue rows, want 20 of each", n, g, q)
	}
	if got := count.n.Load(); got > 8 {
		t.Fatalf("a page of 20 took %d round trips, want at most 8 whatever it holds", got)
	}
}

// R-15: reading the preferences and schedules of a page costs a few round trips, not two per recipient.
func TestReadingAPagesPreferencesCostsAFewRoundTrips(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	pool, count := e.traced()
	p := NewPreferences(pool)
	var ids []domain.Identity
	for i := range 20 {
		ids = append(ids, domain.Identity{Realm: "aisat", Tenant: bTenant, Recipient: domain.Recipient{Kind: "user", ID: fmt.Sprintf("u%d", i)}})
	}
	resolved, err := p.ResolveMany(t.Context(), ids, bTopic, domain.TopicDef{DefaultChannels: []domain.ChannelKind{"email"}})
	if err != nil || len(resolved) != 20 {
		t.Fatalf("ResolveMany = %d answers, %v, want 20", len(resolved), err)
	}
	schedules, err := p.ScheduleMany(t.Context(), ids)
	if err != nil || len(schedules) != 20 {
		t.Fatalf("ScheduleMany = %d answers, %v, want 20", len(schedules), err)
	}
	if got := count.n.Load(); got > 10 {
		t.Fatalf("two reads of 20 recipients took %d round trips, want at most 10", got)
	}
}
