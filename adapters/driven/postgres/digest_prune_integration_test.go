//go:build integration

package postgres

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/truongpx396/intel-notification/domain"
)

// memberReads keeps the statement that read a digest's members, as it was sent.
type memberReads struct {
	mu   sync.Mutex
	sql  string
	args []any
}

func (m *memberReads) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	m.mu.Lock()
	defer m.mu.Unlock()
	if strings.Contains(data.SQL, "FROM unnest") {
		m.sql, m.args = data.SQL, data.Args
	}
	return ctx
}

func (m *memberReads) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// R-27. A digest's members are read from the months that hold them, and no other month is opened. The
// planner's choice for tables this small is taken out of it: the question is whether the statement lets a
// month be ruled out at all.
func TestLoadingADigestOpensOnlyTheMonthsItsMembersAreIn(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ctx := t.Context()
	id := ident("w1", "u1")
	p := planOf(7, domain.PlannedDelivery{Channel: "email", Mode: domain.PlanDigest})
	e.persist(id, notif(id, "k1"), p)
	e.persist(id, notif(id, "k2"), p)
	var window string
	if err := e.db.Admin.QueryRow(ctx, `SELECT id::text FROM digest_buffer`).Scan(&window); err != nil {
		t.Fatal(err)
	}

	var seen memberReads
	cfg := e.db.Owner.Config()
	cfg.ConnConfig.Tracer = &seen
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	_, members, _, err := New(pool, WithClock(e.clock)).Load(ctx, domain.Claim{Entry: domain.OutboxEntry{Identity: id, DigestID: window}})
	if err != nil || len(members) != 2 {
		t.Fatalf("Load = %d members, %v, want 2", len(members), err)
	}

	var plan []byte
	if err := readScoped(ctx, pool, id, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL enable_hashjoin = off; SET LOCAL enable_mergejoin = off`); err != nil {
			return err
		}
		return tx.QueryRow(ctx, "EXPLAIN (ANALYZE, FORMAT JSON) "+seen.sql, seen.args...).Scan(&plan)
	}); err != nil {
		t.Fatal(err)
	}
	var top []struct{ Plan planNode }
	if err := json.Unmarshal(plan, &top); err != nil {
		t.Fatal(err)
	}
	opened := top[0].Plan.opened(nil)
	slices.Sort(opened)
	if got := slices.Compact(opened); len(got) != 1 {
		t.Errorf("reading two members of one month opened %v, want that month alone", got)
	}
}

type planNode struct {
	Relation string     `json:"Relation Name"`
	Loops    float64    `json:"Actual Loops"`
	Plans    []planNode `json:"Plans"`
}

// opened is every partition of the inbox the plan ran a scan of.
func (n planNode) opened(into []string) []string {
	if strings.HasPrefix(n.Relation, "notifications_") && n.Loops > 0 {
		into = append(into, n.Relation)
	}
	for _, child := range n.Plans {
		into = child.opened(into)
	}
	return into
}
