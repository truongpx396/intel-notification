package app

import (
	"context"
	"time"

	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/ports"
)

// quotaGate is the one place the engine decides what a tenant's budget means (D5, D24,
// NR-023). The Planner peeks at it when a notification is accepted and the Dispatcher takes
// from it when a delivery is sent; both ask the same questions of the same two ports and
// give the same answers when those fail, so the answers are here and not in each caller.
//
//   - Quota fails open and correctness does not. A counter that cannot answer is a budget with
//     units left: a peek says so, and a take allows and returns the fault, for the caller to
//     report. Redis losing its state is the same thing with no fault.
//   - A policy decides whether a spent budget discards, and discarding is never the default:
//     a policy that cannot be read, or that nothing configures, defers.
//   - A peek consumes nothing and a take consumes once. The planner only peeks, so accepting a
//     notification spends nothing. The dispatcher gives back the unit of an attempt that sent
//     nothing, so a delivery that is deferred or retried is not charged for it (D63).
type quotaGate struct {
	counter  ports.QuotaCounter
	policies ports.QuotaPolicies // nil: a spent budget always defers
}

func newQuotaGate(d Deps) quotaGate {
	return quotaGate{counter: d.Quotas, policies: d.QuotaPolicies}
}

// peek reports whether k's budget is spent, and when it returns, without consuming any.
func (g quotaGate) peek(ctx context.Context, k domain.QuotaKey) (exhausted bool, resetAt time.Time) {
	exhausted, resetAt, err := g.counter.Peek(ctx, k)
	if err != nil {
		return false, time.Time{}
	}
	return exhausted, resetAt
}

// take consumes one unit of k's budget if any is left. When the counter cannot answer the
// delivery is allowed, and err says why, so the caller can report it.
func (g quotaGate) take(ctx context.Context, k domain.QuotaKey) (allowed bool, resetAt time.Time, err error) {
	allowed, resetAt, err = g.counter.Take(ctx, k)
	if err != nil {
		return true, time.Time{}, err
	}
	return allowed, resetAt, nil
}

// budgets is what planning asks of a channel's budget: the gate, or one page's memory of it.
type budgets interface {
	peek(ctx context.Context, k domain.QuotaKey) (exhausted bool, resetAt time.Time)
	drops(ctx context.Context, k domain.QuotaKey, def domain.TopicDef, pr domain.Priority) bool
}

// pageBudgets is the gate as one page of a broadcast asks it: each budget is peeked once and its
// policy read once. A page's notifications are one topic and one priority, so the answers are the
// same for every one of them, and a peek consumes nothing.
type pageBudgets struct {
	gate    quotaGate
	peeked  map[domain.QuotaKey]peek
	dropped map[domain.QuotaKey]bool
}

type peek struct {
	exhausted bool
	resetAt   time.Time
}

func newPageBudgets(g quotaGate) *pageBudgets {
	return &pageBudgets{gate: g, peeked: map[domain.QuotaKey]peek{}, dropped: map[domain.QuotaKey]bool{}}
}

func (b *pageBudgets) peek(ctx context.Context, k domain.QuotaKey) (bool, time.Time) {
	p, ok := b.peeked[k]
	if !ok {
		p.exhausted, p.resetAt = b.gate.peek(ctx, k)
		b.peeked[k] = p
	}
	return p.exhausted, p.resetAt
}

func (b *pageBudgets) drops(ctx context.Context, k domain.QuotaKey, def domain.TopicDef, pr domain.Priority) bool {
	d, ok := b.dropped[k]
	if !ok {
		d = b.gate.drops(ctx, k, def, pr)
		b.dropped[k] = d
	}
	return d
}

// refund gives back the unit a take counted. resetAt is what the take returned.
func (g quotaGate) refund(ctx context.Context, k domain.QuotaKey, resetAt time.Time) error {
	return g.counter.Refund(ctx, k, resetAt)
}

// drops reports whether k's spent budget discards a notification of priority pr on topic
// def, instead of deferring it: only under drop_non_essential, and never for an essential
// topic or a critical notification.
func (g quotaGate) drops(ctx context.Context, k domain.QuotaKey, def domain.TopicDef, pr domain.Priority) bool {
	if g.policies == nil {
		return false
	}
	policy, err := g.policies.Policy(ctx, k)
	return err == nil && policy.Drops(def, pr)
}
