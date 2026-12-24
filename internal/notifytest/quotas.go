package notifytest

import (
	"context"
	"sync"
	"time"

	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/ports"
)

type budget struct {
	given, remaining int
	resetAt          time.Time
}

// QuotaCounter is an in-memory ports.QuotaCounter. A key with no budget is
// unlimited, as it is when the real counter has lost its state: quota fails open,
// never on correctness (D5, D24). A test gives a key a budget with SetBudget.
type QuotaCounter struct {
	mu      sync.Mutex
	budgets map[domain.QuotaKey]*budget
	taken   map[domain.QuotaKey]int
	policy  map[domain.QuotaKey]domain.QuotaPolicy
}

var (
	_ ports.QuotaCounter  = (*QuotaCounter)(nil)
	_ ports.QuotaPolicies = (*QuotaCounter)(nil)
)

// NewQuotaCounter returns a counter with every key unlimited.
func NewQuotaCounter() *QuotaCounter {
	return &QuotaCounter{
		budgets: map[domain.QuotaKey]*budget{},
		taken:   map[domain.QuotaKey]int{},
		policy:  map[domain.QuotaKey]domain.QuotaPolicy{},
	}
}

// SetBudget gives k n units to take until the window resets at resetAt, replacing
// any earlier budget. The window does not roll by itself: a test that wants the
// next one calls SetBudget again.
func (q *QuotaCounter) SetBudget(k domain.QuotaKey, n int, resetAt time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.budgets[k] = &budget{given: n, remaining: n, resetAt: resetAt}
}

// SetPolicy gives k the policy to follow when its budget is spent, replacing any
// earlier one.
func (q *QuotaCounter) SetPolicy(k domain.QuotaKey, p domain.QuotaPolicy) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.policy[k] = p
}

// Policy implements ports.QuotaPolicies. A key nothing configures defers, as an
// unconfigured channel_quotas row does (D5).
func (q *QuotaCounter) Policy(_ context.Context, k domain.QuotaKey) (domain.QuotaPolicy, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if p, ok := q.policy[k]; ok {
		return p, nil
	}
	return domain.QuotaDefer, nil
}

// Lose forgets every budget, as losing Redis does. Every key is unlimited again.
// Policies are configuration, held in a table, so they stay.
func (q *QuotaCounter) Lose() {
	q.mu.Lock()
	defer q.mu.Unlock()
	clear(q.budgets)
}

// Taken is how many units are spent from k: taken and not given back.
func (q *QuotaCounter) Taken(k domain.QuotaKey) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.taken[k]
}

// Peek implements ports.QuotaCounter. It consumes nothing.
func (q *QuotaCounter) Peek(_ context.Context, k domain.QuotaKey) (bool, time.Time, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	b, ok := q.budgets[k]
	if !ok {
		return false, time.Time{}, nil
	}
	return b.remaining <= 0, b.resetAt, nil
}

// Refund implements ports.QuotaCounter. It gives a unit back to the window the take
// reported, and to nothing once the budget has been set again, as a counter whose
// window has ended does.
func (q *QuotaCounter) Refund(_ context.Context, k domain.QuotaKey, resetAt time.Time) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	b, ok := q.budgets[k]
	if !ok || resetAt.IsZero() || !b.resetAt.Equal(resetAt) || b.remaining >= b.given || q.taken[k] == 0 {
		return nil
	}
	b.remaining++
	q.taken[k]--
	return nil
}

// Take implements ports.QuotaCounter. It consumes one unit if any is left.
func (q *QuotaCounter) Take(_ context.Context, k domain.QuotaKey) (bool, time.Time, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	b, ok := q.budgets[k]
	if !ok {
		q.taken[k]++
		return true, time.Time{}, nil
	}
	if b.remaining <= 0 {
		return false, b.resetAt, nil
	}
	b.remaining--
	q.taken[k]++
	return true, b.resetAt, nil
}
