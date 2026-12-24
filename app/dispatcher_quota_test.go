package app_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/internal/notifytest"
	"github.com/truongpx396/intel-notification/ports"
)

// R-14, D63: a unit of budget is spent by a send the provider answered for good. An attempt that sends
// nothing, or that the provider asks to have again, gives it back.

var errSend = errors.New("test: connection reset")

// answering is a channel that says whatever the case tells it to.
type answering struct {
	res   domain.DeliveryResult
	err   error
	panic bool
}

func (answering) Kind() domain.ChannelKind                 { return "email" }
func (answering) Capabilities() domain.ChannelCapabilities { return domain.ChannelCapabilities{} }

func (a answering) Deliver(context.Context, domain.Delivery) (domain.DeliveryResult, error) {
	if a.panic {
		panic("test: the channel broke")
	}
	return a.res, a.err
}

type brokenRenderer struct{ err error }

func (r brokenRenderer) Render(context.Context, domain.RenderRequest) (domain.RenderedContent, error) {
	return domain.RenderedContent{}, r.err
}

// blank loads a notification with no fallback copy, so a missing template leaves nothing to send.
type blank struct{ ports.Store }

func (blank) Load(context.Context, domain.Claim) (*domain.Notification, []domain.Notification, bool, error) {
	return &domain.Notification{Topic: "t", IdemKey: "k1"}, nil, false, nil
}

type refundFails struct{ *notifytest.QuotaCounter }

func (refundFails) Refund(context.Context, domain.QuotaKey, time.Time) error { return errSend }

func emailKey() domain.QuotaKey {
	return domain.QuotaKey{Realm: planRealm, Tenant: domain.Tenant{Kind: "workspace", ID: "w1"}, Channel: "email"}
}

func TestAUnitIsSpentOnlyByASendTheProviderAnswersForGood(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		channel answering
		change  func(*loopFx)
		spent   int
		why     string
	}{
		"delivered": {channel: answering{res: domain.DeliveryResult{Outcome: domain.Delivered}}, spent: 1},
		"rejected": {channel: answering{res: domain.DeliveryResult{Outcome: domain.Rejected}}, spent: 1,
			why: "the provider was asked and answered"},
		"suppressed": {channel: answering{res: domain.DeliveryResult{Outcome: domain.Suppressed}}, spent: 1,
			why: "a bounce counts against the sender at the provider"},
		"asked to retry":                      {channel: answering{res: domain.DeliveryResult{Outcome: domain.Retry}}},
		"a transport error":                   {channel: answering{err: errSend}},
		"a panic":                             {channel: answering{panic: true}},
		"an outcome the engine does not know": {channel: answering{res: domain.DeliveryResult{Outcome: 99}}},
		"the renderer fails":                  {change: func(f *loopFx) { f.deps.Renderer = brokenRenderer{errSend} }},
		"no template and no copy": {change: func(f *loopFx) {
			f.deps.Renderer = brokenRenderer{domain.ErrNoTemplate}
			f.deps.Store = blank{}
		}, why: "it is rejected without being sent"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newLoopFx(t)
			quota := notifytest.NewQuotaCounter()
			quota.SetBudget(emailKey(), 1, noon.Add(time.Hour))
			f.deps.Quotas = quota
			f.deps.Channels = notifytest.NewRegistry(tc.channel)
			f.deps.Store = loadStore{}
			if tc.change != nil {
				tc.change(f)
			}
			f.q.script = func(int, domain.Shard) ([]domain.Claim, error) { return []domain.Claim{liveClaim("a")}, nil }

			if _, err := f.build().Drain(t.Context(), 0, 1); err != nil {
				t.Fatal(err)
			}
			if got := quota.Taken(emailKey()); got != tc.spent {
				t.Fatalf("%d units spent, want %d %s", got, tc.spent, tc.why)
			}
		})
	}
}

// A channel that keeps asking for a retry must not drain a budget it never used.
func TestRetriesLeaveTheBudgetUnchanged(t *testing.T) {
	t.Parallel()
	f := newLoopFx(t)
	quota := notifytest.NewQuotaCounter()
	quota.SetBudget(emailKey(), 1, noon.Add(time.Hour))
	f.deps.Quotas = quota
	f.deps.Channels = notifytest.NewRegistry(answering{res: domain.DeliveryResult{Outcome: domain.Retry}})
	f.deps.Store = loadStore{}
	f.q.script = func(int, domain.Shard) ([]domain.Claim, error) { return []domain.Claim{liveClaim("a")}, nil }
	d := f.build()

	for range 3 {
		if _, err := d.Drain(t.Context(), 0, 1); err != nil {
			t.Fatal(err)
		}
	}
	if allowed, _, err := quota.Take(t.Context(), emailKey()); !allowed || err != nil {
		t.Fatalf("Take after three retries = %v, %v, want the one unit still there", allowed, err)
	}
	f.q.mu.Lock()
	defer f.q.mu.Unlock()
	if len(f.q.retried) != 3 {
		t.Fatalf("retried %d times, want each attempt set back to wait, not deferred for quota", len(f.q.retried))
	}
}

// A refund that fails leaves the budget a unit short, which quota may (D5): it is reported and the
// delivery is recorded as it was going to be.
func TestARefundThatFailsIsReportedAndDoesNotHoldTheDelivery(t *testing.T) {
	t.Parallel()
	f := newLoopFx(t)
	quota := notifytest.NewQuotaCounter()
	quota.SetBudget(emailKey(), 1, noon.Add(time.Hour))
	f.deps.Quotas = refundFails{quota}
	f.deps.Channels = notifytest.NewRegistry(answering{res: domain.DeliveryResult{Outcome: domain.Retry}})
	f.deps.Store = loadStore{}
	f.q.script = func(int, domain.Shard) ([]domain.Claim, error) { return []domain.Claim{liveClaim("a")}, nil }

	if n, err := f.build().Drain(t.Context(), 0, 1); err != nil || n != 1 {
		t.Fatalf("Drain = %d, %v", n, err)
	}
	if errs := f.errs.all(); len(errs) != 1 || !errors.Is(errs[0], errSend) {
		t.Fatalf("the error handler saw %v, want the failed refund", errs)
	}
	f.q.mu.Lock()
	defer f.q.mu.Unlock()
	if len(f.q.retried) != 1 {
		t.Fatalf("retried %v, want the delivery set back to wait", f.q.retried)
	}
}
