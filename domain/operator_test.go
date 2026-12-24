package domain_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/truongpx396/intel-notification/domain"
)

// T044b. A filter that cannot mean what it says is refused, and not quietly widened: an operator who
// mistypes a tenant must not be shown every tenant's rows as if they were that one's.
func TestOperatorFiltersThatCannotMeanWhatTheySayAreRefused(t *testing.T) {
	t.Parallel()
	w1 := domain.Tenant{Kind: "workspace", ID: "w1"}
	alice := domain.Recipient{Kind: "user", ID: "alice"}
	noon := time.Date(2026, 9, 15, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name   string
		err    error
		fields []string // nil: accepted
	}{
		{"dead letters, unfiltered", domain.DeadLetterFilter{}.Validate(), nil},
		{"dead letters, filtered", domain.DeadLetterFilter{Tenant: w1, Channel: "email", Reason: domain.ReasonPoison, Limit: 5}.Validate(), nil},
		{"half a tenant", domain.DeadLetterFilter{Tenant: domain.Tenant{Kind: "workspace"}}.Validate(), []string{"Tenant"}},
		{"a tenant id and no kind", domain.DeadLetterFilter{Tenant: domain.Tenant{ID: "w1"}}.Validate(), []string{"Tenant"}},
		{"an unknown reason", domain.DeadLetterFilter{Reason: "bounced"}.Validate(), []string{"Reason"}},
		{"a negative limit", domain.DeadLetterFilter{Limit: -1}.Validate(), []string{"Limit"}},
		{"deliveries, unfiltered", domain.DeliveryFilter{}.Validate(), nil},
		{"deliveries of one recipient", domain.DeliveryFilter{Tenant: w1, Recipient: alice, Outcome: domain.OutcomeDelivered,
			Since: noon, Until: noon.Add(time.Hour)}.Validate(), nil},
		{"a recipient and no tenant", domain.DeliveryFilter{Recipient: alice}.Validate(), []string{"Tenant"}},
		{"half a recipient", domain.DeliveryFilter{Tenant: w1, Recipient: domain.Recipient{Kind: "user"}}.Validate(), []string{"Recipient"}},
		{"an unknown outcome", domain.DeliveryFilter{Outcome: "bounced"}.Validate(), []string{"Outcome"}},
		{"a period that ends before it starts", domain.DeliveryFilter{Since: noon, Until: noon}.Validate(), []string{"Until"}},
		{"history, unfiltered", domain.HistoryQuery{}.Validate(), nil},
		{"history, a negative limit", domain.HistoryQuery{Limit: -3}.Validate(), []string{"Limit"}},
		{"history, a key longer than any that was accepted", domain.HistoryQuery{IdemKey: string(make([]byte, 256))}.Validate(), []string{"IdemKey"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var got []string
			var invalid *domain.ValidationError
			if errors.As(tc.err, &invalid) {
				for _, p := range invalid.Problems {
					got = append(got, p.Field)
				}
			} else if tc.err != nil {
				t.Fatalf("err = %v, want a *ValidationError or nil", tc.err)
			}
			if !slices.Equal(got, tc.fields) {
				t.Errorf("Validate blamed %v, want %v", got, tc.fields)
			}
		})
	}
}

func TestAnOperatorPageHasADefaultSizeAndALargest(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ asked, want int }{
		{0, domain.DefaultOperatorPage}, {1, 1}, {domain.MaxOperatorPage, domain.MaxOperatorPage},
		{domain.MaxOperatorPage + 1, domain.MaxOperatorPage}, {1_000_000, domain.MaxOperatorPage},
	} {
		if got := domain.PageSize(tc.asked); got != tc.want {
			t.Errorf("PageSize(%d) = %d, want %d", tc.asked, got, tc.want)
		}
	}
}

func TestOnlyAQueuedDeadLetterNobodyReplayedIsReplayable(t *testing.T) {
	t.Parallel()
	when := time.Date(2026, 9, 15, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name string
		d    domain.DeadLetter
		want bool
	}{
		{"a failed delivery", domain.DeadLetter{Source: "outbox"}, true},
		{"already replayed", domain.DeadLetter{Source: "outbox", ReplayedAt: when}, false},
		{"a bus message, which holds no delivery", domain.DeadLetter{Source: "bus"}, false},
	} {
		if got := tc.d.Replayable(); got != tc.want {
			t.Errorf("%s: Replayable = %v, want %v", tc.name, got, tc.want)
		}
	}
}
