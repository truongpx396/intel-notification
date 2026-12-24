package domain

import (
	"testing"
	"time"
)

// D68. A retry of one event differs from it in when it was made and in what traces it, and must not be
// taken for another event. A change to what it says must.
func TestContentFingerprintFollowsWhatANotificationSaysAndNothingElse(t *testing.T) {
	t.Parallel()
	base := func() Notification {
		return Notification{Topic: "invoice.overdue", Title: "Overdue", Body: "Pay now",
			Data: map[string]any{"amount": 42}, Payload: map[string]string{"invoice_id": "42"}}
	}
	cases := []struct {
		name   string
		change func(*Notification)
		same   bool
	}{
		{"nothing", func(*Notification) {}, true},
		{"the priority", func(n *Notification) { n.Priority = PriorityCritical }, true},
		{"the trace attributes", func(n *Notification) { n.Attributes = map[string]string{"trace_id": "t-2"} }, true},
		{"the times", func(n *Notification) {
			n.OccurredAt, n.DeliverAfter, n.DeliverBefore = time.Unix(1, 0), time.Unix(2, 0), time.Unix(3, 0)
		}, true},
		{"a number decoded as a float", func(n *Notification) { n.Data = map[string]any{"amount": 42.0} }, true},
		{"the topic", func(n *Notification) { n.Topic = "invoice.paid" }, false},
		{"the title", func(n *Notification) { n.Title = "Paid" }, false},
		{"the body", func(n *Notification) { n.Body = "Thanks" }, false},
		{"a data value", func(n *Notification) { n.Data = map[string]any{"amount": 43} }, false},
		{"a payload value", func(n *Notification) { n.Payload = map[string]string{"invoice_id": "43"} }, false},
		{"text moved between title and body", func(n *Notification) { n.Title, n.Body = "OverduePay", " now" }, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			n := base()
			tc.change(&n)
			want, got := ContentFingerprint(base()), ContentFingerprint(n)
			if want == "" || (got == want) != tc.same {
				t.Errorf("fingerprint %q against %q: same = %v, want %v", got, want, got == want, tc.same)
			}
		})
	}
	t.Run("no data and empty data", func(t *testing.T) {
		t.Parallel()
		none, empty := base(), base()
		none.Data, empty.Data = nil, map[string]any{}
		if ContentFingerprint(none) == "" || ContentFingerprint(none) != ContentFingerprint(empty) {
			t.Error("a nil map and an empty one are stored the same and must read the same")
		}
	})
}

func TestAPreCheckEntryCarriesTheIDAndTheFingerprint(t *testing.T) {
	t.Parallel()
	for _, id := range []string{"0194f6a2-0000-7000-8000-000000000001", "an|id|of|a|hosts|own"} {
		gotID, fp := ParsePreCheckEntry(PreCheckEntry(id, "abc123"))
		if gotID != id || fp != "abc123" {
			t.Errorf("ParsePreCheckEntry = %q, %q, want %q, abc123", gotID, fp, id)
		}
	}
	if gotID, fp := ParsePreCheckEntry("n-1"); gotID != "n-1" || fp != "" {
		t.Errorf("an entry with no fingerprint parses as %q, %q, want n-1 and none", gotID, fp)
	}
}
