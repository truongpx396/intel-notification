//go:build integration

package postgres

import (
	"testing"
	"time"

	"github.com/truongpx396/intel-notification/domain"
)

// D68. A key used again for something else is still a replay (NR-002), and says that it is not the same.
func TestAReplayThatSaysSomethingElseSaysSo(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	id := ident("w1", "u1")
	first := e.persist(id, notif(id, "k1"), planOf(0, immediate("email")))

	cases := []struct {
		name     string
		change   func(*domain.Notification)
		mismatch bool
	}{
		{"the same again", func(*domain.Notification) {}, false},
		{"another priority", func(n *domain.Notification) { n.Priority = domain.PriorityCritical }, false},
		{"another trace and time", func(n *domain.Notification) {
			n.Attributes, n.OccurredAt = map[string]string{"trace_id": "t-2"}, n.OccurredAt.Add(time.Second)
		}, false},
		{"another topic", func(n *domain.Notification) { n.Topic = "other" }, true},
		{"another title", func(n *domain.Notification) { n.Title = "Else" }, true},
		{"another body", func(n *domain.Notification) { n.Body = "Else" }, true},
		{"other data", func(n *domain.Notification) { n.Data = map[string]any{"doc": "d2"} }, true},
		{"another payload", func(n *domain.Notification) { n.Payload = map[string]string{"doc_id": "d2"} }, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			n := notif(id, "k1")
			tc.change(&n)
			r, err := e.s.PersistAndEnqueue(t.Context(), nil, id, n, planOf(0, immediate("email")))
			if err != nil {
				t.Fatalf("PersistAndEnqueue: %v", err)
			}
			if r.Applied || r.NotificationID != first.NotificationID || r.ContentMismatch != tc.mismatch {
				t.Errorf("receipt %+v, want a replay of %s with ContentMismatch %v", r, first.NotificationID, tc.mismatch)
			}
		})
	}
}

// Retention can remove the inbox row while the guard still holds the key. There is then nothing to compare
// with, and nothing is claimed.
func TestAReplayWhoseInboxRowIsGoneClaimsNoMismatch(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	id := ident("w1", "u1")
	first := e.persist(id, notif(id, "k1"), planOf(0, immediate("email")))
	if _, err := e.db.Admin.Exec(t.Context(), `DELETE FROM notifications`); err != nil {
		t.Fatal(err)
	}
	r, err := e.s.PersistAndEnqueue(t.Context(), nil, id, notif(id, "k1"), planOf(0, immediate("email")))
	if err != nil {
		t.Fatalf("PersistAndEnqueue: %v", err)
	}
	if r.Applied || r.NotificationID != first.NotificationID || r.ContentMismatch {
		t.Errorf("receipt %+v, want a replay of %s with no mismatch", r, first.NotificationID)
	}
}

func TestABroadcastReplayThatSaysSomethingElseSaysSo(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	// Stored out of order and with a priority, so that what the comparison leaves out is seen to be left out.
	first := inline("launch", "u2", "u1")
	first.Title, first.Data, first.Priority = "Launch", map[string]any{"v": 1.0}, domain.PriorityInfo
	id := e.createBroadcast(first).BroadcastID

	cases := []struct {
		name     string
		change   func(*domain.BroadcastRequest)
		mismatch bool
	}{
		{"the same again", func(*domain.BroadcastRequest) {}, false},
		{"another priority", func(b *domain.BroadcastRequest) { b.Priority = domain.PriorityCritical }, false},
		{"the recipients in another order", func(b *domain.BroadcastRequest) {
			b.Recipients = []domain.Recipient{b.Recipients[1], b.Recipients[0]}
		}, false},
		{"another title", func(b *domain.BroadcastRequest) { b.Title = "Else" }, true},
		{"other data", func(b *domain.BroadcastRequest) { b.Data = map[string]any{"v": 2.0} }, true},
		{"other recipients", func(b *domain.BroadcastRequest) { b.Recipients = b.Recipients[:1] }, true},
		{"an audience instead", func(b *domain.BroadcastRequest) { b.Recipients, b.Audience = nil, "everyone" }, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := first
			tc.change(&b)
			r := e.createBroadcast(b)
			if r.Applied || r.BroadcastID != id || r.ContentMismatch != tc.mismatch {
				t.Errorf("receipt %+v, want a replay of %s with ContentMismatch %v", r, id, tc.mismatch)
			}
		})
	}
}
