package app_test

import (
	"testing"

	"github.com/truongpx396/intel-notification/app"
	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/internal/notifytest"
)

// D68. The fast path answers a replay without the store, so it has to tell the same key used for
// something else from a retry by itself, and every mismatch is counted, wherever it is found.
func TestAPreCheckHitSaysWhenTheContentIsNotWhatTheKeyWasAcceptedFor(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		change   func(*domain.Notification)
		mismatch bool
	}{
		{"a retry", func(*domain.Notification) {}, false},
		{"other data under the key", func(n *domain.Notification) { n.Data = map[string]any{"doc": "d2"} }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newNoteFx(t)
			metrics := notifytest.NewMetrics()
			f.metrics = metrics
			first := f.note("k1")
			f.pre.hitID = domain.PreCheckEntry("n-first", domain.ContentFingerprint(first))
			second := f.note("k1")
			tc.change(&second)
			r, err := f.build().Notify(t.Context(), second)
			if err != nil {
				t.Fatal(err)
			}
			if r.NotificationID != "n-first" || r.Applied || r.ContentMismatch != tc.mismatch {
				t.Errorf("receipt %+v, want a replay of n-first with ContentMismatch %v", r, tc.mismatch)
			}
			want := 0
			if tc.mismatch {
				want = 1
			}
			if got := metrics.CountWith(domain.MetricIdemMismatch, map[string]string{domain.LabelRealm: string(planRealm)}); got != want {
				t.Errorf("%s counted %d, want %d", domain.MetricIdemMismatch, got, want)
			}
		})
	}
}

// An entry that holds an id alone says nothing about what was sent, so nothing is claimed of it.
func TestAPreCheckEntryWithNoFingerprintClaimsNoMismatch(t *testing.T) {
	t.Parallel()
	f := newNoteFx(t)
	f.pre.hitID = "n-first"
	r, err := f.build().Notify(t.Context(), f.note("k1"))
	if err != nil {
		t.Fatal(err)
	}
	if r.NotificationID != "n-first" || r.ContentMismatch {
		t.Errorf("receipt %+v, want a replay of n-first with no mismatch", r)
	}
}

func TestAnAppliedNotificationIsRememberedWithItsFingerprint(t *testing.T) {
	t.Parallel()
	f := newNoteFx(t)
	nt := f.note("k1")
	if _, err := f.build().Notify(t.Context(), nt); err != nil {
		t.Fatal(err)
	}
	if len(f.pre.remembered) != 1 {
		t.Fatalf("remembered %d entries, want 1", len(f.pre.remembered))
	}
	id, fp := domain.ParsePreCheckEntry(f.pre.remembered[0].Entry)
	if id != "n-1" || fp == "" || fp != domain.ContentFingerprint(nt) {
		t.Errorf("remembered id %q with fingerprint %q, want n-1 and the content's", id, fp)
	}
}

func TestAMismatchTheStoreReportsIsCounted(t *testing.T) {
	t.Parallel()
	t.Run("a notification", func(t *testing.T) {
		t.Parallel()
		f := newNoteFx(t)
		metrics := notifytest.NewMetrics()
		f.metrics = metrics
		f.store.receipt = domain.Receipt{NotificationID: "n-0", IdemKey: "k1", ContentMismatch: true}
		if _, err := f.build().Notify(t.Context(), f.note("k1")); err != nil {
			t.Fatal(err)
		}
		if got := metrics.Count(domain.MetricIdemMismatch); got != 1 {
			t.Errorf("%s counted %d, want 1", domain.MetricIdemMismatch, got)
		}
	})
	t.Run("a broadcast", func(t *testing.T) {
		t.Parallel()
		f := newBcastFx(t)
		metrics := notifytest.NewMetrics()
		f.store.receipt = domain.BroadcastReceipt{BroadcastID: "b-1", ContentMismatch: true}
		d := f.deps()
		d.Metrics = metrics
		n, err := app.NewNotifier(f.cfg, d)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := n.Broadcast(t.Context(), domain.BroadcastRequest{Tenant: domain.Tenant{Kind: "workspace", ID: "w1"},
			Recipients: []domain.Recipient{{Kind: "user", ID: "u1"}}, Topic: bcastTopic, IdemKey: "launch"}); err != nil {
			t.Fatal(err)
		}
		if got := metrics.CountWith(domain.MetricIdemMismatch, map[string]string{domain.LabelRealm: string(planRealm)}); got != 1 {
			t.Errorf("%s counted %d, want 1", domain.MetricIdemMismatch, got)
		}
	})
}
