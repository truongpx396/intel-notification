package app_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/internal/notifytest"
)

// flakySource is a ports.WakeSource whose session a test can drop and refuse to open again.
type flakySource struct {
	mu     sync.Mutex
	calls  []time.Time
	refuse int           // calls to refuse before a session is opened
	ch     chan struct{} // the session open now
}

func (s *flakySource) Listen(context.Context) (<-chan struct{}, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, time.Now())
	if s.refuse > 0 {
		s.refuse--
		return nil, errors.New("connection refused")
	}
	s.ch = make(chan struct{}, 1)
	return s.ch, nil
}

// drop loses the open session and refuses the next refuse tries to open another.
func (s *flakySource) drop(refuse int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refuse = refuse
	close(s.ch)
}

func (s *flakySource) signal() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ch <- struct{}{}
}

// triedAfter is when each try since from was made, measured from it.
func (s *flakySource) triedAfter(from time.Time) []time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []time.Duration
	for _, at := range s.calls {
		if at.After(from) {
			out = append(out, at.Sub(from))
		}
	}
	return out
}

// R-21: a listener that is lost is asked for again, with a wait that doubles and stops at half a
// minute. Each loss is reported once, however many tries it takes to listen again. What was committed
// while nothing listened is looked for as soon as something does, and a signal wakes as before.
func TestALostListenerIsAskedForAgain(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newLoopFx(t)
		f.cfg.ListenNotify = true
		src := &flakySource{}
		f.deps.Listener = src
		stop := run(t, f.build())
		time.Sleep(time.Second)
		synctest.Wait()

		lost := time.Now()
		src.drop(3) // the database is away for the next three tries
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if got, want := src.triedAfter(lost), ms(100, 300, 700, 1500); !equalDurations(got, want) {
			t.Fatalf("tries to listen again, after the loss = %v, want %v", got, want)
		}
		if !slices.ContainsFunc(f.q.passTimes(), func(at time.Time) bool { return at.Equal(lost.Add(1500 * time.Millisecond)) }) {
			t.Error("no pass at the instant it listened again: what was committed meanwhile waits for the next poll")
		}

		time.Sleep(3 * time.Second)
		synctest.Wait()
		before := len(f.q.passTimes())
		signalled := time.Now()
		src.signal()
		synctest.Wait()
		if passes := f.q.passTimes(); len(passes) != before+1 || !passes[before].Equal(signalled) {
			t.Fatalf("passes %d → %d: a signal on the new session did not get the dispatcher claiming at once", before, len(passes))
		}
		if errs := f.errs.all(); len(errs) != 1 {
			t.Errorf("handler saw %v, want the one loss reported once", errs)
		}
		if err := stop(); err != nil {
			t.Fatalf("Run = %v, want nil", err)
		}
	})
}

// The wait between tries goes back to where it began only after a session that held. One that is lost
// as soon as it is opened keeps the wait growing, so a proxy that cuts every session is not asked for
// another ten times a second for ever.
func TestTheWaitToListenAgainStartsOverOnlyAfterASessionThatHeld(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newLoopFx(t)
		f.cfg.ListenNotify = true
		src := &flakySource{}
		f.deps.Listener = src
		stop := run(t, f.build())
		defer func() { _ = stop() }()

		for _, tc := range []struct {
			held time.Duration // how long the session lasted
			want time.Duration // how long after its loss the next try is
		}{
			{time.Second, 100 * time.Millisecond},
			{time.Second, 200 * time.Millisecond},
			{time.Second, 400 * time.Millisecond},
			{31 * time.Second, 100 * time.Millisecond},
			{time.Second, 200 * time.Millisecond},
		} {
			time.Sleep(tc.held)
			synctest.Wait()
			lost := time.Now()
			src.drop(0)
			time.Sleep(tc.want)
			synctest.Wait()
			if got := src.triedAfter(lost); len(got) != 1 || got[0] != tc.want {
				t.Fatalf("a session that lasted %v: tries after its loss = %v, want one after %v", tc.held, got, tc.want)
			}
		}
		if errs := f.errs.all(); len(errs) != 5 {
			t.Errorf("handler saw %d errors for 5 losses, want one each", len(errs))
		}
	})
}

// A listener that could not be had when Run began is asked for again the same way, and the wait
// between tries stops at half a minute.
func TestAListenerThatCannotStartIsAskedForAgain(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newLoopFx(t)
		f.cfg.ListenNotify = true
		src := &flakySource{refuse: 11}
		f.deps.Listener = src
		began := time.Now()
		stop := run(t, f.build())
		time.Sleep(2 * time.Minute)
		synctest.Wait()

		// The first try is at the start; these are the ones after it.
		want := ms(100, 300, 700, 1500, 3100, 6300, 12700, 25500, 51100, 81100, 111100)
		if got := src.triedAfter(began); !equalDurations(got, want) {
			t.Fatalf("tries to listen = %v, want %v", got, want)
		}
		before := len(f.q.passTimes())
		signalled := time.Now()
		src.signal()
		synctest.Wait()
		if passes := f.q.passTimes(); len(passes) != before+1 || !passes[before].Equal(signalled) {
			t.Fatalf("passes %d → %d: a signal did not get the dispatcher claiming at once", before, len(passes))
		}
		if errs := f.errs.all(); len(errs) != 1 {
			t.Errorf("handler saw %v, want one report for one outage", errs)
		}
		_ = stop()
	})
}

// The session ends with Run however Run ends, a worker's death included: a connection left listening
// is one nobody will read again.
func TestTheListeningSessionEndsWhenAWorkerDies(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newLoopFx(t)
		f.cfg.ListenNotify = true
		src := &listenSource{ch: make(chan struct{})}
		f.deps.Listener = src
		injector := notifytest.NewInjector()
		injector.PanicAt(domain.StepClaim)
		f.deps.Steps = injector
		f.q.script = func(pass int, shard domain.Shard) ([]domain.Claim, error) {
			if pass == 0 && shard == 0 {
				return []domain.Claim{expiredClaim("a", f.clock)}, nil
			}
			return nil, nil
		}
		d := f.build()

		if crash := notifytest.Survive(func() { _ = d.Run(t.Context()) }); crash == nil {
			t.Fatal("Run returned, want the worker's death raised in it")
		}
		if src.ctx.Err() == nil {
			t.Error("the session's context is still live after Run ended")
		}
	})
}
