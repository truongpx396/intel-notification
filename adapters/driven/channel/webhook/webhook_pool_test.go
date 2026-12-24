package webhook_test

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/truongpx396/intel-notification/adapters/driven/channel/webhook"
	"github.com/truongpx396/intel-notification/domain"
)

// gatedReceiver holds every request until the gate of the moment is opened, and counts the connections
// made to it.
type gatedReceiver struct {
	*httptest.Server
	opened  atomic.Int64
	arrived chan struct{}
	mu      sync.Mutex
	gate    chan struct{}
}

func newGatedReceiver(t *testing.T) *gatedReceiver {
	t.Helper()
	r := &gatedReceiver{arrived: make(chan struct{}, 1024), gate: make(chan struct{})}
	r.Server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		r.mu.Lock()
		gate := r.gate
		r.mu.Unlock()
		r.arrived <- struct{}{}
		<-gate
		w.WriteHeader(http.StatusOK)
	}))
	r.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			r.opened.Add(1)
		}
	}
	r.Start()
	t.Cleanup(func() {
		r.release()
		r.Close()
	})
	return r
}

// release lets every request go, those held and those to come.
func (r *gatedReceiver) release() {
	r.mu.Lock()
	defer r.mu.Unlock()
	select {
	case <-r.gate:
	default:
		close(r.gate)
	}
}

// open lets the requests that are held go, and holds the next ones at a new gate.
func (r *gatedReceiver) open() {
	r.mu.Lock()
	defer r.mu.Unlock()
	close(r.gate)
	r.gate = make(chan struct{})
}

// wait returns once n requests have arrived.
func (r *gatedReceiver) wait(t *testing.T, n int) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for i := range n {
		select {
		case <-r.arrived:
		case <-deadline:
			t.Fatalf("%d of %d requests arrived", i, n)
		}
	}
}

func deliverAll(t *testing.T, ch *webhook.Channel, url string, n int) (done func()) {
	t.Helper()
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			d := delivery(url)
			d.IdemKey = fmt.Sprintf("pool-%d", i)
			if res, err := ch.Deliver(t.Context(), d); err != nil || res.Outcome != domain.Delivered {
				t.Errorf("delivery %d = %+v, %v", i, res, err)
			}
		})
	}
	return wg.Wait
}

// R-25. A batch sends many deliveries to one endpoint at once, and the next batch sends them again: the
// connections of the first are kept for the second, so the second does not open (and on https, negotiate)
// them anew.
func TestTheConnectionsOfABatchAreKeptForTheNext(t *testing.T) {
	t.Parallel()
	const batch = 32
	srv := newGatedReceiver(t)
	ch := newChannel(t)

	for round := range 2 {
		before := srv.opened.Load()
		done := deliverAll(t, ch, srv.URL+"/hook", batch)
		srv.wait(t, batch)
		srv.open()
		done()
		// A connection goes back to the pool a moment after its response is read, so a few may be opened
		// again. With room for 4, 28 were.
		if opened := srv.opened.Load() - before; round == 1 && opened > 4 {
			t.Errorf("the second batch of %d opened %d connections, want it to reuse the first's", batch, opened)
		}
	}
}

// An endpoint is not sent more requests at once than it can have connections: the rest of a large batch
// waits for one.
func TestTheRequestsInFlightToOneEndpointAreBounded(t *testing.T) {
	t.Parallel()
	const bound, batch = 64, 100
	srv := newGatedReceiver(t)
	ch := newChannel(t)
	done := deliverAll(t, ch, srv.URL+"/hook", batch)
	srv.wait(t, bound)
	select {
	case <-srv.arrived:
		t.Errorf("request %d arrived with %d in flight, want at most %d at once", bound+1, bound, bound)
	case <-time.After(500 * time.Millisecond):
	}
	srv.release()
	done()
}
