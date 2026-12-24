package app

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
)

// workers is the pool Run hands deliveries to: at most size at once, so a delivery that takes long holds
// its own worker and nothing else (R-13).
type workers struct {
	free   chan struct{} // a token for each idle worker
	wg     sync.WaitGroup
	report func(error)

	broken   chan struct{} // closed at the first panic of a worker
	once     sync.Once
	panicVal any
	failing  atomic.Bool // the last delivery to end could not be written
}

func newWorkers(size int, report func(error)) *workers {
	w := &workers{free: make(chan struct{}, size), report: report, broken: make(chan struct{})}
	w.release(size)
	return w
}

// take waits for a free worker, then takes as many of the free ones as there are up to most, and says how
// many it holds. It gives up when ctx ends or a worker has panicked.
func (w *workers) take(ctx context.Context, most int) (int, bool) {
	select {
	case <-ctx.Done():
		return 0, false
	case <-w.broken:
		return 0, false
	case <-w.free:
	}
	for n := 1; ; n++ {
		if n >= most {
			return n, true
		}
		select {
		case <-w.free:
		default:
			return n, true
		}
	}
}

// release gives n taken workers back.
func (w *workers) release(n int) {
	for range n {
		w.free <- struct{}{}
	}
}

// start runs one delivery on a worker taken before. A panic is kept, to be raised again by whoever waits.
func (w *workers) start(run func() error) {
	w.wg.Go(func() {
		defer w.release(1)
		defer func() {
			if r := recover(); r != nil {
				w.report(fmt.Errorf("a handler panicked: %v\n%s", r, debug.Stack()))
				w.once.Do(func() {
					w.panicVal = r
					close(w.broken)
				})
			}
		}()
		err := run()
		w.failing.Store(err != nil)
		if err != nil {
			w.report(err)
		}
	})
}

// drain waits for the deliveries in flight, and raises again the panic of one of them.
func (w *workers) drain() {
	w.wg.Wait()
	select {
	case <-w.broken:
		panic(w.panicVal)
	default:
	}
}
