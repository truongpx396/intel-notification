package httpapi

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/ports"
)

// healthz is liveness: 200 while the process serves requests, and nothing else is asked. An orchestrator
// that restarted a healthy process because the database blinked would turn a blip into an outage.
func (s *server) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// degradedTimeout is how long a dependency the surface can serve without is given to answer. A probe is
// itself timed out in seconds, and a dependency that hangs must not fail it.
const degradedTimeout = 500 * time.Millisecond

// readyz is readiness: 200 when every check passes, and 503 naming the first that does not. A check that
// only degrades never fails it: the answer stays 200 and names the dependency in degraded. The name is all
// it says either way: a health endpoint is often open, and the check's own error is for the operator.
func (s *server) readyz(w http.ResponseWriter, r *http.Request) {
	var degraded []string
	for _, c := range s.d.Ready {
		limit := readyTimeout
		if c.Degrades {
			limit = degradedTimeout
		}
		err := within(r.Context(), limit, c.Run)
		switch {
		case c.Degrades:
			s.noteDependency(c.Name, err)
			if err != nil {
				degraded = append(degraded, c.Name)
			}
		case err != nil:
			s.onError(fmt.Errorf("readiness check %q: %w", c.Name, err))
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "unavailable", "failed": c.Name})
			return
		}
	}
	writeJSON(w, http.StatusOK, readiness{Status: "ok", Degraded: degraded})
}

type readiness struct {
	Status   string   `json:"status"`
	Degraded []string `json:"degraded,omitempty"`
}

// within runs a check and gives it up after limit, whether or not the client it asks heeds the deadline.
func within(ctx context.Context, limit time.Duration, run func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	done := make(chan error, 1) // buffered: a check that outlives the probe ends on its own
	go func() { done <- run(ctx) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// noteDependency measures a dependency the surface serves without, and reports it when it goes down, not
// at every probe.
func (s *server) noteDependency(name string, err error) {
	s.depsMu.Lock()
	was := s.down[name]
	if s.down == nil {
		s.down = map[string]bool{}
	}
	s.down[name] = err != nil
	s.depsMu.Unlock()
	if g, ok := s.metrics.(ports.GaugeMetrics); ok {
		up := 1.0
		if err != nil {
			up = 0
		}
		g.Gauge(domain.MetricDependencyUp, up, map[string]string{domain.LabelDependency: name})
	}
	if err != nil && !was {
		s.onError(fmt.Errorf("readiness check %q: %w: serving without it", name, err))
	}
}

// PartitionsCheck is the readiness check the contract names: PostgreSQL answers, and the partitions of
// the month in progress exist. Next month's missing partition is an alarm to provision it and not a
// reason to stop serving, so only this month's gap fails it.
func PartitionsCheck(m ports.Maintenance, clock ports.Clock) Check {
	return Check{Name: "partitions", Run: func(ctx context.Context) error {
		now := clock.Now().UTC()
		health, err := m.CheckPartitions(ctx, now)
		if err != nil {
			return fmt.Errorf("check partitions: %w", err)
		}
		for _, gap := range health.Missing {
			if gm := gap.Month.UTC(); gm.Year() == now.Year() && gm.Month() == now.Month() {
				return fmt.Errorf("no partition of %s for %s", gap.Table, gm.Format("2006-01"))
			}
		}
		return nil
	}}
}
