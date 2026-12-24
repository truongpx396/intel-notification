package notifytest

import (
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/truongpx396/intel-notification/ports"
)

// MetricEvent is one increment the engine reported.
type MetricEvent struct {
	Name   string
	Labels map[string]string
}

// Metrics is an in-memory ports.Metrics. It keeps every increment with its labels,
// so a test can ask both "was the alarm raised" and "for what": the dead-letter
// counter raised for a correct outcome is the failure NR-007 names.
type Metrics struct {
	mu     sync.Mutex
	events []MetricEvent
	gauges map[string]float64
	series map[string]float64
	timed  []Observation
}

// Observation is one duration the engine reported.
type Observation struct {
	Name     string
	Duration time.Duration
	Labels   map[string]string
}

var (
	_ ports.Metrics      = (*Metrics)(nil)
	_ ports.GaugeMetrics = (*Metrics)(nil)
	_ ports.TimedMetrics = (*Metrics)(nil)
)

// NewMetrics returns a Metrics that has counted nothing.
func NewMetrics() *Metrics { return &Metrics{} }

// Inc implements ports.Metrics.
func (m *Metrics) Inc(name string, labels map[string]string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, MetricEvent{Name: name, Labels: maps.Clone(labels)})
}

// Count is how many times name was incremented, whatever its labels.
func (m *Metrics) Count(name string) int { return m.CountWith(name, nil) }

// CountWith is how many increments of name carried every one of the given labels
// (and possibly others).
func (m *Metrics) CountWith(name string, labels map[string]string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, e := range m.events {
		if e.Name != name {
			continue
		}
		matches := true
		for k, v := range labels {
			if got, ok := e.Labels[k]; !ok || got != v {
				matches = false
				break
			}
		}
		if matches {
			n++
		}
	}
	return n
}

// Events lists every increment in the order it happened. The caller may keep it.
func (m *Metrics) Events() []MetricEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]MetricEvent, len(m.events))
	for i, e := range m.events {
		out[i] = MetricEvent{Name: e.Name, Labels: maps.Clone(e.Labels)}
	}
	return out
}

// Gauge implements ports.GaugeMetrics. A gauge is kept by name, and by name and labels,
// and is not an increment: Count does not see it.
func (m *Metrics) Gauge(name string, value float64, labels map[string]string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.gauges == nil {
		m.gauges, m.series = map[string]float64{}, map[string]float64{}
	}
	m.gauges[name] = value
	m.series[seriesKey(name, labels)] = value
}

// GaugeWith is the last value of the gauge called name with exactly these labels, and
// whether it was ever set.
func (m *Metrics) GaugeWith(name string, labels map[string]string) (float64, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.series[seriesKey(name, labels)]
	return v, ok
}

// Observe implements ports.TimedMetrics.
func (m *Metrics) Observe(name string, d time.Duration, labels map[string]string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.timed = append(m.timed, Observation{Name: name, Duration: d, Labels: maps.Clone(labels)})
}

// Observed lists the durations reported under name, in order.
func (m *Metrics) Observed(name string) []Observation {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Observation
	for _, o := range m.timed {
		if o.Name == name {
			out = append(out, o)
		}
	}
	return out
}

// seriesKey is one series: fmt writes a map's keys sorted, so the same labels always read
// the same.
func seriesKey(name string, labels map[string]string) string {
	return fmt.Sprintf("%s%v", name, labels)
}

// GaugeValue is the last value the gauge called name was set to, and whether it was
// ever set.
func (m *Metrics) GaugeValue(name string) (float64, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.gauges[name]
	return v, ok
}
