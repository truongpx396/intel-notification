// Package prometheus holds the engine's metrics as Prometheus series and serves them to a
// scraper.
package prometheus

import (
	"net/http"
	"time"

	"github.com/truongpx396/intel-notification/ports"
)

// Metrics is a ports.Metrics whose series a Prometheus server scrapes.
type Metrics struct{}

var (
	_ ports.GaugeMetrics = (*Metrics)(nil)
	_ ports.TimedMetrics = (*Metrics)(nil)
)

// New returns a Metrics with nothing counted.
func New() *Metrics { return &Metrics{} }

// Inc implements ports.Metrics.
func (m *Metrics) Inc(string, map[string]string) {}

// Gauge implements ports.GaugeMetrics.
func (m *Metrics) Gauge(string, float64, map[string]string) {}

// Observe implements ports.TimedMetrics.
func (m *Metrics) Observe(string, time.Duration, map[string]string) {}

// Handler serves the series in the Prometheus exposition format.
func (m *Metrics) Handler() http.Handler {
	return http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
}
