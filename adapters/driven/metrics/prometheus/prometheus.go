// Package prometheus holds the engine's metrics as Prometheus series and serves them to a
// scraper.
//
// One table maps every metric the domain names to a series, with its kind and its labels,
// so the series a deployment alarms on are written in one place (docs/operations.md) and a
// metric added to the domain without a series fails this package's test. A name the table
// does not have is not exposed. Labels are the closed set of the table: a label an
// increment carries and the table does not list is dropped, and one it lists and the
// increment lacks reads empty, so a caller cannot grow the series with a label of its own.
package prometheus

import (
	"net/http"
	"time"

	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/ports"
)

type kind int

const (
	counter kind = iota
	gauge
	histogram
)

// series is one metric of the engine as Prometheus exposes it.
type series struct {
	kind   kind
	name   string
	help   string
	labels []string
}

// requestBuckets cover a request from a few milliseconds to the longest a surface lets one take. A live
// stream is one request whose duration is its life, and lands in the last bucket.
var requestBuckets = []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30}

var table = map[string]series{
	domain.MetricLeaseLost: {counter, "notify_lease_lost_total",
		"Outcomes discarded because their lease had been lost: each may be a duplicate.", []string{domain.LabelChannel}},
	domain.MetricDeadLetter: {counter, "notify_dlq_dead_count_total",
		"Deliveries parked as dead letters.", []string{domain.LabelChannel, domain.LabelReason}},
	domain.MetricPartitionMissing: {counter, "notify_partition_missing_total",
		"Checks that found a partitioned table with no partition for this month or the next.", []string{domain.LabelTable, domain.LabelMonth}},
	domain.MetricPartitionUnscoped: {counter, "notify_partition_unscoped_total",
		"Checks that found a partition recipient scoping does not hold on: an isolation incident.", []string{domain.LabelPartition}},
	domain.MetricBuildInfo: {gauge, "notify_build_info",
		"Always 1: its labels name the build that answers.", []string{domain.LabelVersion, domain.LabelGoVersion}},
	domain.MetricIdemMismatch: {counter, "notify_idempotency_mismatch_total",
		"Replays that said something else than their key was accepted for: a producer is reusing keys.", []string{domain.LabelRealm}},
	domain.MetricDBOldestXminAge: {gauge, "notify_db_oldest_xmin_age_seconds",
		"Age of the oldest transaction that pins vacuum on the queue's database.", nil},
	domain.MetricDBCheckpointsRequested: {gauge, "notify_db_checkpoints_requested",
		"Checkpoints the server was forced into because the WAL filled, since its statistics were reset.", nil},
	domain.MetricDeliveries: {counter, "notify_deliveries_total",
		"Deliveries ended or set back to wait, by what happened.", []string{domain.LabelChannel, domain.LabelOutcome}},
	domain.MetricClaimDuration: {histogram, "notify_dispatch_claim_duration_seconds",
		"How long one claim of the queue took.", nil},
	domain.MetricQueueDepth: {gauge, "notify_queue_depth",
		"Deliveries waiting in the queue, set by the replica that runs the preflight.", []string{domain.LabelShard}},
	domain.MetricDependencyUp: {gauge, "notify_dependency_up",
		"1 while a dependency the service can serve without answers its readiness probe, 0 while it does not.", []string{domain.LabelDependency}},
	domain.MetricHTTPRequests: {counter, "notify_http_requests_total",
		"REST requests answered.", []string{domain.LabelRoute, domain.LabelMethod, domain.LabelCode}},
	domain.MetricHTTPDuration: {histogram, "notify_http_request_duration_seconds",
		"How long a REST request took.", []string{domain.LabelRoute, domain.LabelMethod, domain.LabelCode}},
	domain.MetricGRPCRequests: {counter, "notify_grpc_requests_total",
		"gRPC calls answered.", []string{domain.LabelMethod, domain.LabelCode}},
	domain.MetricGRPCDuration: {histogram, "notify_grpc_request_duration_seconds",
		"How long a gRPC call took.", []string{domain.LabelMethod, domain.LabelCode}},
}

// Metrics is a ports.Metrics whose series a Prometheus server scrapes. It is safe for any number of
// goroutines.
type Metrics struct {
	registry   *prom.Registry
	counters   map[string]*prom.CounterVec
	gauges     map[string]*prom.GaugeVec
	histograms map[string]*prom.HistogramVec
}

var (
	_ ports.GaugeMetrics = (*Metrics)(nil)
	_ ports.TimedMetrics = (*Metrics)(nil)
)

// New returns a Metrics with nothing counted, in a registry of its own that also holds the Go runtime's
// and the process's series.
func New() *Metrics {
	m := &Metrics{
		registry: prom.NewRegistry(), counters: map[string]*prom.CounterVec{}, gauges: map[string]*prom.GaugeVec{},
		histograms: map[string]*prom.HistogramVec{},
	}
	m.registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	for name, s := range table {
		switch s.kind {
		case counter:
			m.counters[name] = prom.NewCounterVec(prom.CounterOpts{Name: s.name, Help: s.help}, s.labels)
			m.registry.MustRegister(m.counters[name])
		case gauge:
			m.gauges[name] = prom.NewGaugeVec(prom.GaugeOpts{Name: s.name, Help: s.help}, s.labels)
			m.registry.MustRegister(m.gauges[name])
		case histogram:
			m.histograms[name] = prom.NewHistogramVec(prom.HistogramOpts{Name: s.name, Help: s.help, Buckets: requestBuckets}, s.labels)
			m.registry.MustRegister(m.histograms[name])
		}
	}
	return m
}

// values are the label values of name in the table's order.
func values(name string, labels map[string]string) []string {
	out := make([]string, len(table[name].labels))
	for i, l := range table[name].labels {
		out[i] = labels[l]
	}
	return out
}

// Inc implements ports.Metrics.
func (m *Metrics) Inc(name string, labels map[string]string) {
	if c, ok := m.counters[name]; ok {
		c.WithLabelValues(values(name, labels)...).Inc()
	}
}

// Gauge implements ports.GaugeMetrics.
func (m *Metrics) Gauge(name string, value float64, labels map[string]string) {
	if g, ok := m.gauges[name]; ok {
		g.WithLabelValues(values(name, labels)...).Set(value)
	}
}

// Observe implements ports.TimedMetrics. A duration is exposed in seconds.
func (m *Metrics) Observe(name string, took time.Duration, labels map[string]string) {
	if h, ok := m.histograms[name]; ok {
		h.WithLabelValues(values(name, labels)...).Observe(took.Seconds())
	}
}

// Handler serves the series in the Prometheus exposition format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{Registry: m.registry})
}
