package prometheus_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/truongpx396/intel-notification/adapters/driven/metrics/prometheus"
	"github.com/truongpx396/intel-notification/domain"
)

func scrape(t *testing.T, m *prometheus.Metrics) string {
	t.Helper()
	srv := httptest.NewServer(m.Handler())
	t.Cleanup(srv.Close)
	resp, err := srv.Client().Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

// R-02: what the engine counts, gauges and times is scraped under the names
// docs/operations.md gives them.
func TestEachCounterGaugeAndDurationBecomesItsSeries(t *testing.T) {
	t.Parallel()
	m := prometheus.New()
	dead := map[string]string{domain.LabelChannel: "email", domain.LabelReason: "rejected"}
	m.Inc(domain.MetricDeadLetter, dead)
	m.Inc(domain.MetricDeadLetter, dead)
	m.Gauge(domain.MetricQueueDepth, 3, map[string]string{domain.LabelShard: "2"})
	m.Observe(domain.MetricClaimDuration, 20*time.Millisecond, nil)

	body := scrape(t, m)
	for _, want := range []string{
		`notify_dlq_dead_count_total{channel="email",reason="rejected"} 2`,
		`notify_queue_depth{shard="2"} 3`,
		`notify_dispatch_claim_duration_seconds_sum 0.02`,
		`notify_dispatch_claim_duration_seconds_count 1`,
		"go_goroutines ",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("the scrape does not have %q", want)
		}
	}
}

// Every metric the domain names has a series, so one added there cannot be counted and
// never seen. The names are read from the source, not from the adapter's own table.
func TestEveryMetricTheDomainNamesHasASeries(t *testing.T) {
	t.Parallel()
	file, err := parser.ParseFile(token.NewFileSet(), "../../../../domain/metrics.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	ast.Inspect(file, func(n ast.Node) bool {
		if spec, ok := n.(*ast.ValueSpec); ok && strings.HasPrefix(spec.Names[0].Name, "Metric") {
			name, err := strconv.Unquote(spec.Values[0].(*ast.BasicLit).Value)
			if err != nil {
				t.Fatal(err)
			}
			names = append(names, name)
		}
		return true
	})
	if len(names) < 10 {
		t.Fatalf("read %d metric names from domain/metrics.go, want at least 10: the reading is broken", len(names))
	}
	for _, name := range names {
		if !prometheus.Known(name) {
			t.Errorf("no series for %s", name)
		}
	}
}
