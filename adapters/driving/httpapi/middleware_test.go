package httpapi_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/truongpx396/intel-notification/adapters/driving/httpapi"
	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/internal/notifytest"
)

func aliceServer(t *testing.T, opts ...httpapi.Option) *httptest.Server {
	t.Helper()
	h, err := httpapi.New(httpapi.Deps{Inbox: &inboxFake{}, Identify: func(*http.Request) (domain.Identity, error) { return alice, nil }}, opts...)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv
}

func get(t *testing.T, srv *httptest.Server, method, path string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, srv.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

// R-02: each request is counted and timed under its route and method and the code it was answered with. A
// path or a method no route knows is counted under one label, so a caller cannot grow the series.
func TestEachRequestIsCountedAndTimedByRouteMethodAndCode(t *testing.T) {
	t.Parallel()
	m := notifytest.NewMetrics()
	srv := aliceServer(t, httpapi.WithMetrics(m))

	get(t, srv, http.MethodGet, "/notifications/unread-count")
	get(t, srv, http.MethodGet, "/no/such/route")
	get(t, srv, "PROPFIND", "/another/unknown")

	for _, want := range []map[string]string{
		{domain.LabelRoute: "/notifications/unread-count", domain.LabelMethod: "GET", domain.LabelCode: "200"},
		{domain.LabelRoute: "unmatched", domain.LabelMethod: "GET", domain.LabelCode: "404"},
		{domain.LabelRoute: "unmatched", domain.LabelMethod: "other", domain.LabelCode: "404"},
	} {
		if n := m.CountWith(domain.MetricHTTPRequests, want); n != 1 {
			t.Errorf("%d requests counted as %v, want 1", n, want)
		}
	}
	if n := len(m.Observed(domain.MetricHTTPDuration)); n != 3 {
		t.Errorf("%d durations observed, want 3", n)
	}
}
