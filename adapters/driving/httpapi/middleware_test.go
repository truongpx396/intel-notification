package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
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

func serverWith(t *testing.T, inbox *inboxFake, opts ...httpapi.Option) *httptest.Server {
	t.Helper()
	h, err := httpapi.New(httpapi.Deps{Inbox: inbox, Identify: func(*http.Request) (domain.Identity, error) { return alice, nil }}, opts...)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv
}

// R-08. Every request has an id, the caller's when it gave a usable one and a new one when it did not,
// and is answered with it, so a caller can quote it and the logs can be searched for it.
func TestEveryRequestHasAnIDItIsAnsweredWith(t *testing.T) {
	t.Parallel()
	srv := aliceServer(t)
	ask := func(id string) string {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/notifications/unread-count", nil)
		if err != nil {
			t.Fatal(err)
		}
		if id != "" {
			req.Header.Set("X-Request-Id", id)
		}
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		return resp.Header.Get("X-Request-Id")
	}
	first, second := ask(""), ask("")
	if first == "" || second == "" || first == second {
		t.Errorf("ids %q and %q, want two new ones", first, second)
	}
	if got := ask("abc-123.X_y:z"); got != "abc-123.X_y:z" {
		t.Errorf("answered with %q, want the caller's id", got)
	}
	for _, bad := range []string{strings.Repeat("a", 129), "with space", `quote"d`, "brace{}"} {
		if got := ask(bad); got == bad || got == "" {
			t.Errorf("id %q was answered with %q, want a new one", bad, got)
		}
	}
}

// R-08. A panic is a JSON 500 to the caller, told nothing of it, and a report with its stack; the server
// goes on.
func TestAPanicInAHandlerIsAJSONErrorAndAReport(t *testing.T) {
	t.Parallel()
	var reports faults
	inbox := &inboxFake{onUnread: func() (domain.UnreadCount, error) { panic("secret detail") }}
	m := notifytest.NewMetrics()
	srv := serverWith(t, inbox, httpapi.WithErrorHandler(reports.add), httpapi.WithMetrics(m))

	resp := get(t, srv, http.MethodGet, "/notifications/unread-count")
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusInternalServerError || strings.TrimSpace(string(body)) != `{"error":"internal error"}` {
		t.Errorf("answered %d %s, want the 500 of a fault", resp.StatusCode, body)
	}
	if resp := get(t, srv, http.MethodGet, "/healthz"); resp.StatusCode != http.StatusOK {
		t.Errorf("after the panic /healthz = %d, want 200", resp.StatusCode)
	}
	srv.Close() // the report and the count are made as the handler ends
	errs := reports.all()
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), "secret detail") || !strings.Contains(errs[0].Error(), "middleware_test.go") {
		t.Errorf("reported %v, want one report of the panic and its stack", errs)
	}
	if n := m.CountWith(domain.MetricHTTPRequests, map[string]string{domain.LabelCode: "500"}); n != 1 {
		t.Errorf("%d requests counted as 500, want 1", n)
	}
}

// R-08. The access log says what was asked, how it ended and for whom, and never the query string: the
// stream carries its token there.
func TestTheAccessLogNamesTheRouteAndNeverTheQuery(t *testing.T) {
	t.Parallel()
	var out syncBuffer
	log := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelInfo}))
	srv := serverWith(t, &inboxFake{}, httpapi.WithAccessLog(log))

	get(t, srv, http.MethodGet, "/notifications/unread-count?token=hunter2")
	get(t, srv, http.MethodPost, "/notifications/018f0000-0000-7000-8000-000000000001/read")
	get(t, srv, http.MethodGet, "/no/such/route?token=hunter2")
	get(t, srv, http.MethodGet, "/healthz")
	srv.Close()

	text := out.String()
	if strings.Contains(text, "hunter2") || strings.Contains(text, "token=") || strings.Contains(text, "018f0000") {
		t.Errorf("the log holds what the request said: %s", text)
	}
	var lines []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(text), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("log line %q: %v", l, err)
		}
		lines = append(lines, m)
	}
	if len(lines) != 3 {
		t.Fatalf("%d lines at info, want 3: a health check is logged below it\n%s", len(lines), text)
	}
	first := lines[0]
	for key, want := range map[string]any{"method": "GET", "route": "/notifications/unread-count", "status": float64(200), "realm": "aisat"} {
		if first[key] != want {
			t.Errorf("%s = %v, want %v in %v", key, first[key], want, first)
		}
	}
	if first["request_id"] == "" || first["request_id"] == nil || first["duration_ms"] == nil {
		t.Errorf("line %v, want a request id and a duration", first)
	}
	if lines[1]["route"] != "/notifications/{id}/read" || lines[2]["route"] != "unmatched" || lines[2]["realm"] != nil {
		t.Errorf("lines = %v, want the route's pattern, and unmatched with no realm", lines)
	}
}

// R-08. A request whose deadline passed is not a fault of the engine's to report: it is answered as a
// caller that left is.
func TestADeadlineThatPassedIsNotReportedAsAFault(t *testing.T) {
	t.Parallel()
	var reports faults
	inbox := &inboxFake{onUnread: func() (domain.UnreadCount, error) {
		return domain.UnreadCount{}, fmt.Errorf("unread: %w", context.DeadlineExceeded)
	}}
	srv := serverWith(t, inbox, httpapi.WithErrorHandler(reports.add))
	if resp := get(t, srv, http.MethodGet, "/notifications/unread-count"); resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503", resp.StatusCode)
	}
	srv.Close()
	if errs := reports.all(); len(errs) != 0 {
		t.Errorf("reported %v, want nothing", errs)
	}
}

type faults struct {
	mu   sync.Mutex
	errs []error
}

func (f *faults) add(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.errs = append(f.errs, err)
}

func (f *faults) all() []error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.errs)
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
