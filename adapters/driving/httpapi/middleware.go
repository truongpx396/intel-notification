package httpapi

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/truongpx396/intel-notification/domain"
	"github.com/truongpx396/intel-notification/ports"
)

// unmatched is the route of a request no route of the surface took: a label of its own, so a caller
// cannot grow the series with the paths it tries.
const unmatched = "unmatched"

// statusRecorder remembers the status a handler answered with. It passes a flush through, so the live
// stream goes on flushing, and Unwrap lets http.ResponseController reach the connection's writer.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(b)
}

func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// Flush implements http.Flusher, which the stream asks for.
func (r *statusRecorder) Flush() {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	_ = http.NewResponseController(r.ResponseWriter).Flush()
}

// requestIDHeader carries a request's id both ways.
const requestIDHeader = "X-Request-Id"

// usableID is what a caller may name a request: it is echoed in a header and written to logs.
var usableID = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

// requestInfo is what the handlers tell the access log about a request.
type requestInfo struct{ realm domain.Realm }

type infoKey struct{}

// noteRealm records the realm a request acts in, once it is known.
func noteRealm(ctx context.Context, realm domain.Realm) {
	if info, ok := ctx.Value(infoKey{}).(*requestInfo); ok {
		info.realm = realm
	}
}

// observe gives each request an id it is answered with, recovers a panic of its handler, counts and times
// it, and writes the access log. The mux sets r.Pattern on the request it is given, which is what the
// count and the log name it by.
func (s *server) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		id := r.Header.Get(requestIDHeader)
		if !usableID.MatchString(id) {
			id = rand.Text()
		}
		w.Header().Set(requestIDHeader, id)
		info := &requestInfo{}
		r = r.WithContext(context.WithValue(r.Context(), infoKey{}, info))
		rec := &statusRecorder{ResponseWriter: w}
		defer func() {
			took := time.Since(start)
			s.record(r, rec.status, took)
			s.log(r, id, info.realm, rec.status, took)
		}()
		// Deferred after the record, so it runs first and the record sees what it answered.
		defer s.recovered(rec, r, id)
		next.ServeHTTP(rec, r)
	})
}

// recovered turns a handler's panic into the answer of any other fault and a report with its stack.
// net/http would otherwise write it to stderr as text, with no request to it. A response already begun
// cannot be replaced, so it is cut off, and the caller is not told it finished.
func (s *server) recovered(rec *statusRecorder, r *http.Request, id string) {
	thrown := recover()
	if thrown == nil {
		return
	}
	if err, ok := thrown.(error); ok && errors.Is(err, http.ErrAbortHandler) {
		panic(thrown)
	}
	s.onError(fmt.Errorf("request %s: %s %s panicked: %v\n%s", id, methodOf(r.Method), routeOf(r), thrown, debug.Stack()))
	if rec.status != 0 {
		panic(http.ErrAbortHandler)
	}
	writeError(rec, http.StatusInternalServerError, "internal error")
}

// log writes the access line of one request.
func (s *server) log(r *http.Request, id string, realm domain.Realm, status int, took time.Duration) {
	if s.accessLog == nil {
		return
	}
	level := slog.LevelInfo
	if route := routeOf(r); route == "/healthz" || route == "/readyz" {
		level = slog.LevelDebug
	}
	attrs := []slog.Attr{
		slog.String("request_id", id), slog.String("method", methodOf(r.Method)), slog.String("route", routeOf(r)),
		slog.Int("status", statusOf(status)), slog.Float64("duration_ms", float64(took.Microseconds())/1000),
	}
	if realm != "" {
		attrs = append(attrs, slog.String("realm", string(realm)))
	}
	s.accessLog.LogAttrs(context.WithoutCancel(r.Context()), level, "http request", attrs...)
}

// statusOf is the status a handler answered with: nothing written is what net/http answers as 200.
func statusOf(status int) int {
	if status == 0 {
		return http.StatusOK
	}
	return status
}

// record counts and times one answered request. The mux sets r.Pattern on the request it was given,
// such as "GET /notifications/{id}/read".
func (s *server) record(r *http.Request, status int, took time.Duration) {
	if s.metrics == nil {
		return
	}
	labels := map[string]string{domain.LabelRoute: routeOf(r), domain.LabelMethod: methodOf(r.Method), domain.LabelCode: strconv.Itoa(statusOf(status))}
	s.metrics.Inc(domain.MetricHTTPRequests, labels)
	if timed, ok := s.metrics.(ports.TimedMetrics); ok {
		timed.Observe(domain.MetricHTTPDuration, took, labels)
	}
}

// routeOf is the path of the route that took r, without its method.
func routeOf(r *http.Request) string {
	if r.Pattern == "" {
		return unmatched
	}
	if _, path, ok := strings.Cut(r.Pattern, " "); ok {
		return path
	}
	return r.Pattern
}

// methodOf is the request's method when it is one of HTTP's, and "other" otherwise.
func methodOf(method string) string {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions:
		return method
	}
	return "other"
}
